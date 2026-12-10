// Package marzban 适配 Marzban v0.8.4 的面板和账户读取。
package marzban

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/httpclient"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/services/vpn/internal/config"
)

const (
	defaultRequestTimeout  = 1500 * time.Millisecond
	defaultSampleTimeout   = 2600 * time.Millisecond
	loginInterval          = 30 * time.Second
	maxTokenAge            = 15 * time.Minute
	maxBody                = 64 << 10
	defaultMaxConnsPerHost = 64
)

var (
	// ErrAuthentication 表示面板管理员身份或令牌无效。
	ErrAuthentication = errors.New("面板鉴权失败")
	// ErrUnavailable 表示面板不可达或采样超时。
	ErrUnavailable = errors.New("面板暂不可用")
	// ErrResponse 表示面板响应不符合预期契约。
	ErrResponse = errors.New("面板响应异常")
	// ErrNotFound 表示面板找不到指定的账户。
	ErrNotFound = errors.New("面板账户不存在")

	versionPattern = regexp.MustCompile(`^v?[0-9]+\.[0-9]+\.[0-9]+(?:[-+][a-zA-Z0-9.-]{1,35})?$`)
)

type credentials struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type cachedToken struct {
	value   string
	expires time.Time
}

// Client 通过固定 HTTPS 源站缓存令牌，并按允许的接口读写账户。
type Client struct {
	origin      string
	secret      credentials
	http        *httpclient.Client
	raw         *http.Client
	timeout     time.Duration
	now         func() time.Time
	mu          sync.RWMutex
	flightOnce  sync.Once
	loginFlight *cache.Singleflight[*cachedToken]
	token       *cachedToken
	nextLogin   time.Time
	loginErr    error
}

type clientOptions struct {
	endpoint httputil.RemoteEndpointOptions
}

// ClientOption 自定义面板 HTTP 客户端的可选配置。
type ClientOption func(*clientOptions)

// WithEndpointOptions 注入远程端点的 SSRF 防护与安全拨号选项。
func WithEndpointOptions(opts httputil.RemoteEndpointOptions) ClientOption {
	return func(o *clientOptions) {
		o.endpoint = opts
	}
}

// NewClient 从配置的文件读取凭据并使用正常的 HTTPS 证书验证。
func NewClient(c config.PanelConfig) (*Client, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	file, err := os.Open(c.CredentialsFile)
	if err != nil {
		return nil, errors.New("VPN 面板凭据文件无法打开")
	}
	defer file.Close()
	var secret credentials
	if readJSON(file, &secret) != nil || strings.TrimSpace(secret.Username) == "" || secret.Password == "" {
		return nil, errors.New("VPN 面板凭据文件格式无效")
	}
	return NewCredentialClient(c, secret.Username, secret.Password,
		WithEndpointOptions(httputil.RemoteEndpointOptions{AllowedEndpointHosts: []string{c.Origin}}),
	)
}

// NewCredentialClient 为一个面板配置创建独立传输、熔断器和令牌缓存。
func NewCredentialClient(c config.PanelConfig, username, password string, opts ...ClientOption) (*Client, error) {
	if err := c.ValidateTransport(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(username) == "" || password == "" {
		return nil, errors.New("VPN 面板凭据无效")
	}
	var clientOpts clientOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&clientOpts)
		}
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.CAFile != "" {
		pem, readErr := os.ReadFile(c.CAFile)
		roots, poolErr := x509.SystemCertPool()
		if readErr != nil || poolErr != nil || !roots.AppendCertsFromPEM(pem) {
			return nil, errors.New("VPN 面板 CA 文件无法加载")
		}
		tlsConfig.RootCAs = roots
	}
	requestTimeout, sampleTimeout := defaultRequestTimeout, defaultSampleTimeout
	if c.Timeout > 0 {
		requestTimeout, sampleTimeout = c.Timeout, c.Timeout
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = defaultMaxConnsPerHost
	transport.MaxConnsPerHost = defaultMaxConnsPerHost
	transport.Proxy = nil
	if c.ProxyURL != "" {
		proxy, _ := url.Parse(c.ProxyURL)
		transport.Proxy = http.ProxyURL(proxy)
	} else {
		endpointOpts := clientOpts.endpoint
		if endpointOpts.DialTimeout <= 0 {
			endpointOpts.DialTimeout = requestTimeout
		}
		transport.DialContext = httputil.SafeDialContext(endpointOpts)
	}
	transport.TLSClientConfig = tlsConfig
	raw := &http.Client{
		Transport: transport,
		Timeout:   requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Client{
		origin: strings.TrimSuffix(c.Origin, "/"), secret: credentials{Username: username, Password: password}, raw: raw,
		http:        httpclient.NewClient(httpclient.Config{ServiceName: "marzban", MaxRetries: 0}, raw),
		timeout:     sampleTimeout,
		now:         time.Now,
		loginFlight: cache.NewSingleflight[*cachedToken](sampleTimeout),
	}, nil
}

// Close 释放面板的空闲 HTTP 连接。
func (c *Client) Close() { c.raw.CloseIdleConnections() }

// Version 拿到面板可见的版本号，令牌被拒绝时最多补做一次采样。
func (c *Client) Version(ctx context.Context) (string, error) {
	var body struct {
		Version string `json:"version"`
	}
	if err := c.get(ctx, "/api/system", "/api/system", &body); err != nil {
		return "", err
	}
	if !versionPattern.MatchString(body.Version) {
		return "", ErrResponse
	}
	return body.Version, nil
}

func (c *Client) get(ctx context.Context, path, route string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	for range 2 {
		token, err := c.accessToken(ctx)
		if err != nil {
			return err
		}
		err = c.request(ctx, http.MethodGet, path, route, token.value, nil, out)
		if errors.Is(err, ErrAuthentication) {
			if err := c.invalidate(ctx, token); err != nil {
				return err
			}
			continue
		}
		return err
	}
	return ErrAuthentication
}

func (c *Client) flight() *cache.Singleflight[*cachedToken] {
	c.flightOnce.Do(func() {
		if c.loginFlight == nil {
			c.loginFlight = cache.NewSingleflight[*cachedToken](c.timeout)
		}
	})
	return c.loginFlight
}

func (c *Client) invalidate(ctx context.Context, token *cachedToken) error {
	if err := ctx.Err(); err != nil {
		return ErrUnavailable
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token == token {
		c.token = nil
		c.loginErr = ErrAuthentication
	}
	return nil
}

func (c *Client) accessToken(ctx context.Context) (*cachedToken, error) {
	if err := ctx.Err(); err != nil {
		return nil, ErrUnavailable
	}
	c.mu.RLock()
	now := c.now()
	if c.token != nil && now.Before(c.token.expires) {
		tok := c.token
		c.mu.RUnlock()
		return tok, nil
	}
	if now.Before(c.nextLogin) {
		loginErr := c.loginErr
		c.mu.RUnlock()
		if loginErr != nil {
			return nil, loginErr
		}
		return nil, ErrAuthentication
	}
	c.mu.RUnlock()

	tok, err := c.flight().Do(ctx, "login", func(runCtx context.Context) (*cachedToken, error) {
		c.mu.Lock()
		now := c.now()
		if c.token != nil && now.Before(c.token.expires) {
			tok := c.token
			c.mu.Unlock()
			return tok, nil
		}
		if now.Before(c.nextLogin) {
			loginErr := c.loginErr
			c.mu.Unlock()
			if loginErr != nil {
				return nil, loginErr
			}
			return nil, ErrAuthentication
		}
		c.mu.Unlock()

		tok, loginErr := c.login(runCtx)

		c.mu.Lock()
		c.nextLogin = now.Add(loginInterval)
		c.token = tok
		c.loginErr = loginErr
		c.mu.Unlock()
		return tok, loginErr
	})
	if err != nil {
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return nil, ErrUnavailable
		}
		return nil, err
	}
	return tok, nil
}

func (c *Client) login(ctx context.Context) (*cachedToken, error) {
	form := url.Values{"username": {c.secret.Username}, "password": {c.secret.Password}, "grant_type": {"password"}}
	var body struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
	}
	if err := c.request(ctx, http.MethodPost, "/api/admin/token", "/api/admin/token", "", strings.NewReader(form.Encode()), &body); err != nil {
		return nil, err
	}
	if !strings.EqualFold(body.TokenType, "bearer") || len(body.AccessToken) > 8192 {
		return nil, ErrResponse
	}
	parts := strings.Split(body.AccessToken, ".")
	if len(parts) != 3 {
		return nil, ErrResponse
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	var claims struct {
		Subject string `json:"sub"`
		Access  string `json:"access"`
		Expiry  int64  `json:"exp"`
	}
	// 声明仅来自经 HTTPS 验证的登录响应，实际令牌有效性由面板验证。
	if err != nil || json.Unmarshal(payload, &claims) != nil || parts[0] == "" || parts[2] == "" {
		return nil, ErrResponse
	}
	if claims.Subject != c.secret.Username || (claims.Access != "admin" && claims.Access != "sudo") {
		return nil, ErrAuthentication
	}
	now := c.now()
	expires := now.Add(maxTokenAge)
	if claims.Expiry != 0 {
		upstreamExpiry := time.Unix(claims.Expiry, 0).Add(-5 * time.Second)
		if !now.Before(upstreamExpiry) {
			return nil, ErrAuthentication
		}
		if upstreamExpiry.Before(expires) {
			expires = upstreamExpiry
		}
	}
	return &cachedToken{value: body.AccessToken, expires: expires}, nil
}

func (c *Client) request(ctx context.Context, method, path, route, token string, form io.Reader, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.origin+path, form)
	if err != nil {
		return ErrUnavailable
	}
	req.Header.Set("Accept", "application/json")
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.DoWithRoute(req, route)
	if err != nil {
		return ErrUnavailable
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		if route == "/api/users" {
			return readBoundedJSON(resp.Body, out, 2<<20)
		}
		return readJSON(resp.Body, out)
	case http.StatusNotFound, http.StatusForbidden:
		if route == "/api/user/:username" || route == "/api/user/:username/usage" {
			return ErrNotFound
		}
		if resp.StatusCode == http.StatusForbidden {
			return ErrAuthentication
		}
		return ErrUnavailable
	case http.StatusUnauthorized:
		return ErrAuthentication
	default:
		return ErrUnavailable
	}
}

func readJSON(r io.Reader, out any) error {
	return readBoundedJSON(r, out, maxBody)
}

func readBoundedJSON(r io.Reader, out any, limit int64) error {
	body, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return ErrUnavailable
	}
	if int64(len(body)) > limit || json.Unmarshal(body, out) != nil {
		return ErrResponse
	}
	return nil
}
