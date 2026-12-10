// Package jwt 提供通用 OAuth2 client_credentials 机器访问令牌获取、Singleflight 归并与提前续期缓存能力。
package jwt

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	defaultMachineTokenCacheMaxEntries = 4096
	defaultMachineTokenFetchTimeout    = 5 * time.Second
)

// MachineTokenError 表示向 OAuth2 令牌端点申请或校验机器访问令牌时的固定类别错误。
// 错误文本仅包含稳定诊断分类，避免将密钥或上游响应体写入日志。
type MachineTokenError struct {
	// Reason 是适合写入诊断日志的固定失败类别。
	Reason string
	// HTTPStatus 记录令牌端点返回的 HTTP 状态码（非 HTTP 错误时为 0）。
	HTTPStatus int
}

// Error 返回固定失败类别字符串。
func (e *MachineTokenError) Error() string { return e.Reason }

// MachineTokenSourceConfig 定义构造 MachineTokenSource 所需的 OAuth2 端点与客户端凭据。
type MachineTokenSourceConfig struct {
	// TokenEndpoint OAuth2 令牌端点完整 URL（例如 https://hydra-rpc/oauth2/token）。
	TokenEndpoint string
	// Issuer 期望的令牌签发方（用于本地 JWKS 验签确认）。
	Issuer string
	// JWKSURL 验签用 JWKS 端点 URL；为空且提供 Issuer 时自动推导为 Issuer + ".well-known/jwks.json"。
	JWKSURL string
	// ClientID OAuth2 client_credentials 客户端标识。
	ClientID string
	// ClientSecret OAuth2 client_credentials 客户端密钥。
	ClientSecret string
}

// MachineTokenRequest 定义一次机器访问令牌申请所需的目标受众与授权 Scope 列表。
type MachineTokenRequest struct {
	// Audience 目标服务或资源的受众标识（如 service-system 或外部 API 受众）。
	Audience string
	// Scopes 本次申请的 OAuth2 Scope 列表；令牌签发后将核验其包含全部请求的 Scope。
	Scopes []string
}

// MachineTokenSourceOption 定义 MachineTokenSource 的可选构造参数。
type MachineTokenSourceOption func(*MachineTokenSource)

// WithMachineHTTPClient 注入用于访问令牌端点与 JWKS 的自定义 HTTP 客户端（例如绑定系统 CA 或内网私有 CA）。
func WithMachineHTTPClient(client *http.Client) MachineTokenSourceOption {
	return func(s *MachineTokenSource) {
		if client != nil {
			s.client = client
		}
	}
}

// WithMachineValidator 注入自定义 MachineValidator 实例；未注入时根据 Issuer 与 JWKSURL 自动构造。
func WithMachineValidator(validator *MachineValidator) MachineTokenSourceOption {
	return func(s *MachineTokenSource) {
		if validator != nil {
			s.validate = validator
		}
	}
}

// WithMachineTokenCacheMaxEntries 设置进程内令牌缓存的最大条目数上限（默认 4096）。
func WithMachineTokenCacheMaxEntries(limit int) MachineTokenSourceOption {
	return func(s *MachineTokenSource) {
		if limit > 0 {
			s.maxEntries = limit
		}
	}
}

// WithMachineTokenTimeout 设置单次向令牌端点申请令牌的超时时间（默认 5 秒）。
func WithMachineTokenTimeout(timeout time.Duration) MachineTokenSourceOption {
	return func(s *MachineTokenSource) {
		if timeout > 0 {
			s.fetchTimeout = timeout
		}
	}
}

type cachedMachineToken struct {
	value   string
	refresh time.Time
}

// MachineTokenSource 负责基于 OAuth2 client_credentials 获取、本地验签并缓存机器访问令牌。
// 与 gRPC 协议及内网私有 CA 完全解耦，可供内网 RPC 拦截器与通用出站 HTTP 客户端统一复用。
type MachineTokenSource struct {
	client       *http.Client
	validate     *MachineValidator
	endpoint     string
	clientID     string
	secret       string
	maxEntries   int
	fetchTimeout time.Duration
	now          func() time.Time
	mu           sync.Mutex
	cache        map[string]cachedMachineToken
	inFlight     singleflight.Group
}

// NewMachineTokenSource 创建支持 Singleflight 并发归并、本地验签确认与提前续期缓存的机器令牌源。
func NewMachineTokenSource(cfg MachineTokenSourceConfig, opts ...MachineTokenSourceOption) (*MachineTokenSource, error) {
	endpoint := strings.TrimSpace(cfg.TokenEndpoint)
	clientID := strings.TrimSpace(cfg.ClientID)
	secret := strings.TrimSpace(cfg.ClientSecret)
	if endpoint == "" || clientID == "" || secret == "" {
		return nil, errors.New("机器令牌源需要非空的 TokenEndpoint、ClientID 与 ClientSecret")
	}
	s := &MachineTokenSource{
		endpoint:     endpoint,
		clientID:     clientID,
		secret:       secret,
		maxEntries:   defaultMachineTokenCacheMaxEntries,
		fetchTimeout: defaultMachineTokenFetchTimeout,
		now:          time.Now,
		cache:        make(map[string]cachedMachineToken),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.client == nil {
		s.client = &http.Client{
			Timeout:   s.fetchTimeout,
			Transport: defaultJWTPooledTransport(),
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	if s.validate == nil {
		issuer := strings.TrimSpace(cfg.Issuer)
		jwksURL := strings.TrimSpace(cfg.JWKSURL)
		if jwksURL == "" && issuer != "" {
			jwksURL = strings.TrimRight(issuer, "/") + "/.well-known/jwks.json"
		}
		if issuer == "" || jwksURL == "" {
			return nil, errors.New("机器令牌源需要配置 MachineValidator 或 Issuer/JWKSURL 用于本地验签确认")
		}
		s.validate = NewMachineValidator(jwksURL, issuer, s.client)
	}
	return s, nil
}

// ClientID 返回当前令牌源绑定的 OAuth2 客户端标识。
func (s *MachineTokenSource) ClientID() string {
	return s.clientID
}

// Token 按目标受众与 Scope 列表获取可用的机器访问令牌。
// 命中有效缓存时直接返回；并发缺失请求通过 Singleflight 归并为单次上游申请。
func (s *MachineTokenSource) Token(ctx context.Context, req MachineTokenRequest) (string, error) {
	audience := strings.TrimSpace(req.Audience)
	scopes := normalizeMachineScopes(req.Scopes)
	cacheKey := machineTokenCacheKey(audience, scopes)
	if cached := s.cached(cacheKey); cached != "" {
		return cached, nil
	}
	result := s.inFlight.DoChan(cacheKey, func() (any, error) {
		if cached := s.cached(cacheKey); cached != "" {
			return cached, nil
		}
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.fetchTimeout)
		defer cancel()
		return s.fetch(fetchCtx, audience, scopes, cacheKey)
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case r := <-result:
		if r.Err != nil {
			return "", r.Err
		}
		return r.Val.(string), nil
	}
}

func (s *MachineTokenSource) cached(cacheKey string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.cache[cacheKey]
	if s.now().Before(v.refresh) {
		return v.value
	}
	return ""
}

func (s *MachineTokenSource) fetch(ctx context.Context, audience string, scopes []string, cacheKey string) (string, error) {
	form := url.Values{
		"grant_type": {"client_credentials"},
	}
	if audience != "" {
		form.Set("audience", audience)
	}
	if len(scopes) > 0 {
		form.Set("scope", strings.Join(scopes, " "))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", &MachineTokenError{Reason: "token_request_invalid"}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(url.QueryEscape(s.clientID), url.QueryEscape(s.secret))
	resp, err := s.client.Do(req)
	if err != nil {
		return "", &MachineTokenError{Reason: machineTokenTransportReason(err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", &MachineTokenError{Reason: "token_endpoint_status", HTTPStatus: resp.StatusCode}
	}
	var result struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&result) != nil || !strings.EqualFold(result.TokenType, "Bearer") {
		return "", &MachineTokenError{Reason: "token_response_invalid", HTTPStatus: resp.StatusCode}
	}
	claims, err := s.validate.Validate(ctx, result.AccessToken, audience)
	if err != nil {
		reason := "token_validation"
		switch {
		case errors.Is(err, ErrMachineJWKSUnavailable):
			reason = "token_jwks_unavailable"
		case errors.Is(err, ErrMachineTokenNotActive):
			reason = "token_not_active"
		case errors.Is(err, ErrTokenExpired):
			reason = "token_expired"
		}
		return "", &MachineTokenError{Reason: reason, HTTPStatus: resp.StatusCode}
	}
	if claims.ClientID != s.clientID || !hasAllMachineScopes(claims.Scopes, scopes) {
		return "", &MachineTokenError{Reason: "token_grants_mismatch", HTTPStatus: resp.StatusCode}
	}
	now := s.now()
	remaining := claims.ExpiresAt.Sub(now)
	if remaining <= 0 {
		return "", &MachineTokenError{Reason: "token_expired", HTTPStatus: resp.StatusCode}
	}
	refresh := claims.ExpiresAt.Add(-min(5*time.Second, remaining/10))
	s.mu.Lock()
	for k, item := range s.cache {
		if !now.Before(item.refresh) {
			delete(s.cache, k)
		}
	}
	if len(s.cache) < s.maxEntries {
		s.cache[cacheKey] = cachedMachineToken{value: result.AccessToken, refresh: refresh}
	}
	s.mu.Unlock()
	return result.AccessToken, nil
}

func normalizeMachineScopes(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		for _, field := range strings.Fields(item) {
			if _, ok := seen[field]; ok {
				continue
			}
			seen[field] = struct{}{}
			out = append(out, field)
		}
	}
	return out
}

func machineTokenCacheKey(audience string, scopes []string) string {
	sorted := slices.Clone(scopes)
	slices.Sort(sorted)
	return audience + "\x00" + strings.Join(sorted, " ")
}

func hasAllMachineScopes(granted, required []string) bool {
	for _, scope := range required {
		if !slices.Contains(granted, scope) {
			return false
		}
	}
	return true
}

func machineTokenTransportReason(err error) string {
	var certErr *tls.CertificateVerificationError
	var netErr net.Error
	switch {
	case errors.As(err, &netErr) && netErr.Timeout():
		return "token_transport_timeout"
	case errors.As(err, &certErr):
		return "token_transport_tls_certificate"
	default:
		return "token_transport"
	}
}
