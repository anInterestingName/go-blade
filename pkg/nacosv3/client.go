package nacosv3

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// CodeSuccess 表示 Nacos v3 接口调用成功。
	CodeSuccess = 0
	// CodeResourceNotFound 表示 Nacos v3 资源不存在（ErrorCode.RESOURCE_NOT_FOUND = 20004）。
	CodeResourceNotFound = 20004
	// CodeResourceConflict 表示 Nacos v3 资源并发冲突或 CAS MD5 不匹配（ErrorCode.RESOURCE_CONFLICT = 20005）。
	CodeResourceConflict = 20005

	// DefaultTimeout 为 Nacos v3 HTTP 客户端默认超时。
	DefaultTimeout = 5 * time.Second
	// DefaultMaxBodyBytes 为 Nacos v3 响应体最大读取字节数。
	DefaultMaxBodyBytes = 4 << 20
	// DefaultReadbackTimeout 为配置发布后回读一致性校验的默认超时时间。
	DefaultReadbackTimeout = 5 * time.Second
	// DefaultReadbackPollInterval 为配置发布后回读一致性校验的默认轮询间隔。
	DefaultReadbackPollInterval = 150 * time.Millisecond
)

var (
	// ErrNotFound 表示目标 Nacos 配置或命名空间资源不存在（HTTP 404 或业务码 20004）。
	ErrNotFound = errors.New("nacosv3: resource not found")
	// ErrCASConflict 表示 Nacos 配置 CAS 乐观锁 MD5 冲突（HTTP 409 或业务码 20005）。
	ErrCASConflict = errors.New("nacosv3: cas md5 conflict")
	// ErrPlaintextHostDenied 表示非回环/非私有内网地址违反 dev 明文 HTTP 边界。
	ErrPlaintextHostDenied = errors.New("nacosv3: plaintext host denied")
)

// ServerEndpoint 描述单个 Nacos v3 服务端节点连接参数。
type ServerEndpoint struct {
	Scheme      string
	IPAddr      string
	Port        uint64
	ContextPath string
}

// ClientOptions 控制 Nacos v3 HTTP 客户端的协议、超时、自定义 CA 与 DNS 解析策略。
type ClientOptions struct {
	IsDev         bool
	Timeout       time.Duration
	FallbackCAPEM string
	MaxBodyBytes  int64
	LookupNetIP   LookupNetIPFunc
}

// Session 封装与单个 Nacos v3 节点建立的无重定向、无代理安全 HTTP 会话。
type Session struct {
	client       *http.Client
	base         url.URL
	token        string
	maxBodyBytes int64
}

// BuildHTTPClient 构造遵循环境安全边界、禁用环境变量代理与自动重定向的 Nacos v3 HTTP 客户端及基础 URL。
func BuildHTTPClient(ctx context.Context, server ServerEndpoint, opts ClientOptions) (*http.Client, url.URL, error) {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	scheme := strings.TrimSpace(server.Scheme)
	if scheme == "" {
		scheme = "http"
	}
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 64
	if transport.MaxIdleConns < 128 {
		transport.MaxIdleConns = 128
	}
	switch scheme {
	case "https":
		if strings.TrimSpace(opts.FallbackCAPEM) != "" {
			pool, poolErr := x509.SystemCertPool()
			if poolErr != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if !pool.AppendCertsFromPEM([]byte(opts.FallbackCAPEM)) {
				return nil, url.URL{}, errors.New("Nacos fallback CA 证书格式无效")
			}
			transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
		}
	case "http":
		if opts.IsDev {
			if err := ValidateDevPlaintextHostWithLookup(ctx, server.IPAddr, opts.LookupNetIP); err != nil {
				return nil, url.URL{}, fmt.Errorf("%w: dev 环境仅允许通过 HTTP 访问回环或私有内网 Nacos: %w", ErrPlaintextHostDenied, err)
			}
			transport.DialContext = NewDevPrivateDialContextWithLookup(&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}, opts.LookupNetIP)
		} else if !IsLoopbackHost(server.IPAddr) {
			return nil, url.URL{}, errors.New("非 dev 环境的远程 Nacos 必须使用 HTTPS")
		}
	default:
		return nil, url.URL{}, fmt.Errorf("不支持的 Nacos 协议 %q", scheme)
	}
	basePath := strings.TrimRight(server.ContextPath, "/")
	if basePath == "" {
		basePath = "/nacos"
	}
	base := url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(server.IPAddr, strconv.FormatUint(server.Port, 10)),
		Path:   basePath,
	}
	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, base, nil
}

// Connect 建立与指定 Nacos 节点的 HTTP 客户端并在提供账号密码时执行 v3 登录换取访问令牌。
func Connect(ctx context.Context, server ServerEndpoint, username, password string, opts ClientOptions) (*Session, error) {
	client, base, err := BuildHTTPClient(ctx, server, opts)
	if err != nil {
		return nil, err
	}
	maxBytes := opts.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBodyBytes
	}
	var token string
	if username != "" || password != "" {
		if username == "" || password == "" {
			return nil, errors.New("Nacos 认证用户名与密码必须同时提供")
		}
		token, err = Login(ctx, client, base, username, password, maxBytes)
		if err != nil {
			return nil, err
		}
	}
	return NewSession(client, base, token, maxBytes), nil
}

// NewSession 使用已初始化的 HTTP 客户端、基础 URL 与可选令牌创建 Nacos v3 会话。
func NewSession(client *http.Client, base url.URL, token string, maxBodyBytes int64) *Session {
	if maxBodyBytes <= 0 {
		maxBodyBytes = DefaultMaxBodyBytes
	}
	return &Session{
		client:       client,
		base:         base,
		token:        token,
		maxBodyBytes: maxBodyBytes,
	}
}

// Login 调用 Nacos v3 `v3/auth/user/login` 接口换取 JWT 访问令牌。
func Login(ctx context.Context, client *http.Client, base url.URL, username, password string, maxBodyBytes int64) (string, error) {
	if maxBodyBytes <= 0 {
		maxBodyBytes = DefaultMaxBodyBytes
	}
	form := url.Values{
		"username": {username},
		"password": {password},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.JoinPath("v3/auth/user/login").String(), strings.NewReader(form.Encode()))
	if err != nil {
		return "", errors.New("构造 Nacos 登录请求失败")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	res, err := client.Do(req)
	if err != nil {
		return "", errors.New("连接 Nacos 登录接口失败")
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Nacos 登录失败（HTTP %d）", res.StatusCode)
	}
	var payload struct {
		AccessToken string `json:"accessToken"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, maxBodyBytes)).Decode(&payload); err != nil || payload.AccessToken == "" {
		return "", errors.New("Nacos 登录响应未返回有效令牌")
	}
	return payload.AccessToken, nil
}

// GetClientConfig 通过 `v3/client/cs/config` 只读客户端接口读取配置及 MD5 摘要。
func (s *Session) GetClientConfig(ctx context.Context, namespaceID, group, dataID string) ([]byte, string, bool, error) {
	return s.getConfig(ctx, "v3/client/cs/config", namespaceID, group, dataID)
}

// GetAdminConfig 通过 `v3/admin/cs/config` 管理接口读取配置及 MD5 摘要。
func (s *Session) GetAdminConfig(ctx context.Context, namespaceID, group, dataID string) ([]byte, string, bool, error) {
	return s.getConfig(ctx, "v3/admin/cs/config", namespaceID, group, dataID)
}

func (s *Session) getConfig(ctx context.Context, relPath, namespaceID, group, dataID string) ([]byte, string, bool, error) {
	endpoint := s.base.JoinPath(relPath)
	endpoint.RawQuery = url.Values{
		"namespaceId": {namespaceID},
		"groupName":   {group},
		"dataId":      {dataID},
	}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, "", false, errors.New("构造 Nacos 读取请求失败")
	}
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
		req.Header.Set("accessToken", s.token)
	}

	res, err := s.client.Do(req)
	if err != nil {
		return nil, "", false, fmt.Errorf("读取 Nacos 配置 %s 失败", dataID)
	}
	defer res.Body.Close()

	if res.StatusCode == http.StatusNotFound {
		return nil, "", false, nil
	}
	if res.StatusCode != http.StatusOK {
		return nil, "", false, fmt.Errorf("读取 Nacos 配置 %s 失败（HTTP %d）", dataID, res.StatusCode)
	}

	var result struct {
		Code *int            `json:"code"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, s.maxBodyBytes)).Decode(&result); err != nil {
		return nil, "", false, fmt.Errorf("解析 Nacos 配置 %s 响应失败", dataID)
	}
	if result.Code == nil {
		return nil, "", false, fmt.Errorf("Nacos 配置 %s 响应缺少状态码", dataID)
	}
	if *result.Code == CodeResourceNotFound {
		return nil, "", false, nil
	}
	if *result.Code != CodeSuccess {
		return nil, "", false, fmt.Errorf("读取 Nacos 配置 %s 失败（code=%d）", dataID, *result.Code)
	}
	trimmedData := bytes.TrimSpace(result.Data)
	if len(trimmedData) == 0 || bytes.Equal(trimmedData, []byte("null")) {
		return nil, "", false, nil
	}
	var payload struct {
		Content string `json:"content"`
		MD5     string `json:"md5"`
	}
	if err := json.Unmarshal(trimmedData, &payload); err != nil {
		return nil, "", false, fmt.Errorf("解析 Nacos 配置 %s 数据载荷失败", dataID)
	}
	if strings.TrimSpace(payload.Content) == "" {
		return nil, "", false, nil
	}
	digest := strings.TrimSpace(payload.MD5)
	if digest == "" {
		sum := md5.Sum([]byte(payload.Content))
		digest = hex.EncodeToString(sum[:])
	}
	return []byte(payload.Content), digest, true, nil
}

// PublishAdminConfig 通过 `v3/admin/cs/config` 发布配置；当 casMD5 非空时启用 CAS 乐观锁并同时设置请求头与表单字段。
// 遵循 Nacos v3.2.2 协议语义：20005 / HTTP 409 返回 ErrCASConflict，20004 返回 ErrNotFound。
func (s *Session) PublishAdminConfig(ctx context.Context, namespaceID, group, dataID, content, configType, casMD5 string) error {
	if strings.TrimSpace(configType) == "" {
		configType = "json"
	}
	endpoint := s.base.JoinPath("v3/admin/cs/config").String()
	form := url.Values{
		"namespaceId": {namespaceID},
		"groupName":   {group},
		"dataId":      {dataID},
		"content":     {content},
		"type":        {configType},
	}
	if casMD5 != "" {
		form.Set("casMd5", casMD5)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return errors.New("构造 Nacos 发布请求失败")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if casMD5 != "" {
		req.Header.Set("casMd5", casMD5)
	}
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
		req.Header.Set("accessToken", s.token)
	}

	res, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("提交 Nacos 发布请求失败（dataId=%s）", dataID)
	}
	defer res.Body.Close()

	var result struct {
		Code *int `json:"code"`
		Data bool `json:"data"`
	}
	decodeErr := json.NewDecoder(io.LimitReader(res.Body, s.maxBodyBytes)).Decode(&result)

	if res.StatusCode == http.StatusConflict || (decodeErr == nil && result.Code != nil && *result.Code == CodeResourceConflict) {
		return fmt.Errorf("%w: Nacos CAS 乐观锁冲突，远端 %s 已被修改，拒绝覆盖（namespace=%s group=%s）",
			ErrCASConflict, dataID, namespaceID, group)
	}
	if decodeErr == nil && result.Code != nil && *result.Code == CodeResourceNotFound {
		return fmt.Errorf("%w: Nacos 目标配置或命名空间不存在（dataId=%s namespace=%s group=%s code=%d）",
			ErrNotFound, dataID, namespaceID, group, CodeResourceNotFound)
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("发布 Nacos 配置 %s 失败（HTTP %d）", dataID, res.StatusCode)
	}
	if decodeErr != nil {
		return fmt.Errorf("解析 Nacos 发布 %s 响应失败", dataID)
	}
	if result.Code == nil || *result.Code != CodeSuccess || !result.Data {
		return fmt.Errorf("发布 Nacos 配置 %s 被拒绝（namespace=%s group=%s）", dataID, namespaceID, group)
	}
	return nil
}

// GetNamespace 通过 `v3/admin/core/namespace` 检查指定命名空间是否已存在。
func (s *Session) GetNamespace(ctx context.Context, namespaceID string) (bool, error) {
	trimmed := strings.TrimSpace(namespaceID)
	if trimmed == "" || trimmed == "public" {
		return true, nil
	}
	endpoint := s.base.JoinPath("v3/admin/core/namespace")
	endpoint.RawQuery = url.Values{"namespaceId": {trimmed}}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return false, errors.New("构造 Nacos 命名空间查询请求失败")
	}
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
		req.Header.Set("accessToken", s.token)
	}

	res, err := s.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("查询 Nacos 命名空间 %s 失败", trimmed)
	}
	defer res.Body.Close()

	if res.StatusCode == http.StatusNotFound {
		return false, nil
	}
	var result struct {
		Code *int            `json:"code"`
		Data json.RawMessage `json:"data"`
	}
	decodeErr := json.NewDecoder(io.LimitReader(res.Body, s.maxBodyBytes)).Decode(&result)
	if res.StatusCode == http.StatusOK && decodeErr == nil && result.Code != nil {
		if *result.Code == CodeResourceNotFound {
			return false, nil
		}
		if *result.Code == CodeSuccess {
			trimmedData := bytes.TrimSpace(result.Data)
			return len(trimmedData) > 0 && !bytes.Equal(trimmedData, []byte("null")), nil
		}
		return false, fmt.Errorf("查询 Nacos 命名空间 %s 失败（code=%d）", trimmed, *result.Code)
	}
	if decodeErr == nil && result.Code != nil && *result.Code == CodeResourceNotFound {
		return false, nil
	}
	return false, fmt.Errorf("查询 Nacos 命名空间 %s 失败（HTTP %d）", trimmed, res.StatusCode)
}

// EnsureNamespace 幂等确保目标 Nacos 命名空间存在；新建时返回 created=true，已存在或 public 返回 created=false。
func (s *Session) EnsureNamespace(ctx context.Context, namespaceID, namespaceName, namespaceDesc string) (bool, error) {
	trimmed := strings.TrimSpace(namespaceID)
	if trimmed == "" || trimmed == "public" {
		return false, nil
	}
	exists, err := s.GetNamespace(ctx, trimmed)
	if err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}

	displayName := strings.TrimSpace(namespaceName)
	if displayName == "" {
		displayName = trimmed
	}
	form := url.Values{
		"namespaceId":       {trimmed},
		"customNamespaceId": {trimmed},
		"namespaceName":     {displayName},
	}
	if desc := strings.TrimSpace(namespaceDesc); desc != "" {
		form.Set("namespaceDesc", desc)
	}

	endpoint := s.base.JoinPath("v3/admin/core/namespace").String()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return false, errors.New("构造 Nacos 命名空间创建请求失败")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
		req.Header.Set("accessToken", s.token)
	}

	res, err := s.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("创建 Nacos 命名空间 %s 失败", trimmed)
	}
	defer res.Body.Close()

	var result struct {
		Code *int `json:"code"`
		Data bool `json:"data"`
	}
	decodeErr := json.NewDecoder(io.LimitReader(res.Body, s.maxBodyBytes)).Decode(&result)
	if res.StatusCode == http.StatusOK && decodeErr == nil && result.Code != nil && *result.Code == CodeSuccess && result.Data {
		return true, nil
	}

	// 并发创建或重复初始化时回查一次，确认已存在则按幂等成功处理。
	recheckExists, recheckErr := s.GetNamespace(ctx, trimmed)
	if recheckErr == nil && recheckExists {
		return false, nil
	}
	if decodeErr == nil && result.Code != nil {
		return false, fmt.Errorf("创建 Nacos 命名空间 %s 失败（HTTP %d, code=%d）", trimmed, res.StatusCode, *result.Code)
	}
	return false, fmt.Errorf("创建 Nacos 命名空间 %s 失败（HTTP %d）", trimmed, res.StatusCode)
}

// WaitReadback 轮询 `v3/admin/cs/config` 直到远端内容与 expected 完全一致或超时。
func (s *Session) WaitReadback(ctx context.Context, namespaceID, group, dataID, expected string, timeout, pollInterval time.Duration) ([]byte, error) {
	if timeout <= 0 {
		timeout = DefaultReadbackTimeout
	}
	if pollInterval <= 0 {
		pollInterval = DefaultReadbackPollInterval
	}
	verifyCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	for {
		actual, _, found, err := s.GetAdminConfig(verifyCtx, namespaceID, group, dataID)
		if err == nil && found && string(actual) == expected {
			return actual, nil
		}
		timer := time.NewTimer(pollInterval)
		select {
		case <-verifyCtx.Done():
			timer.Stop()
			return nil, fmt.Errorf("Nacos 配置 %s 发布后的回读一致性校验超时（namespace=%s group=%s）", dataID, namespaceID, group)
		case <-timer.C:
		}
	}
}
