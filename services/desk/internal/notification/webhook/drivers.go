package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
)

const (
	// DefaultHTTPTimeout 定义 Webhook 外部投递单次请求超时。
	DefaultHTTPTimeout = 8 * time.Second
	maxResponseRead    = 2048
	maxCustomHeaders   = 16
)

var forbiddenHeaderNames = map[string]bool{
	"host":                  true,
	"content-length":        true,
	"transfer-encoding":     true,
	"connection":            true,
	"x-blade-signature-256": true,
	"x-blade-timestamp":     true,
}

// Message 描述待通过 Webhook / IM 机器人投递的脱敏消息载荷。
type Message struct {
	EventCode string
	Title     string
	Body      string
	ActionURL string
	Timestamp time.Time
	TraceID   string
}

// DeliveryReceipt 记录单次 Webhook HTTP 投递的脱敏回执。
type DeliveryReceipt struct {
	StatusCode int
	LatencyMs  int32
	Summary    string
}

// ValidateEndpointURL 校验 Webhook 目标地址并强制执行 SSRF 防护（返回 48709）。
func ValidateEndpointURL(ctx context.Context, rawURL string, opts httputil.RemoteEndpointOptions) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n\t ") {
		return xerr.NewCode(xerr.NotifWebhookSSRFBlocked)
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" || u.User != nil {
		return xerr.NewCode(xerr.NotifWebhookSSRFBlocked)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && !(opts.AllowPrivateEndpoint && scheme == "http") {
		return xerr.NewCode(xerr.NotifWebhookSSRFBlocked)
	}
	if u.Fragment != "" {
		return xerr.NewCode(xerr.NotifWebhookSSRFBlocked)
	}
	if opts.EndpointName == "" {
		opts.EndpointName = "Webhook 地址"
	}
	// DingTalk / WeCom 等真实机器人地址携带 access_token / key 查询参数，
	// 仅剥离路径与查询参数构造 origin 交给 httputil.ValidateRemoteEndpoint 执行 SSRF 校验，真实拨号仍走 SafeDialContext。
	originURL := u.Scheme + "://" + u.Host
	if err := httputil.ValidateRemoteEndpoint(ctx, originURL, opts); err != nil {
		return xerr.NewCode(xerr.NotifWebhookSSRFBlocked)
	}
	return nil
}

// MaskEndpointHost 仅保留主机名（含非默认端口），剥离路径、Token 与查询参数。
func MaskEndpointHost(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Host
}

// ParseCustomHeaders 校验并解析自定义请求头 JSON 对象（禁止控制字符与受保护签名头）。
func ParseCustomHeaders(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var parsed map[string]string
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		return nil, errors.New("custom_headers must be a JSON string object")
	}
	if len(parsed) > maxCustomHeaders {
		return nil, fmt.Errorf("custom_headers exceeds max count %d", maxCustomHeaders)
	}
	clean := make(map[string]string, len(parsed))
	for k, v := range parsed {
		name := strings.TrimSpace(k)
		if name == "" || strings.ContainsAny(name, "\r\n:") || strings.ContainsAny(v, "\r\n") {
			return nil, errors.New("invalid custom header entry")
		}
		if forbiddenHeaderNames[strings.ToLower(name)] {
			return nil, fmt.Errorf("custom header %q is reserved", name)
		}
		clean[name] = v
	}
	return clean, nil
}

// NewSafeHTTPClient 构造接入 pkg/httputil 防 SSRF 安全拨号器并禁止重定向跟随的 HTTP 客户端。
func NewSafeHTTPClient(opts httputil.RemoteEndpointOptions) *http.Client {
	transport := &http.Transport{
		DialContext:         httputil.SafeDialContext(opts),
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        16,
		IdleConnTimeout:     30 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}
	return &http.Client{
		Timeout:   DefaultHTTPTimeout,
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			// 禁止自动跟随重定向，防止 302 跳转绕过 SSRF 校验。
			return http.ErrUseLastResponse
		},
	}
}

// BuildSignedRequest 根据驱动类型构造报文与签名（不泄露原始密钥到错误文本）。
func BuildSignedRequest(
	ctx context.Context,
	driver string,
	endpointURL string,
	secret []byte,
	customHeaders map[string]string,
	msg Message,
) (*http.Request, error) {
	ts := msg.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	tsSec := strconv.FormatInt(ts.Unix(), 10)
	tsMs := strconv.FormatInt(ts.UnixMilli(), 10)

	targetURL := endpointURL
	var payload any
	extraHeaders := make(map[string]string)

	switch driver {
	case model.WebhookDriverFeishu:
		body := msg.Body
		if msg.ActionURL != "" {
			body = body + "\n" + msg.ActionURL
		}
		card := map[string]any{
			"msg_type": "interactive",
			"card": map[string]any{
				"header": map[string]any{
					"title": map[string]any{"tag": "plain_text", "content": msg.Title},
				},
				"elements": []any{
					map[string]any{
						"tag": "div",
						"text": map[string]any{
							"tag":     "lark_md",
							"content": body,
						},
					},
				},
			},
		}
		if len(secret) > 0 {
			card["timestamp"] = tsSec
			card["sign"] = computeFeishuSign(tsSec, secret)
		}
		payload = card

	case model.WebhookDriverDingTalk:
		mdText := "### " + msg.Title + "\n\n" + msg.Body
		if msg.ActionURL != "" {
			mdText += "\n\n" + msg.ActionURL
		}
		payload = map[string]any{
			"msgtype": "markdown",
			"markdown": map[string]any{
				"title": msg.Title,
				"text":  mdText,
			},
		}
		if len(secret) > 0 {
			parsed, err := url.Parse(endpointURL)
			if err != nil {
				return nil, xerr.NewCode(xerr.NotifWebhookSSRFBlocked)
			}
			q := parsed.Query()
			q.Set("timestamp", tsMs)
			q.Set("sign", computeDingTalkSign(tsMs, secret))
			parsed.RawQuery = q.Encode()
			targetURL = parsed.String()
		}

	case model.WebhookDriverWeCom:
		mdText := "### " + msg.Title + "\n" + msg.Body
		if msg.ActionURL != "" {
			mdText += "\n" + msg.ActionURL
		}
		payload = map[string]any{
			"msgtype": "markdown",
			"markdown": map[string]any{
				"content": mdText,
			},
		}

	case model.WebhookDriverGeneric:
		payload = map[string]any{
			"event_code": msg.EventCode,
			"title":      msg.Title,
			"body":       msg.Body,
			"action_url": msg.ActionURL,
			"trace_id":   msg.TraceID,
			"timestamp":  ts.UTC().Format(time.RFC3339),
		}

	default:
		return nil, fmt.Errorf("unsupported webhook driver: %s", driver)
	}

	rawBody, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	if driver == model.WebhookDriverGeneric {
		extraHeaders["X-Blade-Timestamp"] = tsSec
		if len(secret) > 0 {
			extraHeaders["X-Blade-Signature-256"] = computeGenericSignature(tsSec, rawBody, secret)
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(rawBody))
	if err != nil {
		return nil, errors.New("build webhook request failed")
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("User-Agent", "go-blade-notifier/1.0")
	for k, v := range customHeaders {
		req.Header.Set(k, v)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	return req, nil
}

// Send 执行单次防 SSRF Webhook POST 请求，返回脱敏回执（严禁把完整 URL 或密钥写入错误）。
func Send(
	ctx context.Context,
	client *http.Client,
	opts httputil.RemoteEndpointOptions,
	driver string,
	endpointURL string,
	secret []byte,
	customHeaders map[string]string,
	msg Message,
) (DeliveryReceipt, error) {
	if err := ValidateEndpointURL(ctx, endpointURL, opts); err != nil {
		return DeliveryReceipt{Summary: "blocked by SSRF policy"}, err
	}
	req, err := BuildSignedRequest(ctx, driver, endpointURL, secret, customHeaders, msg)
	if err != nil {
		return DeliveryReceipt{Summary: "request build failed"}, err
	}
	if client == nil {
		client = NewSafeHTTPClient(opts)
	}

	start := time.Now()
	resp, err := client.Do(req)
	latency := int32(time.Since(start).Milliseconds())
	if err != nil {
		// 刻意不回传原始 err（net/url.Error 可能内嵌完整带 Token 的 URL）。
		return DeliveryReceipt{
			LatencyMs: latency,
			Summary:   "webhook request failed",
		}, xerr.NewCodeError(xerr.NotifWebhookTestFailed, "Webhook 请求失败，请检查目标主机连通性")
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseRead))
	receipt := DeliveryReceipt{
		StatusCode: resp.StatusCode,
		LatencyMs:  latency,
		Summary:    fmt.Sprintf("HTTP %d (%dms)", resp.StatusCode, latency),
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		receipt.Summary = fmt.Sprintf("HTTP %d redirect blocked", resp.StatusCode)
		return receipt, xerr.NewCode(xerr.NotifWebhookSSRFBlocked)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return receipt, xerr.NewCodeError(xerr.NotifWebhookTestFailed, fmt.Sprintf("Webhook 返回异常状态码 HTTP %d", resp.StatusCode))
	}
	if bizCode, hasBizErr := parseProviderBusinessError(driver, bodyBytes); hasBizErr {
		receipt.Summary = fmt.Sprintf("HTTP %d provider error code=%d (%dms)", resp.StatusCode, bizCode, latency)
		return receipt, xerr.NewCodeError(xerr.NotifWebhookTestFailed, fmt.Sprintf("Webhook 平台返回业务错误码 %d", bizCode))
	}
	return receipt, nil
}

// parseProviderBusinessError 解析飞书/钉钉/企业微信在 HTTP 200 下返回的 JSON 业务错误码。
func parseProviderBusinessError(driver string, body []byte) (code int, failed bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0, false
	}
	switch driver {
	case model.WebhookDriverFeishu:
		var resp struct {
			Code       *int `json:"code"`
			StatusCode *int `json:"StatusCode"`
		}
		if err := json.Unmarshal(trimmed, &resp); err != nil {
			return 0, false
		}
		if resp.Code != nil && *resp.Code != 0 {
			return *resp.Code, true
		}
		if resp.StatusCode != nil && *resp.StatusCode != 0 {
			return *resp.StatusCode, true
		}
	case model.WebhookDriverDingTalk, model.WebhookDriverWeCom:
		var resp struct {
			ErrCode *int `json:"errcode"`
		}
		if err := json.Unmarshal(trimmed, &resp); err != nil {
			return 0, false
		}
		if resp.ErrCode != nil && *resp.ErrCode != 0 {
			return *resp.ErrCode, true
		}
	}
	return 0, false
}

func computeFeishuSign(timestamp string, secret []byte) string {
	stringToSign := []byte(timestamp + "\n" + string(secret))
	mac := hmac.New(sha256.New, stringToSign)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func computeDingTalkSign(timestampMs string, secret []byte) string {
	stringToSign := []byte(timestampMs + "\n" + string(secret))
	mac := hmac.New(sha256.New, secret)
	mac.Write(stringToSign)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func computeGenericSignature(timestampSec string, body, secret []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestampSec))
	mac.Write([]byte("."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
