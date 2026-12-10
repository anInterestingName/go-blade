package mail

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/xerr"
)

// ResendProvider 实现基于 HTTPS 443 的 Resend REST API 邮件传输驱动。
type ResendProvider struct{}

// Name 返回 RESEND_API 驱动名称。
func (p *ResendProvider) Name() string { return ProviderResendAPI }

type resendSendPayload struct {
	From    string   `json:"from"`
	To      []string `json:"to"`
	Subject string   `json:"subject"`
	HTML    string   `json:"html,omitempty"`
	Text    string   `json:"text,omitempty"`
	ReplyTo string   `json:"reply_to,omitempty"`
}

type resendSendResponse struct {
	ID string `json:"id"`
}

type resendErrorResponse struct {
	Name    string `json:"name"`
	Message string `json:"message"`
}

// Send 通过 HTTPS 调用 Resend /emails 接口投递邮件并返回上游回执消息 ID。
func (p *ResendProvider) Send(ctx context.Context, cfg ChannelConfig, msg Message, opts DialOptions) (SendResult, error) {
	start := time.Now()
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultDeliveryTimeout)
		defer cancel()
	}
	if err := ValidateChannelConfig(cfg, true); err != nil {
		return SendResult{}, err
	}
	originURL, host, _, err := resolveResendOrigin(cfg, opts)
	if err != nil {
		return SendResult{}, err
	}
	payload, err := buildResendPayload(cfg, msg)
	if err != nil {
		return SendResult{}, err
	}

	client, closeTransport := newResendHTTPClient(host, opts)
	defer closeTransport()

	msgID, _, err := postResendEmail(ctx, client, originURL, cfg.Secret, payload)
	if err != nil {
		return SendResult{}, err
	}
	return SendResult{
		Provider:          ProviderResendAPI,
		ProviderMessageID: msgID,
		LatencyMs:         int32(time.Since(start).Milliseconds()),
	}, nil
}

// Diagnose 按 NETWORK_TLS -> AUTH -> TEST_DELIVERY 顺序执行 Resend API 诊断。
func (p *ResendProvider) Diagnose(ctx context.Context, cfg ChannelConfig, testMsg *Message, opts DialOptions) (SendResult, []DiagnosticStep, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultDeliveryTimeout)
		defer cancel()
	}
	steps := []DiagnosticStep{
		{Stage: StageNetworkTLS, Status: StepSkipped},
		{Stage: StageAuth, Status: StepSkipped},
		{Stage: StageTestDelivery, Status: StepSkipped},
	}

	if err := ValidateChannelConfig(cfg, true); err != nil {
		steps[0] = DiagnosticStep{
			Stage:     StageNetworkTLS,
			Status:    StepFailed,
			ErrorCode: "INVALID_CONFIG",
			Message:   err.Error(),
		}
		return SendResult{}, steps, err
	}
	originURL, host, port, err := resolveResendOrigin(cfg, opts)
	if err != nil {
		steps[0] = stepFromError(StageNetworkTLS, err, 0)
		return SendResult{}, steps, err
	}

	var payload resendSendPayload
	if testMsg != nil {
		payload, err = buildResendPayload(cfg, *testMsg)
		if err != nil {
			steps[2] = DiagnosticStep{
				Stage:     StageTestDelivery,
				Status:    StepFailed,
				ErrorCode: "INVALID_MESSAGE",
				Message:   err.Error(),
			}
			return SendResult{}, steps, err
		}
	}

	// 1. NETWORK_TLS（SSRF 校验 + TLS 1.2+ 握手）
	t0 := time.Now()
	if err := probeHTTPSHandshake(ctx, host, port, opts); err != nil {
		steps[0] = stepFromError(StageNetworkTLS, err, time.Since(t0))
		return SendResult{}, steps, err
	}
	steps[0] = DiagnosticStep{
		Stage:     StageNetworkTLS,
		Status:    StepPassed,
		Message:   fmt.Sprintf("已通过 HTTPS (TLS 1.2+) 连通 %s", host),
		LatencyMs: int32(time.Since(t0).Milliseconds()),
	}

	client, closeTransport := newResendHTTPClient(host, opts)
	defer closeTransport()

	// 2 & 3. AUTH + optional TEST_DELIVERY
	if testMsg == nil {
		t1 := time.Now()
		authMsg, authErr := probeResendAuth(ctx, client, originURL, cfg.Secret)
		if authErr != nil {
			steps[1] = stepFromError(StageAuth, authErr, time.Since(t1))
			return SendResult{}, steps, authErr
		}
		steps[1] = DiagnosticStep{
			Stage:     StageAuth,
			Status:    StepPassed,
			Message:   authMsg,
			LatencyMs: int32(time.Since(t1).Milliseconds()),
		}
		steps[2] = DiagnosticStep{
			Stage:   StageTestDelivery,
			Status:  StepSkipped,
			Message: "仅测试连接与 API Key 鉴权，未发送测试邮件",
		}
		return SendResult{Provider: ProviderResendAPI}, steps, nil
	}

	t1 := time.Now()
	msgID, statusCode, sendErr := postResendEmail(ctx, client, originURL, cfg.Secret, payload)
	elapsed := time.Since(t1)
	if sendErr != nil {
		if de, ok := AsDeliveryError(sendErr); ok && de.Stage == ErrStageSSRF {
			steps[0] = stepFromError(StageNetworkTLS, sendErr, time.Since(t0))
			return SendResult{}, steps, sendErr
		}
		if statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden {
			steps[1] = stepFromError(StageAuth, sendErr, elapsed)
			return SendResult{}, steps, sendErr
		}
		if statusCode >= 200 && statusCode < 500 {
			steps[1] = DiagnosticStep{
				Stage:   StageAuth,
				Status:  StepPassed,
				Message: "API Key 鉴权通过",
			}
		} else {
			steps[1] = DiagnosticStep{
				Stage:   StageAuth,
				Status:  StepSkipped,
				Message: "上游异常或网络中断，未确认 API Key 鉴权结果",
			}
		}
		steps[2] = stepFromError(StageTestDelivery, sendErr, elapsed)
		return SendResult{}, steps, sendErr
	}

	steps[1] = DiagnosticStep{
		Stage:   StageAuth,
		Status:  StepPassed,
		Message: "API Key 鉴权通过",
	}
	steps[2] = DiagnosticStep{
		Stage:     StageTestDelivery,
		Status:    StepPassed,
		Message:   fmt.Sprintf("测试邮件已提交至 %s", MaskEmail(testMsg.To)),
		LatencyMs: int32(elapsed.Milliseconds()),
	}
	return SendResult{
		Provider:          ProviderResendAPI,
		ProviderMessageID: msgID,
		LatencyMs:         int32(time.Since(t0).Milliseconds()),
	}, steps, nil
}

func resolveResendOrigin(cfg ChannelConfig, opts DialOptions) (origin, host, port string, err error) {
	raw := strings.TrimSpace(cfg.Host)
	if raw == "" {
		raw = DefaultResendOrigin
	}
	u, parseErr := url.Parse(raw)
	if parseErr != nil || !strings.EqualFold(u.Scheme, "https") || strings.TrimSpace(u.Hostname()) == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", "", "", xerr.NewCodeError(xerr.RequestParamError, "RESEND_API 端点必须为合法的 https:// Origin")
	}
	host = u.Hostname()
	port = u.Port()
	if port == "" {
		port = "443"
	}
	if port != "443" {
		allowCustomLocalPort := opts.AllowLocalDebugHost && (isLocalhostName(host) || isLoopbackLiteral(host))
		if !allowCustomLocalPort {
			return "", "", "", xerr.NewCodeError(xerr.RequestParamError, "RESEND_API 仅允许 HTTPS 443 端口")
		}
	}
	basePath := strings.TrimRight(u.Path, "/")
	origin = fmt.Sprintf("https://%s%s", u.Host, basePath)
	return origin, host, port, nil
}

func isLoopbackLiteral(host string) bool {
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Unmap().IsLoopback()
}

func buildResendPayload(cfg ChannelConfig, msg Message) (resendSendPayload, error) {
	fromAddr, err := ValidateEmailAddress(cfg.FromAddress)
	if err != nil {
		return resendSendPayload{}, err
	}
	if err := ValidateHeaderValue("from_name", cfg.FromName); err != nil {
		return resendSendPayload{}, err
	}
	replyTo := ""
	if strings.TrimSpace(cfg.ReplyTo) != "" {
		replyTo, err = ValidateEmailAddress(cfg.ReplyTo)
		if err != nil {
			return resendSendPayload{}, err
		}
	}
	toAddr, err := ValidateEmailAddress(msg.To)
	if err != nil {
		return resendSendPayload{}, err
	}
	if err := ValidateHeaderValue("subject", msg.Subject); err != nil {
		return resendSendPayload{}, err
	}
	if strings.TrimSpace(msg.Subject) == "" {
		return resendSendPayload{}, xerr.NewCodeError(xerr.RequestParamError, "邮件主题不能为空")
	}

	p := resendSendPayload{
		From:    formatFromHeader(fromAddr, cfg.FromName),
		To:      []string{toAddr},
		Subject: msg.Subject,
		ReplyTo: replyTo,
	}
	format := strings.TrimSpace(msg.Format)
	if format == FormatHTML && strings.TrimSpace(msg.HTMLBody) != "" {
		p.HTML = msg.HTMLBody
		if strings.TrimSpace(msg.TextBody) != "" {
			p.Text = msg.TextBody
		} else {
			p.Text = HTMLToPlainText(msg.HTMLBody)
		}
	} else {
		p.Text = msg.TextBody
	}
	return p, nil
}

const maxResendTransportCache = 64

type resendTransportKey struct {
	serverName          string
	allowLocalDebugHost bool
	dialTimeout         time.Duration
	ioTimeout           time.Duration
}

type resendTransportEntry struct {
	tr       *http.Transport
	lastUsed time.Time
}

var (
	resendTransportMu    sync.Mutex
	resendTransportCache = make(map[resendTransportKey]*resendTransportEntry)
)

func getOrCreateResendTransport(serverName string, opts DialOptions) (*http.Transport, func()) {
	serverName = strings.ToLower(strings.TrimSpace(serverName))
	// 携带自定义 Lookup 或自定义 TLSConfig（常见于单测 CA 注入）时严格使用独立连接池，防止跨配置/跨测试串扰。
	if opts.Lookup != nil || opts.TLSConfig != nil {
		tr := &http.Transport{
			DialContext:           SafeDialContext(opts),
			TLSClientConfig:       buildTLSConfig(serverName, opts),
			TLSHandshakeTimeout:   effectiveDialTimeout(opts),
			ResponseHeaderTimeout: effectiveIOTimeout(opts),
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
		}
		return tr, tr.CloseIdleConnections
	}

	key := resendTransportKey{
		serverName:          serverName,
		allowLocalDebugHost: opts.AllowLocalDebugHost,
		dialTimeout:         effectiveDialTimeout(opts),
		ioTimeout:           effectiveIOTimeout(opts),
	}

	now := time.Now()
	resendTransportMu.Lock()
	defer resendTransportMu.Unlock()
	if entry, ok := resendTransportCache[key]; ok {
		entry.lastUsed = now
		return entry.tr, func() {}
	}
	if len(resendTransportCache) >= maxResendTransportCache {
		var oldestKey resendTransportKey
		var oldestTime time.Time
		first := true
		for k, entry := range resendTransportCache {
			if first || entry.lastUsed.Before(oldestTime) {
				oldestKey, oldestTime, first = k, entry.lastUsed, false
			}
		}
		if !first {
			if old := resendTransportCache[oldestKey]; old != nil && old.tr != nil {
				old.tr.CloseIdleConnections()
			}
			delete(resendTransportCache, oldestKey)
		}
	}

	isolatedOpts := DialOptions{
		AllowLocalDebugHost: opts.AllowLocalDebugHost,
		DialTimeout:         key.dialTimeout,
		IOTimeout:           key.ioTimeout,
	}
	tr := &http.Transport{
		DialContext:           SafeDialContext(isolatedOpts),
		TLSClientConfig:       buildTLSConfig(serverName, isolatedOpts),
		TLSHandshakeTimeout:   key.dialTimeout,
		ResponseHeaderTimeout: key.ioTimeout,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
	}
	resendTransportCache[key] = &resendTransportEntry{tr: tr, lastUsed: now}
	return tr, func() {}
}

func newResendHTTPClient(serverName string, opts DialOptions) (*http.Client, func()) {
	transport, closeTransport := getOrCreateResendTransport(serverName, opts)
	client := &http.Client{
		Transport: transport,
		Timeout:   effectiveIOTimeout(opts),
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return &DeliveryError{
				Stage:     ErrStageSSRF,
				ErrorCode: "HTTP_REDIRECT_BLOCKED",
				Message:   "邮件 API 禁止跨地址重定向",
				BizCode:   xerr.MailSSRFBlocked,
				Cause:     xerr.NewCode(xerr.MailSSRFBlocked),
			}
		},
	}
	return client, closeTransport
}

func probeHTTPSHandshake(ctx context.Context, host, port string, opts DialOptions) error {
	dialFn := SafeDialContext(opts)
	conn, err := dialFn(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return err
	}
	defer conn.Close()
	hsCtx, cancel := context.WithTimeout(ctx, effectiveDialTimeout(opts))
	defer cancel()
	tlsConn := tls.Client(conn, buildTLSConfig(host, opts))
	if err := tlsConn.HandshakeContext(hsCtx); err != nil {
		return &DeliveryError{
			Stage:      ErrStageTLS,
			ErrorCode:  "TLS_HANDSHAKE_FAILED",
			Message:    "HTTPS TLS 握手或证书校验失败",
			Suggestion: "请确认 API Origin 使用有效 HTTPS 证书且支持 TLS 1.2+。",
			BizCode:    xerr.MailDeliveryFailed,
			Cause:      err,
		}
	}
	_ = tlsConn.Close()
	return nil
}

func probeResendAuth(ctx context.Context, client *http.Client, origin, secret string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/domains", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", unwrapResendTransportError(err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return "Resend API Key 鉴权通过", nil
	}
	var errResp resendErrorResponse
	_ = json.Unmarshal(body, &errResp)
	lowerMsg := strings.ToLower(errResp.Message)
	// Resend 仅发信权限的 API Key 访问 /domains 返回 401 restricted_api_key，此时 Key 本身是合法的。
	if (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) &&
		(strings.EqualFold(errResp.Name, "restricted_api_key") || strings.Contains(lowerMsg, "restricted to only send emails")) {
		return "Resend 仅发信权限 API Key 已识别（可通过发送测试邮件完整验证）", nil
	}
	return "", classifyResendHTTPError(resp.StatusCode, errResp)
}

func postResendEmail(ctx context.Context, client *http.Client, origin, secret string, payload resendSendPayload) (string, int, error) {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return "", 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/emails", bytes.NewReader(bodyBytes))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return "", 0, unwrapResendTransportError(err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		var okResp resendSendResponse
		_ = json.Unmarshal(respBody, &okResp)
		return strings.TrimSpace(okResp.ID), resp.StatusCode, nil
	}
	var errResp resendErrorResponse
	_ = json.Unmarshal(respBody, &errResp)
	return "", resp.StatusCode, classifyResendHTTPError(resp.StatusCode, errResp)
}

func unwrapResendTransportError(err error) *DeliveryError {
	if de, ok := AsDeliveryError(err); ok {
		return de
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &DeliveryError{
			Stage:      ErrStageHTTPAPI,
			ErrorCode:  "HTTP_TIMEOUT",
			Message:    "Resend API 请求超时",
			Suggestion: "请检查服务端出站 HTTPS 443 网络连通性。",
			BizCode:    xerr.MailDeliveryFailed,
			Cause:      err,
		}
	}
	return &DeliveryError{
		Stage:      ErrStageHTTPAPI,
		ErrorCode:  "HTTP_TRANSPORT_FAILED",
		Message:    "Resend API 网络请求失败",
		Suggestion: "请检查 API Origin 地址及 HTTPS 出站连通性。",
		BizCode:    xerr.MailDeliveryFailed,
		Cause:      err,
	}
}

func classifyResendHTTPError(statusCode int, errResp resendErrorResponse) *DeliveryError {
	errCode := fmt.Sprintf("HTTP_%d", statusCode)
	stage := ErrStageHTTPAPI
	msg := fmt.Sprintf("Resend API 投递失败（HTTP %d）", statusCode)
	suggestion := "请核对 Resend API Key 与已验证的发件域名。"

	switch statusCode {
	case http.StatusUnauthorized:
		stage = ErrStageAuth
		msg = "Resend API Key 无效或已失效（HTTP 401）"
		suggestion = "请重新核对或轮换 Resend API Key。"
	case http.StatusForbidden:
		stage = ErrStageAuth
		msg = "Resend API 拒绝访问（HTTP 403）"
		suggestion = "请确认发件人域名已在 Resend 完成验证且 API Key 具备发信权限。"
	case http.StatusUnprocessableEntity, http.StatusBadRequest:
		msg = fmt.Sprintf("Resend API 请求参数或发件人被拒绝（HTTP %d）", statusCode)
		if strings.EqualFold(errResp.Name, "validation_error") {
			suggestion = "请确认发件人地址归属已验证域名，且收件人邮箱格式正确。"
		}
	case http.StatusTooManyRequests:
		msg = "Resend API 触发速率限制（HTTP 429）"
		suggestion = "请稍后重试或检查 Resend 账户配额。"
	}

	return &DeliveryError{
		Stage:      stage,
		ErrorCode:  errCode,
		Message:    msg,
		Suggestion: suggestion,
		BizCode:    xerr.MailDeliveryFailed,
	}
}
