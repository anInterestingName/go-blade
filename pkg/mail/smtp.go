package mail

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/smtp"
	"net/textproto"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/xerr"
)

// SMTPProvider 实现强制 TLS（STARTTLS / IMPLICIT_TLS）的 SMTP 邮件驱动。
type SMTPProvider struct{}

// Name 返回 SMTP 驱动名称。
func (p *SMTPProvider) Name() string { return ProviderSMTP }

// Send 通过安全拨号与强制 TLS 的 SMTP 会话投递邮件。
func (p *SMTPProvider) Send(ctx context.Context, cfg ChannelConfig, msg Message, opts DialOptions) (SendResult, error) {
	start := time.Now()
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultDeliveryTimeout)
		defer cancel()
	}
	if err := ValidateChannelConfig(cfg, true); err != nil {
		return SendResult{}, err
	}
	rawMIME, toAddr, err := prepareSMTPPayload(cfg, msg)
	if err != nil {
		return SendResult{}, err
	}

	client, cleanup, err := dialAndHandshakeSMTP(ctx, cfg, opts)
	if err != nil {
		return SendResult{}, err
	}
	defer cleanup()

	if err := authenticateSMTP(client, cfg); err != nil {
		return SendResult{}, err
	}
	if err := transmitSMTP(client, strings.TrimSpace(cfg.FromAddress), toAddr, rawMIME); err != nil {
		return SendResult{}, err
	}
	return SendResult{
		Provider:  ProviderSMTP,
		LatencyMs: int32(time.Since(start).Milliseconds()),
	}, nil
}

// Diagnose 按 NETWORK_TLS -> AUTH -> TEST_DELIVERY 顺序执行 SMTP 诊断并复用单次会话。
func (p *SMTPProvider) Diagnose(ctx context.Context, cfg ChannelConfig, testMsg *Message, opts DialOptions) (SendResult, []DiagnosticStep, error) {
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

	var rawMIME []byte
	var toAddr string
	if testMsg != nil {
		var err error
		rawMIME, toAddr, err = prepareSMTPPayload(cfg, *testMsg)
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

	// 1. NETWORK_TLS
	t0 := time.Now()
	client, cleanup, err := dialAndHandshakeSMTP(ctx, cfg, opts)
	if err != nil {
		steps[0] = stepFromError(StageNetworkTLS, err, time.Since(t0))
		return SendResult{}, steps, err
	}
	defer cleanup()
	steps[0] = DiagnosticStep{
		Stage:     StageNetworkTLS,
		Status:    StepPassed,
		Message:   fmt.Sprintf("已通过 %s 建立安全 TLS 1.2+ 连接", cfg.SecurityMode),
		LatencyMs: int32(time.Since(t0).Milliseconds()),
	}

	// 2. AUTH
	t1 := time.Now()
	if err := authenticateSMTP(client, cfg); err != nil {
		steps[1] = stepFromError(StageAuth, err, time.Since(t1))
		return SendResult{}, steps, err
	}
	steps[1] = DiagnosticStep{
		Stage:     StageAuth,
		Status:    StepPassed,
		Message:   "SMTP 账号凭据认证通过",
		LatencyMs: int32(time.Since(t1).Milliseconds()),
	}

	// 3. TEST_DELIVERY
	if testMsg == nil {
		steps[2] = DiagnosticStep{
			Stage:   StageTestDelivery,
			Status:  StepSkipped,
			Message: "仅测试连接与认证，未发送测试邮件",
		}
		return SendResult{Provider: ProviderSMTP}, steps, nil
	}

	t2 := time.Now()
	if err := transmitSMTP(client, strings.TrimSpace(cfg.FromAddress), toAddr, rawMIME); err != nil {
		steps[2] = stepFromError(StageTestDelivery, err, time.Since(t2))
		return SendResult{}, steps, err
	}
	deliveryLatency := int32(time.Since(t2).Milliseconds())
	steps[2] = DiagnosticStep{
		Stage:     StageTestDelivery,
		Status:    StepPassed,
		Message:   fmt.Sprintf("测试邮件已提交至 %s", MaskEmail(toAddr)),
		LatencyMs: deliveryLatency,
	}
	return SendResult{
		Provider:  ProviderSMTP,
		LatencyMs: int32(time.Since(t0).Milliseconds()),
	}, steps, nil
}

// BuildMIME 根据通道发件人配置与邮件内容构造标准 RFC 5322 / MIME 字节流（支持 TEXT 与 multipart/alternative）。
func BuildMIME(cfg ChannelConfig, msg Message) ([]byte, error) {
	raw, _, err := prepareSMTPPayload(cfg, msg)
	return raw, err
}

func prepareSMTPPayload(cfg ChannelConfig, msg Message) ([]byte, string, error) {
	fromAddr, err := ValidateEmailAddress(cfg.FromAddress)
	if err != nil {
		return nil, "", err
	}
	if err := ValidateHeaderValue("from_name", cfg.FromName); err != nil {
		return nil, "", err
	}
	replyTo := ""
	if strings.TrimSpace(cfg.ReplyTo) != "" {
		replyTo, err = ValidateEmailAddress(cfg.ReplyTo)
		if err != nil {
			return nil, "", err
		}
	}
	toAddr, err := ValidateEmailAddress(msg.To)
	if err != nil {
		return nil, "", err
	}
	if err := ValidateHeaderValue("subject", msg.Subject); err != nil {
		return nil, "", err
	}
	if strings.TrimSpace(msg.Subject) == "" {
		return nil, "", xerr.NewCodeError(xerr.RequestParamError, "邮件主题不能为空")
	}

	format := strings.TrimSpace(msg.Format)
	if format == "" {
		if strings.TrimSpace(msg.HTMLBody) != "" {
			format = FormatHTML
		} else {
			format = FormatTEXT
		}
	}

	var buf bytes.Buffer
	fmt.Fprintf(&buf, "From: %s\r\n", formatFromHeader(fromAddr, cfg.FromName))
	fmt.Fprintf(&buf, "To: %s\r\n", toAddr)
	if replyTo != "" {
		fmt.Fprintf(&buf, "Reply-To: %s\r\n", replyTo)
	}
	fmt.Fprintf(&buf, "Subject: %s\r\n", mime.BEncoding.Encode("UTF-8", msg.Subject))
	fmt.Fprintf(&buf, "Date: %s\r\n", time.Now().UTC().Format(time.RFC1123Z))
	fmt.Fprintf(&buf, "Message-ID: %s\r\n", generateMessageID(fromAddr))
	fmt.Fprintf(&buf, "MIME-Version: 1.0\r\n")

	if format == FormatHTML && strings.TrimSpace(msg.HTMLBody) != "" {
		boundary := generateMIMEBoundary()
		textBody := msg.TextBody
		if strings.TrimSpace(textBody) == "" {
			textBody = HTMLToPlainText(msg.HTMLBody)
		}
		fmt.Fprintf(&buf, "Content-Type: multipart/alternative; boundary=%q\r\n\r\n", boundary)

		// Part 1: text/plain fallback
		fmt.Fprintf(&buf, "--%s\r\n", boundary)
		fmt.Fprintf(&buf, "Content-Type: text/plain; charset=UTF-8\r\n")
		fmt.Fprintf(&buf, "Content-Transfer-Encoding: quoted-printable\r\n\r\n")
		if err := writeQuotedPrintable(&buf, textBody); err != nil {
			return nil, "", err
		}
		fmt.Fprintf(&buf, "\r\n")

		// Part 2: text/html
		fmt.Fprintf(&buf, "--%s\r\n", boundary)
		fmt.Fprintf(&buf, "Content-Type: text/html; charset=UTF-8\r\n")
		fmt.Fprintf(&buf, "Content-Transfer-Encoding: quoted-printable\r\n\r\n")
		if err := writeQuotedPrintable(&buf, msg.HTMLBody); err != nil {
			return nil, "", err
		}
		fmt.Fprintf(&buf, "\r\n--%s--\r\n", boundary)
	} else {
		fmt.Fprintf(&buf, "Content-Type: text/plain; charset=UTF-8\r\n")
		fmt.Fprintf(&buf, "Content-Transfer-Encoding: quoted-printable\r\n\r\n")
		if err := writeQuotedPrintable(&buf, msg.TextBody); err != nil {
			return nil, "", err
		}
		fmt.Fprintf(&buf, "\r\n")
	}
	return buf.Bytes(), toAddr, nil
}

func writeQuotedPrintable(dst *bytes.Buffer, content string) error {
	qp := quotedprintable.NewWriter(dst)
	if _, err := qp.Write([]byte(content)); err != nil {
		return err
	}
	return qp.Close()
}

func generateMIMEBoundary() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "blade-mail-" + hex.EncodeToString(b[:])
}

func generateMessageID(fromAddr string) string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	domain := "blade.local"
	if at := strings.LastIndexByte(fromAddr, '@'); at > 0 && at < len(fromAddr)-1 {
		domain = fromAddr[at+1:]
	}
	return fmt.Sprintf("<%d.%s@%s>", time.Now().UnixNano(), hex.EncodeToString(b[:]), domain)
}

func resolveSMTPPort(cfg ChannelConfig) int {
	if cfg.Port > 0 {
		return cfg.Port
	}
	if cfg.SecurityMode == SecurityImplicitTLS {
		return 465
	}
	return 587
}

func normalizeSMTPHost(raw string) string {
	h := strings.TrimSpace(raw)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	return h
}

func dialAndHandshakeSMTP(ctx context.Context, cfg ChannelConfig, opts DialOptions) (*smtp.Client, func(), error) {
	host := normalizeSMTPHost(cfg.Host)
	port := resolveSMTPPort(cfg)
	dialFn := SafeDialContext(opts)
	rawConn, err := dialFn(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, nil, err
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = rawConn.Close()
		case <-done:
		}
	}()

	closeAll := func(c *smtp.Client) func() {
		return func() {
			if c != nil {
				_ = c.Close()
			}
			close(done)
			_ = rawConn.Close()
		}
	}

	// 每次网络读写独立设置超时预算，同时遵守 ctx 总截止时间。
	ioConn := &smtpTimeoutConn{
		Conn:    rawConn,
		ctx:     ctx,
		timeout: effectiveIOTimeout(opts),
	}
	tlsCfg := buildTLSConfig(host, opts)

	var smtpConn net.Conn = ioConn
	implicitTLS := cfg.SecurityMode == SecurityImplicitTLS
	if implicitTLS {
		tlsConn := tls.Client(ioConn, tlsCfg)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			closeAll(nil)()
			return nil, nil, classifySMTPError(ErrStageTLS, "TLS 握手或证书校验失败", "请确认端口 465/2465 支持隐式 TLS 且证书域名与主机一致。", err)
		}
		smtpConn = tlsConn
	}

	client, err := smtp.NewClient(smtpConn, host)
	if err != nil {
		closeAll(nil)()
		return nil, nil, classifySMTPError(ErrStageTCPConnect, "SMTP 服务握手失败", "请确认目标主机与端口为有效的 SMTP 服务。", err)
	}

	if !implicitTLS {
		if ok, _ := client.Extension("STARTTLS"); !ok {
			closeAll(client)()
			return nil, nil, &DeliveryError{
				Stage:      ErrStageTLS,
				ErrorCode:  "TLS_NOT_SUPPORTED",
				Message:    "目标 SMTP 服务不支持 STARTTLS 加密传输，已拒绝明文发送",
				Suggestion: "请改用支持 STARTTLS 的 587 端口或切换为隐式 TLS 465 端口。",
				BizCode:    xerr.MailDeliveryFailed,
			}
		}
		if err := client.StartTLS(tlsCfg); err != nil {
			closeAll(client)()
			return nil, nil, classifySMTPError(ErrStageTLS, "SMTP STARTTLS 升级或证书校验失败", "请确认端口 587 支持 TLS 1.2+ 且证书有效。", err)
		}
	}

	return client, closeAll(client), nil
}

func authenticateSMTP(client *smtp.Client, cfg ChannelConfig) error {
	host := normalizeSMTPHost(cfg.Host)
	username := strings.TrimSpace(cfg.Username)
	secret := cfg.Secret

	auth := smtp.PlainAuth("", username, secret, host)
	if ok, params := client.Extension("AUTH"); ok {
		upper := strings.ToUpper(params)
		if !strings.Contains(upper, "PLAIN") && strings.Contains(upper, "LOGIN") {
			auth = &smtpLoginAuth{username: username, password: secret, host: host}
		}
	}
	if err := client.Auth(auth); err != nil {
		return classifySMTPError(ErrStageAuth, "SMTP 身份认证失败", "请核对登录账号及客户端专用密码/API Key 是否正确。", err)
	}
	return nil
}

func transmitSMTP(client *smtp.Client, fromAddr, toAddr string, rawMIME []byte) error {
	if err := client.Mail(fromAddr); err != nil {
		return classifySMTPError(ErrStageData, "SMTP 发件人地址被拒绝", "请确认发件人域名已完成 SPF/DKIM 验证且与认证账号匹配。", err)
	}
	if err := client.Rcpt(toAddr); err != nil {
		return classifySMTPError(ErrStageData, "SMTP 收件人地址被拒绝", "请检查测试收件地址是否合法可达。", err)
	}
	w, err := client.Data()
	if err != nil {
		return classifySMTPError(ErrStageData, "SMTP DATA 提交失败", "请检查邮局发送限额或内容风控策略。", err)
	}
	if _, err := w.Write(rawMIME); err != nil {
		_ = w.Close()
		return classifySMTPError(ErrStageData, "SMTP 邮件正文写入失败", "", err)
	}
	if err := w.Close(); err != nil {
		return classifySMTPError(ErrStageData, "SMTP 邮件正文被上游拒绝", "请检查发件人域名验证及内容策略。", err)
	}
	// 正文提交已收到 250 OK，QUIT 断连不再覆盖成功状态。
	_ = client.Quit()
	return nil
}

type smtpTimeoutConn struct {
	net.Conn
	ctx     context.Context
	timeout time.Duration
}

func (c *smtpTimeoutConn) deadline() time.Time {
	d := time.Now().Add(c.timeout)
	if limit, ok := c.ctx.Deadline(); ok && limit.Before(d) {
		return limit
	}
	return d
}

func (c *smtpTimeoutConn) Read(p []byte) (int, error) {
	if err := c.SetReadDeadline(c.deadline()); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c *smtpTimeoutConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(c.deadline()); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

// smtpLoginAuth 实现强制 TLS 下的 SMTP AUTH LOGIN 兼容机制（适配仅声明 LOGIN 的企业邮局）。
type smtpLoginAuth struct {
	username string
	password string
	host     string
}

func (a *smtpLoginAuth) Start(server *smtp.ServerInfo) (string, []byte, error) {
	if !server.TLS {
		return "", nil, errors.New("unencrypted connection")
	}
	if server.Name != a.host {
		return "", nil, errors.New("wrong host name")
	}
	return "LOGIN", nil, nil
}

func (a *smtpLoginAuth) Next(fromServer []byte, more bool) ([]byte, error) {
	if !more {
		return nil, nil
	}
	prompt := strings.ToLower(strings.TrimSpace(string(fromServer)))
	switch {
	case strings.Contains(prompt, "username"):
		return []byte(a.username), nil
	case strings.Contains(prompt, "password"):
		return []byte(a.password), nil
	default:
		return nil, errors.New("unexpected SMTP LOGIN challenge")
	}
}

func classifySMTPError(stage, summary, suggestion string, err error) *DeliveryError {
	if de, ok := AsDeliveryError(err); ok {
		return de
	}
	errCode := stage + "_FAILED"
	var tpErr *textproto.Error
	if errors.As(err, &tpErr) {
		errCode = fmt.Sprintf("SMTP_%d", tpErr.Code)
		summary = fmt.Sprintf("%s（SMTP %d）", summary, tpErr.Code)
	} else {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			errCode = stage + "_TIMEOUT"
			summary = summary + "（连接或响应超时）"
		}
	}
	return &DeliveryError{
		Stage:      stage,
		ErrorCode:  errCode,
		Message:    summary,
		Suggestion: suggestion,
		BizCode:    xerr.MailDeliveryFailed,
		Cause:      err,
	}
}

func stepFromError(stage string, err error, elapsed time.Duration) DiagnosticStep {
	if de, ok := AsDeliveryError(err); ok {
		return DiagnosticStep{
			Stage:      stage,
			Status:     StepFailed,
			ErrorCode:  de.ErrorCode,
			Message:    de.Message,
			Suggestion: de.Suggestion,
			LatencyMs:  int32(elapsed.Milliseconds()),
		}
	}
	var ce *xerr.CodeError
	if errors.As(err, &ce) {
		return DiagnosticStep{
			Stage:     stage,
			Status:    StepFailed,
			ErrorCode: fmt.Sprintf("ERR_%d", ce.GetCode()),
			Message:   ce.GetMsg(),
			LatencyMs: int32(elapsed.Milliseconds()),
		}
	}
	return DiagnosticStep{
		Stage:     stage,
		Status:    StepFailed,
		ErrorCode: stage + "_FAILED",
		Message:   "阶段检测失败",
		LatencyMs: int32(elapsed.Milliseconds()),
	}
}
