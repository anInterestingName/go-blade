// Package mail 提供有界且强制 TLS 的 SMTP 邮件发送适配，不提供伪成功兜底。
package mail

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"net/textproto"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
)

// DeliveryTimeout 限制单次邮件投递的总耗时，覆盖连接、TLS、认证与正文受理。
const DeliveryTimeout = 60 * time.Second

const smtpIOTimeout = 30 * time.Second

// Config 定义可选邮箱登录和部署邮件凭据，所有副本须共享摘要密钥。
type Config struct {
	// Enabled 是否显式启用可选能力。
	Enabled bool `json:",optional"`
	// HMACSecret 所有副本共享的独立摘要密钥。
	HMACSecret string `json:",optional"`
	// Host SMTP服务器地址。
	Host string `json:",optional"`
	// Port SMTP 端口，465/2465 使用隐式 TLS，其他端口使用 STARTTLS，零值默认 587。
	Port int `json:",optional"`
	// Username 仅服务端使用的外部服务账号。
	Username string `json:",optional"`
	// Password 仅服务端使用的外部服务凭据。
	Password string `json:",optional"`
	// From 经过配置校验的邮件发件地址。
	From string `json:",optional"`
}

// Sender 抽象生产邮件服务和隔离测试收件箱。
type Sender interface {
	// Send 将验证码交付真实邮件提供方或隔离测试收件箱。
	Send(context.Context, string, string) error
}

const (
	// PurposeVerification 使用通用验证码主题与正文（兼容历史调用，默认映射到登录验证码场景）。
	PurposeVerification = ""
	// PurposeLogin 使用登录验证码场景与文案。
	PurposeLogin = "login"
	// PurposeRegister 使用账号注册验证码场景与文案。
	PurposeRegister = "register"
	// PurposeBindEmail 使用绑定或改绑邮箱验证码场景与文案。
	PurposeBindEmail = "bind"
	// PurposePasswordReset 使用密码重置主题与安全提醒。
	PurposePasswordReset = "reset_password"
)

// PurposeSender 支持为验证码选择相应的邮件文案或业务场景。
type PurposeSender interface {
	// SendWithPurpose 根据用途投递验证码邮件。
	SendWithPurpose(ctx context.Context, to, code, purpose string) error
}

// SendWithPurpose 优先通过支持用途的发送器投递邮件，兼容仅实现基础 Sender 接口的测试桩。
func SendWithPurpose(ctx context.Context, sender Sender, to, code, purpose string) error {
	if sender == nil {
		return errors.New("邮件服务未配置")
	}
	if purposeSender, ok := sender.(PurposeSender); ok {
		return purposeSender.SendWithPurpose(ctx, to, code, purpose)
	}
	return sender.Send(ctx, to, code)
}

// SMTPSender 通过校验证书的隐式 TLS 或 STARTTLS 连接发送验证码。
type SMTPSender struct{ Config Config }

// Validate 检查可执行的 SMTP TLS 配置，不联网也不输出凭据。
func (c Config) Validate() error {
	from, err := mail.ParseAddress(c.From)
	if err != nil || from.Address != c.From || strings.ContainsAny(c.From, "\r\n") || len(c.HMACSecret) < 32 || strings.TrimSpace(c.Host) == "" || strings.ContainsAny(c.Host, " /\\\r\n") || c.Username == "" || c.Password == "" {
		return errors.New("邮件服务配置不完整")
	}
	if c.Port < 0 || c.Port > 65535 {
		return errors.New("邮件端口无效")
	}
	return nil
}

// Send 发送通用验证码邮件。
func (s *SMTPSender) Send(ctx context.Context, to, code string) error {
	return s.SendWithPurpose(ctx, to, code, PurposeVerification)
}

// SendWithPurpose 通过 TLS 发送指定用途的验证码邮件。
func (s *SMTPSender) SendWithPurpose(ctx context.Context, to, code, purpose string) (err error) {
	ctx, cancel := context.WithTimeout(ctx, DeliveryTimeout)
	defer cancel()
	defer func() {
		if err != nil {
			// 本发送器只返回阶段、状态码和超时信息，避免记录提供方原始响应中的敏感内容。
			logger.Component("auth.mail.smtp").Error(ctx, "email delivery failed",
				logger.Event("auth.mail.smtp.failed"),
				logger.Err(err),
			)
		}
	}()
	c := s.Config
	recipient, err := mail.ParseAddress(to)
	if c.Validate() != nil || err != nil || recipient.Address != to || strings.ContainsAny(to, "\r\n") || len(code) != 6 || strings.Trim(code, "0123456789") != "" {
		return errors.New("邮件服务未配置")
	}
	port := c.Port
	if port == 0 {
		port = 587
	}
	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", net.JoinHostPort(c.Host, strconv.Itoa(port)))
	if err != nil {
		return deliveryError("TCP连接", err)
	}
	defer conn.Close()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	client, err := newSMTPClient(ctx, conn, port, &tls.Config{ServerName: c.Host, MinVersion: tls.VersionTLS12})
	if err != nil {
		return err
	}
	defer client.Close()
	return sendSMTPMessage(ctx, client, c, to, code, purpose)
}

func newSMTPClient(ctx context.Context, conn net.Conn, port int, tlsConfig *tls.Config) (*smtp.Client, error) {
	implicitTLS := port == 465 || port == 2465
	// 每次网络读写获得独立等待预算，避免 TLS 和认证耗时挤占 DATA 等后续阶段。
	conn = &smtpTimeoutConn{Conn: conn, ctx: ctx, timeout: smtpIOTimeout}
	smtpConn := conn
	if implicitTLS {
		secure := tls.Client(conn, tlsConfig)
		if err := secure.HandshakeContext(ctx); err != nil {
			return nil, deliveryError("TLS连接", err)
		}
		smtpConn = secure
	}
	client, err := smtp.NewClient(smtpConn, tlsConfig.ServerName)
	if err != nil {
		return nil, deliveryError("SMTP欢迎", err)
	}
	if !implicitTLS {
		if err := client.StartTLS(tlsConfig); err != nil {
			_ = client.Close()
			return nil, deliveryError("TLS连接", err)
		}
	}
	return client, nil
}

type smtpTimeoutConn struct {
	net.Conn
	ctx     context.Context
	timeout time.Duration
}

func (c *smtpTimeoutConn) deadline() time.Time {
	deadline := time.Now().Add(c.timeout)
	if limit, ok := c.ctx.Deadline(); ok && limit.Before(deadline) {
		return limit
	}
	return deadline
}

// Read 为每次网络读取设置独立期限，同时遵守投递上下文的总期限。
func (c *smtpTimeoutConn) Read(p []byte) (int, error) {
	if err := c.SetReadDeadline(c.deadline()); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

// Write 为每次网络写入设置独立期限，同时遵守投递上下文的总期限。
func (c *smtpTimeoutConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(c.deadline()); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func sendSMTPMessage(ctx context.Context, client *smtp.Client, c Config, to, code, purpose string) error {
	if err := client.Auth(smtp.PlainAuth("", c.Username, c.Password, c.Host)); err != nil {
		return deliveryError("服务认证", err)
	}
	if err := client.Mail(c.From); err != nil {
		return deliveryError("发件人", err)
	}
	if err := client.Rcpt(to); err != nil {
		return deliveryError("收件人", err)
	}
	w, err := client.Data()
	if err != nil {
		return deliveryError("DATA提交", err)
	}
	subject, body := renderMessage(ctx, code, purpose)
	_, err = fmt.Fprintf(w, "From: %s\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n", c.From, to, mime.BEncoding.Encode("UTF-8", subject))
	if err != nil {
		return deliveryError("正文写入", err)
	}
	encodedBody := quotedprintable.NewWriter(w)
	_, err = fmt.Fprint(encodedBody, body, "\r\n")
	if err != nil {
		return deliveryError("正文写入", err)
	}
	if err = encodedBody.Close(); err != nil {
		return deliveryError("正文写入", err)
	}
	if err = w.Close(); err != nil {
		return deliveryError("正文提交", err)
	}
	// 正文提交后的 250 响应已确认提供方受理，QUIT 断连不得撤销已受理邮件的验证码。
	_ = client.Quit()
	return nil
}

func renderMessage(ctx context.Context, code, purpose string) (subject, body string) {
	if i18n.IsEnglish(ctx) {
		if purpose == PurposePasswordReset {
			return "Blade password reset code", fmt.Sprintf("Your password reset code is %s. It expires in 5 minutes. Do not share this code. If you did not request a password reset, ignore this email.", code)
		}
		return "Blade verification code", fmt.Sprintf("Your verification code is %s. It expires in 5 minutes. Do not share this code.", code)
	}
	if purpose == PurposePasswordReset {
		return "Blade 密码重置验证码", fmt.Sprintf("您正在重置登录密码。验证码为 %s，5 分钟内有效。请勿向他人透露。如非本人操作，请忽略此邮件。", code)
	}
	return "Blade 验证码", fmt.Sprintf("您的验证码为 %s，5分钟内有效。请勿向他人透露。", code)
}

type smtpDeliveryError struct {
	message string
	cause   error
}

func (e *smtpDeliveryError) Error() string { return e.message }

func (e *smtpDeliveryError) Unwrap() error { return e.cause }

func deliveryError(stage string, err error) error {
	message := fmt.Sprintf("邮件%s失败", stage)
	var smtpError *textproto.Error
	if errors.As(err, &smtpError) {
		message = fmt.Sprintf("邮件%s失败（SMTP %d）", stage, smtpError.Code)
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		message = fmt.Sprintf("邮件%s超时", stage)
	}
	return &smtpDeliveryError{message: message, cause: err}
}
