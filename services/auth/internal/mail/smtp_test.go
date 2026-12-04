// Package mail 验证两种 TLS 连接方式、完整正文提交及安全错误反馈。
package mail

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/http/httptest"
	"net/mail"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/i18n"
	"github.com/stretchr/testify/require"
)

func smtpFixture(t *testing.T, implicitTLS bool, outcome string) (net.Conn, *tls.Config, <-chan error) {
	t.Helper()
	certificateServer := httptest.NewTLSServer(nil)
	certificate := certificateServer.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(certificateServer.Certificate())
	certificateServer.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	completed := make(chan error, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			completed <- err
			return
		}
		defer connection.Close()
		_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
		completed <- runSMTPFixture(connection, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}, implicitTLS, outcome)
	}()
	connection, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	return connection, &tls.Config{ServerName: "example.com", RootCAs: roots, MinVersion: tls.VersionTLS12}, completed
}

func runSMTPFixture(connection net.Conn, config *tls.Config, implicitTLS bool, outcome string) error {
	secured := implicitTLS
	if implicitTLS {
		secure := tls.Server(connection, config)
		if err := secure.Handshake(); err != nil {
			return err
		}
		connection = secure
	}
	wire := textproto.NewConn(connection)
	if err := wire.PrintfLine("220 local SMTP"); err != nil {
		return err
	}
	for {
		line, err := wire.ReadLine()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		command := strings.SplitN(line, " ", 2)[0]
		response := "250 OK"
		switch command {
		case "EHLO":
			if !secured {
				if err := wire.PrintfLine("250-STARTTLS"); err != nil {
					return err
				}
			}
			response = "250 AUTH PLAIN"
		case "STARTTLS":
			if err := wire.PrintfLine("220 Ready for TLS"); err != nil {
				return err
			}
			secure := tls.Server(connection, config)
			if err := secure.Handshake(); err != nil {
				return err
			}
			connection, secured = secure, true
			wire = textproto.NewConn(connection)
			continue
		case "AUTH":
			if !secured {
				return errors.New("authentication attempted before TLS")
			}
			response = "235 Authenticated"
		case "RCPT":
			if outcome == "recipient-rejected" {
				response = "550 private-recipient@example.test rejected"
			}
		case "DATA":
			if outcome == "data-delayed" {
				time.Sleep(200 * time.Millisecond)
			}
			if err := wire.PrintfLine("354 End data with dot"); err != nil {
				return err
			}
			body, err := wire.ReadDotBytes()
			if err != nil {
				return err
			}
			if err := verifySMTPMessage(body, outcome); err != nil {
				return err
			}
			if outcome == "data-rejected" {
				response = "554 private-provider-response rejected"
			}
		case "QUIT":
			if outcome == "quit-disconnected" {
				return nil
			}
			return wire.PrintfLine("221 Bye")
		}
		if err := wire.PrintfLine("%s", response); err != nil {
			return err
		}
	}
}

func verifySMTPMessage(raw []byte, outcome string) error {
	msg, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	subject, err := new(mime.WordDecoder).DecodeHeader(msg.Header.Get("Subject"))
	if err != nil {
		return err
	}
	if msg.Header.Get("Content-Transfer-Encoding") != "quoted-printable" {
		return errors.New("missing quoted-printable encoding")
	}
	body, err := io.ReadAll(quotedprintable.NewReader(msg.Body))
	if err != nil {
		return err
	}
	wantSubject := "Blade 验证码"
	wantBody := "您的验证码为 123456，5分钟内有效。请勿向他人透露。"
	switch outcome {
	case "password-reset":
		wantSubject = "Blade 密码重置验证码"
		wantBody = "您正在重置登录密码。验证码为 123456，5 分钟内有效。请勿向他人透露。如非本人操作，请忽略此邮件。"
	case "verification-english":
		wantSubject = "Blade verification code"
		wantBody = "Your verification code is 123456. It expires in 5 minutes. Do not share this code."
	case "password-reset-english":
		wantSubject = "Blade password reset code"
		wantBody = "Your password reset code is 123456. It expires in 5 minutes. Do not share this code. If you did not request a password reset, ignore this email."
	}
	if subject != wantSubject || strings.TrimSpace(string(body)) != wantBody {
		return fmt.Errorf("unexpected subject or body for %s: %q, %q", outcome, subject, body)
	}
	return nil
}

// TestSMTPMessageTLSAndAcceptance 验证 STARTTLS、隐式 TLS、正文拒绝和受理后退出断连。
func TestSMTPMessageTLSAndAcceptance(t *testing.T) {
	for _, test := range []struct {
		port    int
		outcome string
		error   string
	}{
		{587, "accepted", ""},
		{2587, "accepted", ""},
		{465, "accepted", ""},
		{2465, "accepted", ""},
		{2465, "password-reset", ""},
		{465, "verification-english", ""},
		{587, "password-reset-english", ""},
		{2465, "recipient-rejected", "收件人失败（SMTP 550）"},
		{2465, "data-rejected", "正文提交失败（SMTP 554）"},
		{2465, "quit-disconnected", ""},
	} {
		t.Run(fmt.Sprintf("%d/%s", test.port, test.outcome), func(t *testing.T) {
			connection, tlsConfig, completed := smtpFixture(t, test.port == 465 || test.port == 2465, test.outcome)
			client, err := newSMTPClient(t.Context(), connection, test.port, tlsConfig)
			require.NoError(t, err)
			purpose := PurposeVerification
			if strings.HasPrefix(test.outcome, "password-reset") {
				purpose = PurposePasswordReset
			}
			ctx := t.Context()
			if strings.HasSuffix(test.outcome, "-english") {
				ctx = i18n.WithLocale(ctx, i18n.LocaleEN)
			}
			err = sendSMTPMessage(ctx, client, Config{Host: "example.com", Username: "synthetic-user", Password: "synthetic-secret", From: "auth@example.test"}, "private-recipient@example.test", "123456", purpose)
			if test.error == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, test.error)
				require.NotContains(t, err.Error(), "private-")
			}
			_ = client.Close()
			require.NoError(t, <-completed)
		})
	}
}

// TestSMTPDataGetsFreshDeadline 验证 DATA 等待不会沿用连接建立时已消耗的超时预算。
func TestSMTPDataGetsFreshDeadline(t *testing.T) {
	connection, tlsConfig, completed := smtpFixture(t, true, "data-delayed")
	client, err := newSMTPClient(t.Context(), connection, 465, tlsConfig)
	require.NoError(t, err)
	// 模拟 TLS、认证和信封阶段已经消耗绝大部分连接级预算。
	require.NoError(t, connection.SetDeadline(time.Now().Add(100*time.Millisecond)))
	err = sendSMTPMessage(t.Context(), client, Config{Host: "example.com", Username: "synthetic-user", Password: "synthetic-secret", From: "auth@example.test"}, "private-recipient@example.test", "123456", PurposeVerification)
	_ = client.Close()
	<-completed
	require.NoError(t, err)
}

// TestSMTPTimeoutConnBoundsIO 验证无响应读写仍会超时，并遵守更短的投递总期限。
func TestSMTPTimeoutConnBoundsIO(t *testing.T) {
	for _, operation := range []string{"read", "write"} {
		for _, contextLimited := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/context-limited=%t", operation, contextLimited), func(t *testing.T) {
				connection, peer := net.Pipe()
				defer connection.Close()
				defer peer.Close()
				ctx := t.Context()
				timeout := 20 * time.Millisecond
				if contextLimited {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, timeout)
					defer cancel()
					timeout = time.Second
				}
				bounded := &smtpTimeoutConn{Conn: connection, ctx: ctx, timeout: timeout}
				started := time.Now()
				var err error
				if operation == "read" {
					_, err = bounded.Read(make([]byte, 1))
				} else {
					_, err = bounded.Write([]byte("x"))
				}
				var networkError net.Error
				require.ErrorAs(t, err, &networkError)
				require.True(t, networkError.Timeout())
				if contextLimited {
					require.Less(t, time.Since(started), 500*time.Millisecond)
					<-ctx.Done()
					require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
				}
			})
		}
	}
}

// TestSMTPImplicitTLSRejectsUntrustedCertificate 验证隐式 TLS 保持证书验证。
func TestSMTPImplicitTLSRejectsUntrustedCertificate(t *testing.T) {
	connection, config, completed := smtpFixture(t, true, "accepted")
	config.RootCAs = x509.NewCertPool()
	_, err := newSMTPClient(t.Context(), connection, 2465, config)
	require.ErrorContains(t, err, "TLS连接失败")
	_ = connection.Close()
	require.Error(t, <-completed)
}
