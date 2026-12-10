package mail

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/http"
	"net/http/httptest"
	netmail "net/mail"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

func TestPresetsAndMaskEmail(t *testing.T) {
	presets := Presets()
	require.Len(t, presets, 7)

	// 验证深拷贝不会污染内置表。
	presets[0].Host = "tampered.example.com"
	p, ok := LookupPreset("resend")
	require.True(t, ok)
	require.Equal(t, "smtp.resend.com", p.Host)
	require.Equal(t, 587, p.Port)
	require.Equal(t, SecuritySTARTTLS, p.SecurityMode)

	pAPI, ok := LookupPreset("resend_api")
	require.True(t, ok)
	require.Equal(t, ProviderResendAPI, pAPI.Provider)
	require.Equal(t, DefaultResendOrigin, pAPI.Host)
	require.Equal(t, 443, pAPI.Port)
	require.Equal(t, SecurityHTTPS, pAPI.SecurityMode)

	for _, code := range []string{"resend", "resend_api", "qq_exmail", "aliyun_dm", "netease_qiye", "aws_ses", "custom"} {
		_, found := LookupPreset(code)
		require.True(t, found, "missing preset %s", code)
	}

	require.Equal(t, "a***e@example.com", MaskEmail("alice@example.com"))
	require.Equal(t, "a***@example.com", MaskEmail("a@example.com"))
	require.Equal(t, "a***b@example.com", MaskEmail("ab@example.com"))
	require.Equal(t, "张***三@example.com", MaskEmail("张小三@example.com"))
	require.Equal(t, "", MaskEmail("   "))
}

func TestValidateChannelConfig_SecurityAndHeaderInjection(t *testing.T) {
	baseSMTP := ChannelConfig{
		Provider:     ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_secret_key",
		FromAddress:  "noreply@example.com",
		FromName:     "Blade Platform",
		ReplyTo:      "support@example.com",
	}
	require.NoError(t, ValidateChannelConfig(baseSMTP, true))

	// 禁止明文 SMTP。
	plainSMTP := baseSMTP
	plainSMTP.SecurityMode = "NONE"
	require.Error(t, ValidateChannelConfig(plainSMTP, true))
	plainSMTP.SecurityMode = ""
	require.Error(t, ValidateChannelConfig(plainSMTP, true))

	// 新增缺凭据或掩码占位符返回 MailCredentialRequired。
	noSecret := baseSMTP
	noSecret.Secret = ""
	var ce *xerr.CodeError
	require.True(t, errors.As(ValidateChannelConfig(noSecret, true), &ce))
	require.Equal(t, xerr.MailCredentialRequired, ce.GetCode())
	noSecret.Secret = CredentialMaskPlaceholder
	require.True(t, errors.As(ValidateChannelConfig(noSecret, true), &ce))
	require.Equal(t, xerr.MailCredentialRequired, ce.GetCode())
	require.NoError(t, ValidateChannelConfig(noSecret, false))

	// 邮件头防注入拦截 \r, \n, \x00。
	for _, mutate := range []func(*ChannelConfig){
		func(c *ChannelConfig) { c.FromName = "Blade\r\nBcc: evil@example.com" },
		func(c *ChannelConfig) { c.FromAddress = "a@example.com\n" },
		func(c *ChannelConfig) { c.ReplyTo = "r@example.com\x00" },
		func(c *ChannelConfig) { c.Host = "smtp.resend.com\r" },
	} {
		bad := baseSMTP
		mutate(&bad)
		err := ValidateChannelConfig(bad, true)
		require.True(t, errors.As(err, &ce), "expected CodeError, got %v", err)
		require.Equal(t, xerr.MailHeaderInjection, ce.GetCode())
	}

	// BuildMIME 拦截 Subject 与 To 头部注入。
	_, err := BuildMIME(baseSMTP, Message{
		To:       "user@example.com",
		Subject:  "Hello\r\nBcc: evil@example.com",
		Format:   FormatTEXT,
		TextBody: "Body",
	})
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailHeaderInjection, ce.GetCode())

	// RESEND_API 禁止 http:// 与非 443 端口（生产模式）。
	badResend := ChannelConfig{
		Provider:     ProviderResendAPI,
		Host:         "http://api.resend.com",
		Port:         443,
		SecurityMode: SecurityHTTPS,
		Secret:       "re_123",
		FromAddress:  "noreply@example.com",
	}
	require.Error(t, ValidateChannelConfig(badResend, true))

	badResendPort := ChannelConfig{
		Provider:     ProviderResendAPI,
		Host:         "https://api.resend.com:8443",
		Port:         443,
		SecurityMode: SecurityHTTPS,
		Secret:       "re_123",
		FromAddress:  "noreply@example.com",
	}
	require.Error(t, ValidateChannel(t.Context(), badResendPort, true, DialOptions{}))

	// 空主机名 Origin（如 https://:443）必须在配置校验阶段直接拒绝。
	emptyHostResend := ChannelConfig{
		Provider:     ProviderResendAPI,
		Host:         "https://:443",
		Port:         443,
		SecurityMode: SecurityHTTPS,
		Secret:       "re_123",
		FromAddress:  "noreply@example.com",
	}
	require.Error(t, ValidateChannelConfig(emptyHostResend, true))

	// 带方括号 IPv6 字面量规范化，防止 JoinHostPort 产出 [[::1]]:587。
	require.Equal(t, "::1", normalizeSMTPHost("[::1]"))
	require.Equal(t, "smtp.example.com", normalizeSMTPHost(" smtp.example.com "))
}

func TestBuildMIME_MultipartAlternativeAndPlainText(t *testing.T) {
	cfg := ChannelConfig{
		FromAddress: "noreply@example.com",
		FromName:    "Blade 邮件中心",
		ReplyTo:     "help@example.com",
	}

	// 1. HTML -> multipart/alternative (text/plain + text/html)
	rawHTML, err := BuildMIME(cfg, Message{
		To:       "alice@example.com",
		Subject:  "【Blade】登录验证码",
		Format:   FormatHTML,
		HTMLBody: "<p>验证码：<strong>482916</strong></p>",
		TextBody: "验证码：482916",
	})
	require.NoError(t, err)

	parsed, err := netmail.ReadMessage(bytes.NewReader(rawHTML))
	require.NoError(t, err)
	require.Equal(t, "alice@example.com", parsed.Header.Get("To"))
	require.Equal(t, "help@example.com", parsed.Header.Get("Reply-To"))
	require.Equal(t, "1.0", parsed.Header.Get("MIME-Version"))
	require.NotEmpty(t, parsed.Header.Get("Message-ID"))

	mediaType, params, err := mime.ParseMediaType(parsed.Header.Get("Content-Type"))
	require.NoError(t, err)
	require.Equal(t, "multipart/alternative", mediaType)
	require.NotEmpty(t, params["boundary"])

	mr := multipart.NewReader(parsed.Body, params["boundary"])
	part1, err := mr.NextPart()
	require.NoError(t, err)
	mt1, _, _ := mime.ParseMediaType(part1.Header.Get("Content-Type"))
	require.Equal(t, "text/plain", mt1)
	b1, err := io.ReadAll(quotedprintable.NewReader(part1))
	require.NoError(t, err)
	require.Contains(t, string(b1), "验证码：482916")

	part2, err := mr.NextPart()
	require.NoError(t, err)
	mt2, _, _ := mime.ParseMediaType(part2.Header.Get("Content-Type"))
	require.Equal(t, "text/html", mt2)
	b2, err := io.ReadAll(quotedprintable.NewReader(part2))
	require.NoError(t, err)
	require.Contains(t, string(b2), "<strong>482916</strong>")

	_, err = mr.NextPart()
	require.ErrorIs(t, err, io.EOF)

	// 2. TEXT -> text/plain only
	rawText, err := BuildMIME(cfg, Message{
		To:       "alice@example.com",
		Subject:  "Plain text notice",
		Format:   FormatTEXT,
		TextBody: "Hello plain world",
	})
	require.NoError(t, err)
	parsedText, err := netmail.ReadMessage(bytes.NewReader(rawText))
	require.NoError(t, err)
	mtText, _, err := mime.ParseMediaType(parsedText.Header.Get("Content-Type"))
	require.NoError(t, err)
	require.Equal(t, "text/plain", mtText)
	decodedText, err := io.ReadAll(quotedprintable.NewReader(parsedText.Body))
	require.NoError(t, err)
	require.Equal(t, "Hello plain world", strings.TrimSpace(string(decodedText)))
}

type mockSMTPConfig struct {
	implicitTLS      bool
	disableSTARTTLS  bool
	authMechanism    string // "PLAIN" or "LOGIN"
	expectedUser     string
	expectedPassword string
	stallAfterGreet  time.Duration
}

type mockSMTPServer struct {
	addr     string
	port     int
	tlsPool  *x509.CertPool
	stopCh   chan struct{}
	closeFn  func()
	mu       sync.Mutex
	received []string
}

func startMockSMTPServer(t *testing.T, cfg mockSMTPConfig) *mockSMTPServer {
	t.Helper()
	cert, pool := generateLoopbackTLSCert(t)
	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	var ln net.Listener
	var err error
	if cfg.implicitTLS {
		ln, err = tls.Listen("tcp", "127.0.0.1:0", serverTLS)
	} else {
		ln, err = net.Listen("tcp", "127.0.0.1:0")
	}
	require.NoError(t, err)

	srv := &mockSMTPServer{
		addr:    ln.Addr().String(),
		port:    ln.Addr().(*net.TCPAddr).Port,
		tlsPool: pool,
		stopCh:  make(chan struct{}),
	}
	if cfg.authMechanism == "" {
		cfg.authMechanism = "PLAIN"
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer c.Close()
				srv.handleConn(c, cfg, serverTLS)
			}(conn)
		}
	}()

	srv.closeFn = func() {
		close(srv.stopCh)
		_ = ln.Close()
		wg.Wait()
	}
	t.Cleanup(srv.closeFn)
	return srv
}

func (s *mockSMTPServer) handleConn(conn net.Conn, cfg mockSMTPConfig, serverTLS *tls.Config) {
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	writeLine := func(line string) bool {
		if _, err := rw.WriteString(line + "\r\n"); err != nil {
			return false
		}
		return rw.Flush() == nil
	}
	if !writeLine("220 mock.smtp.local ESMTP ready") {
		return
	}
	if cfg.stallAfterGreet > 0 {
		select {
		case <-time.After(cfg.stallAfterGreet):
		case <-s.stopCh:
		}
		return
	}

	tlsActive := cfg.implicitTLS
	authed := false
	for {
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		upper := strings.ToUpper(line)

		switch {
		case strings.HasPrefix(upper, "EHLO "):
			writeLine("250-mock.smtp.local")
			if !tlsActive && !cfg.disableSTARTTLS {
				writeLine("250-STARTTLS")
			}
			writeLine("250 AUTH " + cfg.authMechanism)
		case upper == "STARTTLS":
			if cfg.disableSTARTTLS {
				writeLine("502 Command not implemented")
				continue
			}
			writeLine("220 Ready to start TLS")
			tlsConn := tls.Server(conn, serverTLS)
			if err := tlsConn.Handshake(); err != nil {
				return
			}
			conn = tlsConn
			rw = bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
			tlsActive = true
		case strings.HasPrefix(upper, "AUTH PLAIN "):
			raw, decErr := base64.StdEncoding.DecodeString(strings.TrimSpace(line[len("AUTH PLAIN "):]))
			if decErr != nil {
				writeLine("535 5.7.8 Invalid auth encoding")
				continue
			}
			parts := bytes.Split(raw, []byte{0})
			if len(parts) == 3 && string(parts[1]) == cfg.expectedUser && string(parts[2]) == cfg.expectedPassword {
				authed = true
				writeLine("235 2.7.0 Authentication succeeded")
			} else {
				writeLine("535 5.7.8 Authentication credentials invalid")
			}
		case upper == "AUTH LOGIN":
			writeLine("334 " + base64.StdEncoding.EncodeToString([]byte("Username:")))
			uLine, err := rw.ReadString('\n')
			if err != nil {
				return
			}
			uBytes, _ := base64.StdEncoding.DecodeString(strings.TrimSpace(uLine))
			writeLine("334 " + base64.StdEncoding.EncodeToString([]byte("Password:")))
			pLine, err := rw.ReadString('\n')
			if err != nil {
				return
			}
			pBytes, _ := base64.StdEncoding.DecodeString(strings.TrimSpace(pLine))
			if string(uBytes) == cfg.expectedUser && string(pBytes) == cfg.expectedPassword {
				authed = true
				writeLine("235 2.7.0 Authentication succeeded")
			} else {
				writeLine("535 5.7.8 Authentication credentials invalid")
			}
		case strings.HasPrefix(upper, "MAIL FROM:"):
			if !authed {
				writeLine("530 Authentication required")
				continue
			}
			writeLine("250 OK")
		case strings.HasPrefix(upper, "RCPT TO:"):
			writeLine("250 OK")
		case upper == "DATA":
			writeLine("354 End data with <CR><LF>.<CR><LF>")
			var body strings.Builder
			for {
				dl, err := rw.ReadString('\n')
				if err != nil {
					return
				}
				if strings.TrimRight(dl, "\r\n") == "." {
					break
				}
				body.WriteString(dl)
			}
			s.mu.Lock()
			s.received = append(s.received, body.String())
			s.mu.Unlock()
			writeLine("250 2.0.0 Queued")
		case upper == "QUIT":
			writeLine("221 Bye")
			return
		default:
			writeLine("250 OK")
		}
	}
}

func generateLoopbackTLSCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
		Leaf:        cert,
	}, pool
}

func TestSMTPProvider_STARTTLS_ImplicitTLS_And_Diagnose(t *testing.T) {
	provider, err := NewProvider(ProviderSMTP)
	require.NoError(t, err)

	t.Run("STARTTLS + AUTH PLAIN send and diagnose", func(t *testing.T) {
		srv := startMockSMTPServer(t, mockSMTPConfig{
			implicitTLS:      false,
			authMechanism:    "PLAIN",
			expectedUser:     "mailer",
			expectedPassword: "super-secret-password",
		})
		cfg := ChannelConfig{
			Provider:     ProviderSMTP,
			Host:         "127.0.0.1",
			Port:         srv.port,
			SecurityMode: SecuritySTARTTLS,
			Username:     "mailer",
			Secret:       "super-secret-password",
			FromAddress:  "noreply@example.com",
			FromName:     "Blade",
		}
		opts := DialOptions{
			AllowLocalDebugHost: true,
			TLSConfig:           &tls.Config{RootCAs: srv.tlsPool},
		}
		msg := Message{
			To:       "alice@example.com",
			Subject:  "Verify",
			Format:   FormatHTML,
			HTMLBody: "<p>Hello <b>482916</b></p>",
			TextBody: "Hello 482916",
		}

		res, sendErr := provider.Send(t.Context(), cfg, msg, opts)
		require.NoError(t, sendErr)
		require.Equal(t, ProviderSMTP, res.Provider)

		// 仅连接诊断（不发信）
		_, stepsConnOnly, diagErr := provider.Diagnose(t.Context(), cfg, nil, opts)
		require.NoError(t, diagErr)
		require.Len(t, stepsConnOnly, 3)
		require.Equal(t, StepPassed, stepsConnOnly[0].Status)
		require.Equal(t, StepPassed, stepsConnOnly[1].Status)
		require.Equal(t, StepSkipped, stepsConnOnly[2].Status)

		// 四段诊断含发信
		_, stepsFull, diagErr := provider.Diagnose(t.Context(), cfg, &msg, opts)
		require.NoError(t, diagErr)
		require.Equal(t, StepPassed, stepsFull[0].Status)
		require.Equal(t, StepPassed, stepsFull[1].Status)
		require.Equal(t, StepPassed, stepsFull[2].Status)
		require.Contains(t, stepsFull[2].Message, "a***e@example.com")

		// 未开启 AllowLocalDebugHost 时必须被 SSRF 拦截且不发起连接。
		_, ssrfErr := provider.Send(t.Context(), cfg, msg, DialOptions{TLSConfig: &tls.Config{RootCAs: srv.tlsPool}})
		assertSSRFBlocked(t, ssrfErr)
	})

	t.Run("IMPLICIT_TLS + AUTH LOGIN fallback", func(t *testing.T) {
		srv := startMockSMTPServer(t, mockSMTPConfig{
			implicitTLS:      true,
			authMechanism:    "LOGIN",
			expectedUser:     "exmail@example.com",
			expectedPassword: "login-secret-pw",
		})
		cfg := ChannelConfig{
			Provider:     ProviderSMTP,
			Host:         "127.0.0.1",
			Port:         srv.port,
			SecurityMode: SecurityImplicitTLS,
			Username:     "exmail@example.com",
			Secret:       "login-secret-pw",
			FromAddress:  "exmail@example.com",
		}
		opts := DialOptions{
			AllowLocalDebugHost: true,
			TLSConfig:           &tls.Config{RootCAs: srv.tlsPool},
		}
		_, sendErr := provider.Send(t.Context(), cfg, Message{
			To:       "bob@example.com",
			Subject:  "Login Auth Test",
			Format:   FormatTEXT,
			TextBody: "Body",
		}, opts)
		require.NoError(t, sendErr)
	})

	t.Run("rejects plaintext server without STARTTLS", func(t *testing.T) {
		srv := startMockSMTPServer(t, mockSMTPConfig{
			implicitTLS:     false,
			disableSTARTTLS: true,
		})
		cfg := ChannelConfig{
			Provider:     ProviderSMTP,
			Host:         "127.0.0.1",
			Port:         srv.port,
			SecurityMode: SecuritySTARTTLS,
			Username:     "u",
			Secret:       "p",
			FromAddress:  "noreply@example.com",
		}
		opts := DialOptions{
			AllowLocalDebugHost: true,
			TLSConfig:           &tls.Config{RootCAs: srv.tlsPool},
		}
		_, steps, diagErr := provider.Diagnose(t.Context(), cfg, nil, opts)
		require.Error(t, diagErr)
		require.Equal(t, StepFailed, steps[0].Status)
		require.Equal(t, "TLS_NOT_SUPPORTED", steps[0].ErrorCode)
		require.Equal(t, StepSkipped, steps[1].Status)
	})

	t.Run("AUTH 535 failure does not leak secret", func(t *testing.T) {
		srv := startMockSMTPServer(t, mockSMTPConfig{
			implicitTLS:      false,
			expectedUser:     "mailer",
			expectedPassword: "real-password",
		})
		secretAttempt := "wrong-secret-xyz-999"
		cfg := ChannelConfig{
			Provider:     ProviderSMTP,
			Host:         "127.0.0.1",
			Port:         srv.port,
			SecurityMode: SecuritySTARTTLS,
			Username:     "mailer",
			Secret:       secretAttempt,
			FromAddress:  "noreply@example.com",
		}
		opts := DialOptions{
			AllowLocalDebugHost: true,
			TLSConfig:           &tls.Config{RootCAs: srv.tlsPool},
		}
		_, steps, diagErr := provider.Diagnose(t.Context(), cfg, nil, opts)
		require.Error(t, diagErr)
		require.Equal(t, StepPassed, steps[0].Status)
		require.Equal(t, StepFailed, steps[1].Status)
		require.Equal(t, "SMTP_535", steps[1].ErrorCode)
		require.Equal(t, StepSkipped, steps[2].Status)
		require.NotContains(t, diagErr.Error(), secretAttempt)
		require.NotContains(t, steps[1].Message, secretAttempt)
	})

	t.Run("per-IO timeout aborts stalled server", func(t *testing.T) {
		srv := startMockSMTPServer(t, mockSMTPConfig{
			implicitTLS:     false,
			stallAfterGreet: 2 * time.Second,
		})
		cfg := ChannelConfig{
			Provider:     ProviderSMTP,
			Host:         "127.0.0.1",
			Port:         srv.port,
			SecurityMode: SecuritySTARTTLS,
			Username:     "u",
			Secret:       "p",
			FromAddress:  "noreply@example.com",
		}
		opts := DialOptions{
			AllowLocalDebugHost: true,
			IOTimeout:           150 * time.Millisecond,
			TLSConfig:           &tls.Config{RootCAs: srv.tlsPool},
		}
		start := time.Now()
		_, err := provider.Send(t.Context(), cfg, Message{
			To:       "bob@example.com",
			Subject:  "Timeout test",
			Format:   FormatTEXT,
			TextBody: "Body",
		}, opts)
		require.Error(t, err)
		require.Less(t, time.Since(start), 1500*time.Millisecond)
	})
}

func TestResendProvider_Send_Diagnose_And_SSRF(t *testing.T) {
	provider, err := NewProvider(ProviderResendAPI)
	require.NoError(t, err)

	var lastAuth string
	var lastPayload resendSendPayload
	mode := "ok"
	var mu sync.Mutex

	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		curMode := mode
		lastAuth = r.Header.Get("Authorization")
		mu.Unlock()

		if curMode == "redirect" {
			http.Redirect(w, r, "https://169.254.169.254/latest/meta-data", http.StatusFound)
			return
		}
		if r.URL.Path == "/domains" && r.Method == http.MethodGet {
			switch curMode {
			case "restricted_key":
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"name":"restricted_api_key","message":"This API key is restricted to only send emails"}`))
			case "bad_key":
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"name":"validation_error","message":"API key is invalid"}`))
			default:
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"data":[]}`))
			}
			return
		}
		if r.URL.Path == "/emails" && r.Method == http.MethodPost {
			var p resendSendPayload
			_ = json.NewDecoder(r.Body).Decode(&p)
			mu.Lock()
			lastPayload = p
			mu.Unlock()
			switch curMode {
			case "bad_key":
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"name":"validation_error","message":"API key is invalid"}`))
			case "validation_err":
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"name":"validation_error","message":"Domain not verified"}`))
			case "server_err":
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"name":"internal_error","message":"upstream down"}`))
			default:
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"re_msg_001"}`))
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	pool := x509.NewCertPool()
	pool.AddCert(ts.Certificate())
	opts := DialOptions{
		AllowLocalDebugHost: true,
		TLSConfig:           &tls.Config{RootCAs: pool},
	}
	cfg := ChannelConfig{
		Provider:     ProviderResendAPI,
		Host:         ts.URL,
		Port:         443,
		SecurityMode: SecurityHTTPS,
		Secret:       "re_live_secret_token",
		FromAddress:  "noreply@example.com",
		FromName:     "Blade",
		ReplyTo:      "support@example.com",
	}
	msg := Message{
		To:       "alice@example.com",
		Subject:  "Test Resend",
		Format:   FormatHTML,
		HTMLBody: "<p>Hi</p>",
		TextBody: "Hi",
	}

	// 1. 正常发送并返回 message_id
	res, sendErr := provider.Send(t.Context(), cfg, msg, opts)
	require.NoError(t, sendErr)
	require.Equal(t, ProviderResendAPI, res.Provider)
	require.Equal(t, "re_msg_001", res.ProviderMessageID)
	mu.Lock()
	require.Equal(t, "Bearer re_live_secret_token", lastAuth)
	require.Equal(t, []string{"alice@example.com"}, lastPayload.To)
	require.Equal(t, "<p>Hi</p>", lastPayload.HTML)
	require.Equal(t, "Hi", lastPayload.Text)
	mu.Unlock()

	// 2. 仅连接诊断（正常 Key + 仅发信受限 Key + 无效 Key）
	_, stepsOK, diagErr := provider.Diagnose(t.Context(), cfg, nil, opts)
	require.NoError(t, diagErr)
	require.Equal(t, StepPassed, stepsOK[0].Status)
	require.Equal(t, StepPassed, stepsOK[1].Status)
	require.Equal(t, StepSkipped, stepsOK[2].Status)

	mu.Lock()
	mode = "restricted_key"
	mu.Unlock()
	_, stepsRestricted, diagErr := provider.Diagnose(t.Context(), cfg, nil, opts)
	require.NoError(t, diagErr)
	require.Equal(t, StepPassed, stepsRestricted[1].Status)

	mu.Lock()
	mode = "bad_key"
	mu.Unlock()
	_, stepsBad, diagErr := provider.Diagnose(t.Context(), cfg, &msg, opts)
	require.Error(t, diagErr)
	require.Equal(t, StepPassed, stepsBad[0].Status)
	require.Equal(t, StepFailed, stepsBad[1].Status)
	require.Equal(t, "HTTP_401", stepsBad[1].ErrorCode)
	require.Equal(t, StepSkipped, stepsBad[2].Status)
	require.NotContains(t, diagErr.Error(), cfg.Secret)

	// 3. 422 域名未验证：AUTH 通过，TEST_DELIVERY 失败
	mu.Lock()
	mode = "validation_err"
	mu.Unlock()
	_, stepsVal, diagErr := provider.Diagnose(t.Context(), cfg, &msg, opts)
	require.Error(t, diagErr)
	require.Equal(t, StepPassed, stepsVal[1].Status)
	require.Equal(t, StepFailed, stepsVal[2].Status)
	require.Equal(t, "HTTP_422", stepsVal[2].ErrorCode)

	// 4. 上游 HTTP 500 诊断：不得伪造 AUTH PASSED，AUTH 应为 SKIPPED 且 TEST_DELIVERY FAILED
	mu.Lock()
	mode = "server_err"
	mu.Unlock()
	_, steps500, diagErr := provider.Diagnose(t.Context(), cfg, &msg, opts)
	require.Error(t, diagErr)
	require.Equal(t, StepPassed, steps500[0].Status)
	require.Equal(t, StepSkipped, steps500[1].Status)
	require.Equal(t, StepFailed, steps500[2].Status)
	require.Equal(t, "HTTP_500", steps500[2].ErrorCode)

	// 5. 禁止 HTTP 重定向（防 SSRF 及 Bearer 泄露），且 Diagnose 不得伪造 AUTH PASSED
	mu.Lock()
	mode = "redirect"
	mu.Unlock()
	_, redirErr := provider.Send(t.Context(), cfg, msg, opts)
	assertSSRFBlocked(t, redirErr)
	_, stepsRedir, redirDiagErr := provider.Diagnose(t.Context(), cfg, &msg, opts)
	assertSSRFBlocked(t, redirDiagErr)
	require.Equal(t, StepFailed, stepsRedir[0].Status)
	require.Equal(t, "HTTP_REDIRECT_BLOCKED", stepsRedir[0].ErrorCode)
	require.Equal(t, StepSkipped, stepsRedir[1].Status)
	require.Equal(t, StepSkipped, stepsRedir[2].Status)

	// 6. TLS 握手阶段卡顿受 DialTimeout 约束，不得挂起 60s
	stallLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	stallStop := make(chan struct{})
	var stallWG sync.WaitGroup
	stallWG.Add(1)
	go func() {
		defer stallWG.Done()
		c, acceptErr := stallLn.Accept()
		if acceptErr != nil {
			return
		}
		defer c.Close()
		<-stallStop
	}()
	t.Cleanup(func() {
		close(stallStop)
		_ = stallLn.Close()
		stallWG.Wait()
	})
	stallCfg := cfg
	stallCfg.Host = "https://" + stallLn.Addr().String()
	stallStart := time.Now()
	_, stallSteps, stallErr := provider.Diagnose(t.Context(), stallCfg, nil, DialOptions{
		AllowLocalDebugHost: true,
		DialTimeout:         150 * time.Millisecond,
	})
	require.Error(t, stallErr)
	require.Less(t, time.Since(stallStart), 1500*time.Millisecond)
	require.Equal(t, StepFailed, stallSteps[0].Status)
	require.Equal(t, "TLS_HANDSHAKE_FAILED", stallSteps[0].ErrorCode)
	require.Equal(t, StepSkipped, stallSteps[1].Status)

	// 7. 未开启 AllowLocalDebugHost 时拒绝本机回环地址与非 443 端口
	_, prodErr := provider.Send(t.Context(), cfg, msg, DialOptions{TLSConfig: &tls.Config{RootCAs: pool}})
	require.Error(t, prodErr)
	require.NotContains(t, fmt.Sprint(prodErr), cfg.Secret)
}

func TestResendHTTPTransport_ReuseAndIsolation(t *testing.T) {
	c1, close1 := newResendHTTPClient("api.resend.com", DialOptions{})
	defer close1()
	c2, close2 := newResendHTTPClient("api.resend.com", DialOptions{})
	defer close2()

	tr1, ok := c1.Transport.(*http.Transport)
	require.True(t, ok)
	tr2, ok := c2.Transport.(*http.Transport)
	require.True(t, ok)
	require.Same(t, tr1, tr2, "同 serverName 与 DialOptions 应复用同一 Transport")
	require.Equal(t, 64, tr1.MaxIdleConnsPerHost)
	require.False(t, tr1.DisableKeepAlives)

	// 不同 serverName / AllowLocalDebugHost / 自定义 TLSConfig / Lookup 必须严格隔离
	cDiffHost, closeDiffHost := newResendHTTPClient("eu.api.resend.com", DialOptions{})
	defer closeDiffHost()
	require.NotSame(t, tr1, cDiffHost.Transport)

	cLocal, closeLocal := newResendHTTPClient("api.resend.com", DialOptions{AllowLocalDebugHost: true})
	defer closeLocal()
	require.NotSame(t, tr1, cLocal.Transport)

	cCustomTLS, closeCustomTLS := newResendHTTPClient("api.resend.com", DialOptions{TLSConfig: &tls.Config{}})
	defer closeCustomTLS()
	require.NotSame(t, tr1, cCustomTLS.Transport)

	// 复用传输仍严格执行 SafeDialContext SSRF 防护
	_, dialErr := tr1.DialContext(t.Context(), "tcp", "127.0.0.1:443")
	assertSSRFBlocked(t, dialErr)
	_, metaErr := tr1.DialContext(t.Context(), "tcp", "169.254.169.254:443")
	assertSSRFBlocked(t, metaErr)
}
