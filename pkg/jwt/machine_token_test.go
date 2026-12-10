// Package jwt 验证公共 MachineTokenSource 的缓存、Singleflight 并发归并、临期刷新与错误分类。
package jwt

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gojwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type testJWKSServer struct {
	t        *testing.T
	key      *rsa.PrivateKey
	server   *httptest.Server
	requests atomic.Int32
	clientID string
	secret   string
	ttl      time.Duration
}

func newTestJWKSServer(t *testing.T, clientID, secret string, ttl time.Duration) *testJWKSServer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	s := &testJWKSServer{t: t, key: key, clientID: clientID, secret: secret, ttl: ttl}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/jwks.json":
			_ = json.NewEncoder(w).Encode(JSONWebKeySet{
				Keys: []JSONWebKey{{
					Kid: "k1",
					Kty: "RSA",
					Use: "sig",
					Alg: "RS256",
					N:   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
					E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
				}},
			})
		case "/oauth2/token":
			s.requests.Add(1)
			id, sec, ok := r.BasicAuth()
			if !ok || id != s.clientID || sec != s.secret || r.ParseForm() != nil || r.Form.Get("grant_type") != "client_credentials" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			now := time.Now()
			tok := s.sign(id, r.Form.Get("audience"), strings.Fields(r.Form.Get("scope")), now.Add(-time.Second), now.Add(s.ttl))
			_ = json.NewEncoder(w).Encode(map[string]string{
				"access_token": tok,
				"token_type":   "Bearer",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *testJWKSServer) sign(clientID, audience string, scopes []string, issuedAt, expiresAt time.Time) string {
	s.t.Helper()
	token := gojwt.NewWithClaims(gojwt.SigningMethodRS256, MachineClaims{
		ClientID: clientID,
		Scopes:   scopes,
		RegisteredClaims: gojwt.RegisteredClaims{
			Issuer:    s.server.URL + "/",
			Subject:   clientID,
			Audience:  gojwt.ClaimStrings{audience},
			IssuedAt:  gojwt.NewNumericDate(issuedAt),
			ExpiresAt: gojwt.NewNumericDate(expiresAt),
		},
	})
	token.Header["kid"] = "k1"
	raw, err := token.SignedString(s.key)
	require.NoError(s.t, err)
	return raw
}

// TestMachineTokenSource_CacheSingleflightAndRefresh 验证缓存命中、Singleflight 并发归并与临期自动续期。
func TestMachineTokenSource_CacheSingleflightAndRefresh(t *testing.T) {
	srv := newTestJWKSServer(t, "blade-rpc-gateway", "super-secret-value", time.Minute)
	var customClientUsed atomic.Bool
	baseTransport := srv.server.Client().Transport
	customClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			customClientUsed.Store(true)
			return baseTransport.RoundTrip(r)
		}),
	}

	source, err := NewMachineTokenSource(MachineTokenSourceConfig{
		TokenEndpoint: srv.server.URL + "/oauth2/token",
		Issuer:        srv.server.URL + "/",
		ClientID:      "blade-rpc-gateway",
		ClientSecret:  "super-secret-value",
	}, WithMachineHTTPClient(customClient))
	require.NoError(t, err)
	require.Equal(t, "blade-rpc-gateway", source.ClientID())

	req := MachineTokenRequest{
		Audience: "external-api",
		Scopes:   []string{RPCMachineScope, "api.read", "tenant:000000"},
	}

	// 并发 24 个请求应通过 Singleflight 归并为 1 次上游令牌申请
	var wg sync.WaitGroup
	tokens := make([]string, 24)
	for i := range 24 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tok, tokErr := source.Token(t.Context(), req)
			require.NoError(t, tokErr)
			tokens[idx] = tok
		}(i)
	}
	wg.Wait()
	require.True(t, customClientUsed.Load())
	require.EqualValues(t, 1, srv.requests.Load())
	for _, tok := range tokens {
		require.Equal(t, tokens[0], tok)
	}

	// Scope 顺序不同但集合一致时应命中同一缓存条目
	reordered := MachineTokenRequest{
		Audience: "external-api",
		Scopes:   []string{"tenant:000000", RPCMachineScope, "api.read", "api.read"},
	}
	tok2, err := source.Token(t.Context(), reordered)
	require.NoError(t, err)
	require.Equal(t, tokens[0], tok2)
	require.EqualValues(t, 1, srv.requests.Load())

	// 不同 Audience 触发独立申请
	_, err = source.Token(t.Context(), MachineTokenRequest{
		Audience: "service-system",
		Scopes:   []string{RPCMachineScope, "blade.rpc.system.identity"},
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, srv.requests.Load())

	// 推进时钟至临期窗口（超过 55 秒）触发提前续期
	source.now = func() time.Time { return time.Now().Add(56 * time.Second) }
	_, err = source.Token(t.Context(), req)
	require.NoError(t, err)
	require.EqualValues(t, 3, srv.requests.Load())
}

// TestMachineTokenSource_CacheCapacityLimit 验证令牌缓存条目上限保护。
func TestMachineTokenSource_CacheCapacityLimit(t *testing.T) {
	srv := newTestJWKSServer(t, "blade-rpc-ai", "cap-secret", time.Minute)
	source, err := NewMachineTokenSource(MachineTokenSourceConfig{
		TokenEndpoint: srv.server.URL + "/oauth2/token",
		Issuer:        srv.server.URL + "/",
		ClientID:      "blade-rpc-ai",
		ClientSecret:  "cap-secret",
	}, WithMachineHTTPClient(srv.server.Client()), WithMachineTokenCacheMaxEntries(2))
	require.NoError(t, err)

	for _, aud := range []string{"aud-1", "aud-2", "aud-3"} {
		_, err := source.Token(t.Context(), MachineTokenRequest{
			Audience: aud,
			Scopes:   []string{RPCMachineScope},
		})
		require.NoError(t, err)
	}
	source.mu.Lock()
	cacheLen := len(source.cache)
	source.mu.Unlock()
	require.LessOrEqual(t, cacheLen, 2)
}

// TestMachineTokenSource_ErrorClassification 验证各类失败原因的稳定分类且不泄漏密钥。
func TestMachineTokenSource_ErrorClassification(t *testing.T) {
	srv := newTestJWKSServer(t, "blade-rpc-commerce", "secret-never-log", time.Minute)

	// 缺少必填构造参数应直接报错
	_, err := NewMachineTokenSource(MachineTokenSourceConfig{})
	require.Error(t, err)
	_, err = NewMachineTokenSource(MachineTokenSourceConfig{
		TokenEndpoint: srv.server.URL + "/oauth2/token",
		ClientID:      "id",
		ClientSecret:  "sec",
	})
	require.Error(t, err)

	cases := []struct {
		name       string
		wantReason string
		wantStatus int
		rt         func(base http.RoundTripper, r *http.Request) (*http.Response, error)
	}{
		{
			name:       "transport",
			wantReason: "token_transport",
			rt: func(_ http.RoundTripper, _ *http.Request) (*http.Response, error) {
				return nil, errors.New("secret-never-log raw error")
			},
		},
		{
			name:       "timeout",
			wantReason: "token_transport_timeout",
			rt: func(_ http.RoundTripper, _ *http.Request) (*http.Response, error) {
				return nil, context.DeadlineExceeded
			},
		},
		{
			name:       "tls-cert",
			wantReason: "token_transport_tls_certificate",
			rt: func(_ http.RoundTripper, _ *http.Request) (*http.Response, error) {
				return nil, &tls.CertificateVerificationError{Err: errors.New("x509 invalid")}
			},
		},
		{
			name:       "http-status",
			wantReason: "token_endpoint_status",
			wantStatus: http.StatusUnauthorized,
			rt: func(_ http.RoundTripper, _ *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusUnauthorized, Body: io.NopCloser(strings.NewReader("unauthorized"))}, nil
			},
		},
		{
			name:       "malformed-json",
			wantReason: "token_response_invalid",
			wantStatus: http.StatusOK,
			rt: func(_ http.RoundTripper, _ *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("not-json"))}, nil
			},
		},
		{
			name:       "jwks-unavailable",
			wantReason: "token_jwks_unavailable",
			wantStatus: http.StatusOK,
			rt: func(base http.RoundTripper, r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/.well-known/jwks.json" {
					return nil, errors.New("jwks down")
				}
				return base.RoundTrip(r)
			},
		},
		{
			name:       "grants-mismatch",
			wantReason: "token_grants_mismatch",
			wantStatus: http.StatusOK,
			rt: func(base http.RoundTripper, r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/oauth2/token" {
					tok := srv.sign("blade-rpc-commerce", "service-vpn", []string{RPCMachineScope}, time.Now().Add(-time.Second), time.Now().Add(time.Minute))
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(strings.NewReader(`{"access_token":"` + tok + `","token_type":"Bearer"}`)),
					}, nil
				}
				return base.RoundTrip(r)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{
				Timeout: 5 * time.Second,
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					return tc.rt(srv.server.Client().Transport, r)
				}),
			}
			source, err := NewMachineTokenSource(MachineTokenSourceConfig{
				TokenEndpoint: srv.server.URL + "/oauth2/token",
				Issuer:        srv.server.URL + "/",
				ClientID:      "blade-rpc-commerce",
				ClientSecret:  "secret-never-log",
			}, WithMachineHTTPClient(client))
			require.NoError(t, err)
			_, err = source.Token(t.Context(), MachineTokenRequest{
				Audience: "service-vpn",
				Scopes:   []string{RPCMachineScope, "blade.rpc.vpn.fulfillment"},
			})
			var tokenErr *MachineTokenError
			require.ErrorAs(t, err, &tokenErr)
			require.Equal(t, tc.wantReason, tokenErr.Reason)
			require.Equal(t, tc.wantStatus, tokenErr.HTTPStatus)
			require.NotContains(t, err.Error(), "secret-never-log")
		})
	}
}

func TestMachineTokenSource_CustomTimeoutAppliedToDefaultClient(t *testing.T) {
	source, err := NewMachineTokenSource(MachineTokenSourceConfig{
		TokenEndpoint: "http://127.0.0.1:4444/oauth2/token",
		Issuer:        "http://127.0.0.1:4444/",
		ClientID:      "blade-rpc-commerce",
		ClientSecret:  "secret",
	}, WithMachineTokenTimeout(15*time.Second))
	require.NoError(t, err)
	require.Equal(t, 15*time.Second, source.fetchTimeout)
	require.Equal(t, 15*time.Second, source.client.Timeout)
	tr, ok := source.client.Transport.(*http.Transport)
	require.True(t, ok)
	require.Equal(t, 64, tr.MaxIdleConnsPerHost)
	require.GreaterOrEqual(t, tr.MaxIdleConns, 128)
}
