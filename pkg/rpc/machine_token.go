// Package rpc 获取并缓存出站机器访问令牌。
package rpc

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/jwt"
	"golang.org/x/sync/singleflight"
)

type machineTokenKey struct {
	audience string
	scope    string
	tenant   string
}

type cachedMachineToken struct {
	value   string
	refresh time.Time
}

type machineTokenError struct {
	reason     string
	httpStatus int
}

// Error 返回适合写入诊断日志的固定失败类别。
func (e *machineTokenError) Error() string { return e.reason }

type machineTokenSource struct {
	client   *http.Client
	validate *jwt.MachineValidator
	endpoint string
	clientID string
	secret   string
	mu       sync.Mutex
	cache    map[machineTokenKey]cachedMachineToken
	inFlight singleflight.Group
}

func (s *machineTokenSource) token(ctx context.Context, key machineTokenKey) (string, error) {
	if cached := s.cached(key); cached != "" {
		return cached, nil
	}
	result := s.inFlight.DoChan(key.audience+" "+key.scope+" "+key.tenant, func() (any, error) {
		if cached := s.cached(key); cached != "" {
			return cached, nil
		}
		fetch, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return s.fetch(fetch, key)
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

func (s *machineTokenSource) cached(key machineTokenKey) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.cache[key]
	if time.Now().Before(v.refresh) {
		return v.value
	}
	return ""
}

func (s *machineTokenSource) fetch(ctx context.Context, key machineTokenKey) (string, error) {
	form := url.Values{
		"grant_type": {"client_credentials"},
		"audience":   {key.audience},
		"scope":      {strings.Join([]string{jwt.RPCMachineScope, key.scope, key.tenant}, " ")},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", &machineTokenError{reason: "token_request_invalid"}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(url.QueryEscape(s.clientID), url.QueryEscape(s.secret))
	resp, err := s.client.Do(req)
	if err != nil {
		return "", &machineTokenError{reason: machineTokenTransportReason(err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", &machineTokenError{reason: "token_endpoint_status", httpStatus: resp.StatusCode}
	}
	var result struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&result) != nil || !strings.EqualFold(result.TokenType, "Bearer") {
		return "", &machineTokenError{reason: "token_response_invalid", httpStatus: resp.StatusCode}
	}
	claims, err := s.validate.Validate(ctx, result.AccessToken, key.audience)
	if err != nil {
		reason := "token_validation"
		switch {
		case errors.Is(err, jwt.ErrMachineJWKSUnavailable):
			reason = "token_jwks_unavailable"
		case errors.Is(err, jwt.ErrMachineTokenNotActive):
			reason = "token_not_active"
		case errors.Is(err, jwt.ErrTokenExpired):
			reason = "token_expired"
		}
		return "", &machineTokenError{reason: reason, httpStatus: resp.StatusCode}
	}
	if claims.ClientID != s.clientID || !hasScopes(claims, key.scope, key.tenant) {
		return "", &machineTokenError{reason: "token_grants_mismatch", httpStatus: resp.StatusCode}
	}
	now := time.Now()
	remaining := claims.ExpiresAt.Sub(now)
	if remaining <= 0 {
		return "", &machineTokenError{reason: "token_expired", httpStatus: resp.StatusCode}
	}
	refresh := claims.ExpiresAt.Add(-min(5*time.Second, remaining/10))
	s.mu.Lock()
	for k, item := range s.cache {
		if !now.Before(item.refresh) {
			delete(s.cache, k)
		}
	}
	if len(s.cache) < 4096 {
		s.cache[key] = cachedMachineToken{value: result.AccessToken, refresh: refresh}
	}
	s.mu.Unlock()
	return result.AccessToken, nil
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
