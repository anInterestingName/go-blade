// Package jwt 验证机器访问令牌的时钟偏差容忍与严格过期校验。
package jwt

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	gojwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

func signMachineJWTWithTimestamps(s *testJWKSServer, clientID, audience string, scopes []string, issuedAt, notBefore, expiresAt time.Time) string {
	s.t.Helper()
	token := gojwt.NewWithClaims(gojwt.SigningMethodRS256, MachineClaims{
		ClientID: clientID,
		Scopes:   scopes,
		RegisteredClaims: gojwt.RegisteredClaims{
			Issuer:    s.server.URL + "/",
			Subject:   clientID,
			Audience:  gojwt.ClaimStrings{audience},
			IssuedAt:  gojwt.NewNumericDate(issuedAt),
			NotBefore: gojwt.NewNumericDate(notBefore),
			ExpiresAt: gojwt.NewNumericDate(expiresAt),
		},
	})
	token.Header["kid"] = "k1"
	raw, err := token.SignedString(s.key)
	require.NoError(s.t, err)
	return raw
}

func TestMachineValidatorClockSkew(t *testing.T) {
	const (
		clientID = "blade-rpc-gateway"
		secret   = "clock-skew-test-secret"
		audience = "service-system"
	)
	scopes := []string{RPCMachineScope, "blade.rpc.system.access", RPCTenantScope("000000")}
	srv := newTestJWKSServer(t, clientID, secret, 5*time.Minute)

	newValidator := func() *MachineValidator {
		return NewMachineValidator(srv.server.URL+"/.well-known/jwks.json", srv.server.URL+"/", srv.server.Client())
	}

	t.Run("small_future_skew_allowed", func(t *testing.T) {
		now := time.Now()
		raw := signMachineJWTWithTimestamps(
			srv,
			clientID,
			audience,
			scopes,
			now.Add(2*time.Second),
			now.Add(2*time.Second),
			now.Add(5*time.Minute),
		)

		validator := newValidator()
		claims, err := validator.Validate(t.Context(), raw, audience)
		require.NoError(t, err)
		require.Equal(t, clientID, claims.ClientID)

		baseTransport := srv.server.Client().Transport
		client := &http.Client{
			Timeout: 5 * time.Second,
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/oauth2/token" {
					payload, marshalErr := json.Marshal(map[string]string{
						"access_token": raw,
						"token_type":   "Bearer",
					})
					require.NoError(t, marshalErr)
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(strings.NewReader(string(payload))),
					}, nil
				}
				return baseTransport.RoundTrip(r)
			}),
		}

		source, err := NewMachineTokenSource(
			MachineTokenSourceConfig{
				TokenEndpoint: srv.server.URL + "/oauth2/token",
				Issuer:        srv.server.URL + "/",
				ClientID:      clientID,
				ClientSecret:  secret,
			},
			WithMachineHTTPClient(client),
			WithMachineValidator(validator),
		)
		require.NoError(t, err)

		got, err := source.Token(t.Context(), MachineTokenRequest{Audience: audience, Scopes: scopes})
		require.NoError(t, err)
		require.Equal(t, raw, got)
	})

	t.Run("large_future_iat_rejected", func(t *testing.T) {
		now := time.Now()
		raw := signMachineJWTWithTimestamps(
			srv,
			clientID,
			audience,
			scopes,
			now.Add(10*time.Second),
			now.Add(-time.Second),
			now.Add(5*time.Minute),
		)

		validator := newValidator()
		_, err := validator.Validate(t.Context(), raw, audience)
		require.ErrorIs(t, err, ErrMachineTokenNotActive)

		baseTransport := srv.server.Client().Transport
		client := &http.Client{
			Timeout: 5 * time.Second,
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/oauth2/token" {
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(strings.NewReader(`{"access_token":"` + raw + `","token_type":"Bearer"}`)),
					}, nil
				}
				return baseTransport.RoundTrip(r)
			}),
		}

		source, err := NewMachineTokenSource(
			MachineTokenSourceConfig{
				TokenEndpoint: srv.server.URL + "/oauth2/token",
				Issuer:        srv.server.URL + "/",
				ClientID:      clientID,
				ClientSecret:  secret,
			},
			WithMachineHTTPClient(client),
			WithMachineValidator(validator),
		)
		require.NoError(t, err)

		_, err = source.Token(t.Context(), MachineTokenRequest{Audience: audience, Scopes: scopes})
		var tokenErr *MachineTokenError
		require.ErrorAs(t, err, &tokenErr)
		require.Equal(t, "token_not_active", tokenErr.Reason)
	})

	t.Run("large_future_nbf_rejected", func(t *testing.T) {
		now := time.Now()
		raw := signMachineJWTWithTimestamps(
			srv,
			clientID,
			audience,
			scopes,
			now.Add(-time.Second),
			now.Add(10*time.Second),
			now.Add(5*time.Minute),
		)

		validator := newValidator()
		_, err := validator.Validate(t.Context(), raw, audience)
		require.ErrorIs(t, err, ErrMachineTokenNotActive)
	})

	t.Run("strict_expiration_within_leeway_rejected", func(t *testing.T) {
		now := time.Now()
		raw := signMachineJWTWithTimestamps(
			srv,
			clientID,
			audience,
			scopes,
			now.Add(-time.Minute),
			now.Add(-time.Minute),
			now.Add(-time.Second),
		)

		validator := newValidator()
		_, err := validator.Validate(t.Context(), raw, audience)
		require.ErrorIs(t, err, ErrTokenExpired)
	})
}
