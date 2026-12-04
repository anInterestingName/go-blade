// Package rpc 验证按逻辑服务名建立 TLS 连接和实例迁移。
package rpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
)

// TestInternalTransport 验证两个调用方共享 CA、实例更换及证书错误拒绝。
func TestInternalTransport(t *testing.T) {
	ca, cert, key := transportFixtureBytes(t, "service-system", false)
	wrongCA, _, _ := transportFixtureBytes(t, "service-system", false)
	expiredCA, expiredCert, expiredKey := transportFixtureBytes(t, "service-system", true)
	_, err := newInternalTransport("service-auth", ca, cert, key, true)
	require.Error(t, err)
	_, err = newInternalTransport("service-system", expiredCA, expiredCert, expiredKey, true)
	require.Error(t, err)
	receiver, err := newInternalTransport("service-system", ca, cert, key, true)
	require.NoError(t, err)
	first := serveRPCHealth(t, receiver.server)
	replacement := serveRPCHealth(t, receiver.server)
	for range 2 {
		peer, err := newInternalTransport("", ca, nil, nil, false)
		require.NoError(t, err)
		resolver := manual.NewBuilderWithScheme("nacos")
		resolver.InitialState(addressState(first))
		conn := dialHealthFixture(t, peer, "system", resolver)
		require.NoError(t, checkRPCHealth(t.Context(), conn))
		resolver.UpdateState(addressState(replacement))
		require.Eventually(t, func() bool { return checkRPCHealth(t.Context(), conn) == nil }, 4*time.Second, 50*time.Millisecond)
	}
	for _, tc := range []struct {
		ca            []byte
		name, address string
	}{
		{wrongCA, "system", first},
		{ca, "auth", first},
		{expiredCA, "system", serveExpiredRPCHealthBytes(t, expiredCert, expiredKey)},
	} {
		peer, err := newInternalTransport("", tc.ca, nil, nil, false)
		require.NoError(t, err)
		resolver := manual.NewBuilderWithScheme("nacos")
		resolver.InitialState(addressState(tc.address))
		require.Equal(t, codes.Unavailable, status.Code(checkRPCHealth(t.Context(), dialHealthFixture(t, peer, tc.name, resolver))))
	}
}

func transportFixtureBytes(t *testing.T, dnsName string, expired bool) (ca, cert, key []byte) {
	t.Helper()
	caFile, certFile, keyFile := transportFixture(t, dnsName, expired)
	var err error
	ca, err = os.ReadFile(caFile)
	require.NoError(t, err)
	cert, err = os.ReadFile(certFile)
	require.NoError(t, err)
	key, err = os.ReadFile(keyFile)
	require.NoError(t, err)
	return ca, cert, key
}

func serveExpiredRPCHealthBytes(t *testing.T, cert, key []byte) string {
	t.Helper()
	pair, err := tls.X509KeyPair(cert, key)
	require.NoError(t, err)
	return serveRPCHealth(t, credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{pair}}))
}

func transportFixture(t *testing.T, dnsName string, expired bool) (ca, cert, key string) {
	t.Helper()
	dir := t.TempDir()
	ca, cert, key = filepath.Join(dir, "ca.pem"), filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem")
	now := time.Now()
	root := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test RPC CA"}, NotBefore: now.Add(-24 * time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{dnsName}, NotBefore: now.Add(-12 * time.Hour), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	if expired {
		leaf.NotAfter = now.Add(-time.Minute)
	}
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	rootDER, err := x509.CreateCertificate(rand.Reader, root, root, &rootKey.PublicKey, rootKey)
	require.NoError(t, err)
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, root, &leafKey.PublicKey, rootKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	require.NoError(t, err)
	for _, item := range []struct {
		file, kind string
		value      []byte
	}{{ca, "CERTIFICATE", rootDER}, {cert, "CERTIFICATE", leafDER}, {key, "PRIVATE KEY", keyDER}} {
		require.NoError(t, os.WriteFile(item.file, pem.EncodeToMemory(&pem.Block{Type: item.kind, Bytes: item.value}), 0600))
	}
	return ca, cert, key
}

func serveRPCHealth(t *testing.T, creds credentials.TransportCredentials) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(creds))
	healthv1.RegisterHealthServer(server, health.NewServer())
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func dialHealthFixture(t *testing.T, peer *internalTransport, service string, r *manual.Resolver) *grpc.ClientConn {
	t.Helper()
	cfg := ClientConfig{}.ForService(service)
	creds, err := peer.client(cfg.Target)
	require.NoError(t, err)
	conn, err := DialWithConfig(cfg, grpc.WithTransportCredentials(creds), grpc.WithResolvers(r))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func addressState(addr string) resolver.State {
	return resolver.State{Addresses: []resolver.Address{{Addr: addr}}}
}

func checkRPCHealth(ctx context.Context, conn *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{})
	return err
}
