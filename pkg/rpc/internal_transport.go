// Package rpc 装配内网 gRPC 的服务端与客户端 TLS 传输层。
package rpc

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/discovery"
	"google.golang.org/grpc/credentials"
)

type internalTransport struct {
	roots  *x509.CertPool
	server credentials.TransportCredentials
}

var processTransport atomic.Pointer[internalTransport]

func newInternalTransport(name string, ca, cert, key []byte, servesRPC bool) (*internalTransport, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("内网 TLS CA 无效")
	}
	t := &internalTransport{roots: roots}
	if !servesRPC {
		if len(cert) != 0 || len(key) != 0 {
			return nil, errors.New("仅调用 RPC 的进程无需配置服务端 TLS 证书")
		}
		return t, nil
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return nil, errors.New("内网 TLS 服务端证书或私钥无效")
	}
	intermediates := x509.NewCertPool()
	for _, der := range pair.Certificate[1:] {
		parsedCert, parseErr := x509.ParseCertificate(der)
		if parseErr != nil {
			return nil, errors.New("内网 TLS 证书链无效")
		}
		intermediates.AddCert(parsedCert)
	}
	if _, err := pair.Leaf.Verify(x509.VerifyOptions{DNSName: name, Roots: roots, Intermediates: intermediates, CurrentTime: time.Now()}); err != nil {
		return nil, errors.New("内网 TLS 证书链、有效期或服务身份无效")
	}
	t.server = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}})
	return t, nil
}

func parseInternalServiceTarget(target string) (string, error) {
	name, ok := strings.CutPrefix(target, discovery.SchemeNacos+":///")
	if !ok || !strings.HasPrefix(name, "service-") || strings.ContainsAny(name, "/:?#") {
		return "", errors.New("内网安全 RPC 连接需要基于逻辑服务名的 Nacos Target")
	}
	return name, nil
}

func (t *internalTransport) client(target string) (credentials.TransportCredentials, error) {
	name, err := parseInternalServiceTarget(target)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: t.roots, ServerName: name}), nil
}
