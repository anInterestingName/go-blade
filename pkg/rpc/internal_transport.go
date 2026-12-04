// Package rpc 装配内网 gRPC 的服务端 TLS。
package rpc

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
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

// ConfigureInternalTransport 从部署挂载装配进程级内网传输，必须在创建 RPC 连接前调用。
func ConfigureInternalTransport(service string, servesRPC bool) error {
	ca := os.Getenv("BLADE_RPC_CA_FILE")
	cert := os.Getenv("BLADE_RPC_CERT_FILE")
	key := os.Getenv("BLADE_RPC_KEY_FILE")
	if ca == "" && cert == "" && key == "" {
		return nil
	}
	transport, err := loadInternalTransport(discovery.ServiceName(service), ca, cert, key, servesRPC)
	if err != nil {
		return err
	}
	processTransport.Store(transport)
	return nil
}

func loadInternalTransport(name, caFile, certFile, keyFile string, servesRPC bool) (*internalTransport, error) {
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, errors.New("无法读取内网 TLS CA")
	}
	if !servesRPC {
		if certFile != "" || keyFile != "" {
			return nil, errors.New("仅调用 RPC 的进程无需配置服务端 TLS 证书")
		}
		return newInternalTransport(name, ca, nil, nil, false)
	}
	cert, certErr := os.ReadFile(certFile)
	key, keyErr := os.ReadFile(keyFile)
	if certErr != nil || keyErr != nil {
		return nil, errors.New("内网 TLS 服务端证书或私钥不可读")
	}
	return newInternalTransport(name, ca, cert, key, true)
}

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
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, errors.New("内网 TLS 证书链无效")
		}
		intermediates.AddCert(cert)
	}
	if _, err := pair.Leaf.Verify(x509.VerifyOptions{DNSName: name, Roots: roots, Intermediates: intermediates, CurrentTime: time.Now()}); err != nil {
		return nil, errors.New("内网 TLS 证书链、有效期或服务身份无效")
	}
	t.server = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}})
	return t, nil
}

func (t *internalTransport) client(target string) (credentials.TransportCredentials, error) {
	name, ok := strings.CutPrefix(target, discovery.SchemeNacos+":///")
	if !ok || !strings.HasPrefix(name, "service-") || strings.ContainsAny(name, "/:?#") {
		return nil, errors.New("内网 TLS 连接需要基于逻辑服务名的 Nacos Target")
	}
	return credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: t.roots, ServerName: name}), nil
}
