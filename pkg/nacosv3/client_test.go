package nacosv3

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func parseTestServerEndpoint(t *testing.T, rawURL string) ServerEndpoint {
	t.Helper()
	u, err := url.Parse(rawURL)
	require.NoError(t, err)
	port, err := strconv.ParseUint(u.Port(), 10, 64)
	require.NoError(t, err)
	return ServerEndpoint{
		Scheme:      u.Scheme,
		IPAddr:      u.Hostname(),
		Port:        port,
		ContextPath: "/nacos",
	}
}

func TestNacosV3_ErrorCode20004NotFoundAnd20005CASConflict(t *testing.T) {
	var seenCASHeader, seenCASForm string
	var getMode string
	var publishMode string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "tok-1"})
		case "/nacos/v3/admin/cs/config":
			switch r.Method {
			case http.MethodGet:
				switch getMode {
				case "http404_20004":
					w.WriteHeader(http.StatusNotFound)
					_ = json.NewEncoder(w).Encode(map[string]any{"code": CodeResourceNotFound, "message": "Config not exist"})
				case "http200_20004":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": CodeResourceNotFound, "message": "resource not found", "data": nil})
				case "http200_other_err":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 10001, "message": "access denied", "data": nil})
				default:
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code": 0,
						"data": map[string]any{"content": `{"ok":true}`},
					})
				}
			case http.MethodPost:
				_ = r.ParseForm()
				seenCASHeader = r.Header.Get("casMd5")
				seenCASForm = r.FormValue("casMd5")
				switch publishMode {
				case "cas_20005_http500":
					w.WriteHeader(http.StatusInternalServerError)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code":    CodeResourceConflict,
						"message": "Cas publish fail, server md5 may have changed.",
						"data":    nil,
					})
				case "cas_409":
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code":    CodeResourceConflict,
						"message": "conflict",
						"data":    false,
					})
				case "not_found_20004":
					w.WriteHeader(http.StatusNotFound)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code":    CodeResourceNotFound,
						"message": "resource not found",
						"data":    false,
					})
				default:
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": true})
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sess, err := Connect(t.Context(), parseTestServerEndpoint(t, srv.URL), "nacos", "secret", ClientOptions{IsDev: true})
	require.NoError(t, err)

	// 1. GET HTTP 404 + code=20004 与 HTTP 200 + code=20004 均识别为 found=false, err=nil。
	for _, mode := range []string{"http404_20004", "http200_20004"} {
		getMode = mode
		raw, digest, found, getErr := sess.GetAdminConfig(t.Context(), "dev-go", "BLADE_RPC", "missing.json")
		require.NoError(t, getErr)
		require.False(t, found)
		require.Nil(t, raw)
		require.Empty(t, digest)
	}

	// 2. 非 20004 错误码必须显式报错。
	getMode = "http200_other_err"
	_, _, found, getErr := sess.GetAdminConfig(t.Context(), "dev-go", "BLADE_RPC", "denied.json")
	require.ErrorContains(t, getErr, "code=10001")
	require.False(t, found)

	// 3. 缺省 md5 时自动计算本地 MD5。
	getMode = "ok"
	raw, digest, found, getErr := sess.GetAdminConfig(t.Context(), "dev-go", "BLADE_RPC", "ok.json")
	require.NoError(t, getErr)
	require.True(t, found)
	require.Equal(t, `{"ok":true}`, string(raw))
	require.Len(t, digest, 32)

	// 4. POST 发布必须同时写入请求头 casMd5 与表单 casMd5，且 20005 / HTTP 409 均判定为 ErrCASConflict。
	for _, mode := range []string{"cas_20005_http500", "cas_409"} {
		publishMode = mode
		pubErr := sess.PublishAdminConfig(t.Context(), "dev-go", "BLADE_RPC", "ok.json", `{"ok":2}`, "json", digest)
		require.Error(t, pubErr)
		require.True(t, errors.Is(pubErr, ErrCASConflict), "mode=%s err=%v", mode, pubErr)
		require.False(t, errors.Is(pubErr, ErrNotFound))
		require.Equal(t, digest, seenCASHeader)
		require.Equal(t, digest, seenCASForm)
	}

	// 5. POST 返回 20004（RESOURCE_NOT_FOUND）绝不能误判为 ErrCASConflict，应归类为 ErrNotFound。
	publishMode = "not_found_20004"
	pubErr := sess.PublishAdminConfig(t.Context(), "dev-go", "BLADE_RPC", "ok.json", `{"ok":2}`, "json", digest)
	require.Error(t, pubErr)
	require.True(t, errors.Is(pubErr, ErrNotFound))
	require.False(t, errors.Is(pubErr, ErrCASConflict))

	// 6. 正常发布与 WaitReadback 校验通过。
	publishMode = "ok"
	require.NoError(t, sess.PublishAdminConfig(t.Context(), "dev-go", "BLADE_RPC", "ok.json", `{"ok":true}`, "json", digest))
	readBack, err := sess.WaitReadback(t.Context(), "dev-go", "BLADE_RPC", "ok.json", `{"ok":true}`, time.Second, 20*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, `{"ok":true}`, string(readBack))
}

func TestNacosV3_FallbackCAPEMAndSecurityBoundaries(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "tls-tok"})
		case "/nacos/v3/admin/cs/config":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{"content": `{"tls":true}`},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cert := srv.Certificate()
	caPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
	ep := parseTestServerEndpoint(t, srv.URL)

	// 无 fallbackCAPEM 时无法信任自签 TLS 证书；注入 fallbackCAPEM 后连接与读取成功。
	_, err := Connect(t.Context(), ep, "nacos", "secret", ClientOptions{})
	require.Error(t, err)

	sess, err := Connect(t.Context(), ep, "nacos", "secret", ClientOptions{FallbackCAPEM: caPEM})
	require.NoError(t, err)
	raw, _, found, err := sess.GetAdminConfig(t.Context(), "prod", "BLADE_RPC", "blade-rpc-security.json")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, `{"tls":true}`, string(raw))

	// 非法 fallbackCAPEM 必须显式报错。
	_, _, err = BuildHTTPClient(t.Context(), ep, ClientOptions{FallbackCAPEM: "not-a-valid-pem"})
	require.Error(t, err)

	// 无效 CA 自签名但 IsDev=false + http 远程非回环地址必须拒绝。
	_, _, err = BuildHTTPClient(t.Context(), ServerEndpoint{Scheme: "http", IPAddr: "10.0.0.10", Port: 8848}, ClientOptions{IsDev: false})
	require.ErrorContains(t, err, "HTTPS")

	// 无关的真实未引用证书也可生成测试，确保不依赖网络。
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	_, err = x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "dummy"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}, &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "dummy"},
	}, &caKey.PublicKey, caKey)
	require.NoError(t, err)
}

func TestNacosV3_WaitReadbackTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "tok"})
		case "/nacos/v3/admin/cs/config":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{"content": `{"stale":true}`},
			})
		}
	}))
	defer srv.Close()

	sess, err := Connect(context.Background(), parseTestServerEndpoint(t, srv.URL), "nacos", "secret", ClientOptions{IsDev: true})
	require.NoError(t, err)
	_, err = sess.WaitReadback(context.Background(), "dev-go", "BLADE_RPC", "test.json", `{"fresh":true}`, 120*time.Millisecond, 20*time.Millisecond)
	require.ErrorContains(t, err, "超时")
}

func TestNacosV3_EnsureNamespace(t *testing.T) {
	var mode string
	var createCalls int
	var seenForm url.Values

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "tok-ns"})
		case "/nacos/v3/admin/core/namespace":
			switch r.Method {
			case http.MethodGet:
				switch mode {
				case "already_exists":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"namespace": "prod"}})
				case "create_ok":
					if createCalls > 0 {
						_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"namespace": "prod"}})
						return
					}
					w.WriteHeader(http.StatusNotFound)
					_ = json.NewEncoder(w).Encode(map[string]any{"code": CodeResourceNotFound, "message": "not found"})
				case "concurrent_conflict":
					if createCalls > 0 {
						_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"namespace": "prod"}})
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"code": CodeResourceNotFound, "data": nil})
				default:
					_ = json.NewEncoder(w).Encode(map[string]any{"code": CodeResourceNotFound, "data": nil})
				}
			case http.MethodPost:
				createCalls++
				_ = r.ParseForm()
				seenForm = r.PostForm
				switch mode {
				case "create_ok":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": true})
				case "concurrent_conflict":
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 22002, "message": "namespace exists", "data": false})
				default:
					w.WriteHeader(http.StatusInternalServerError)
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 500, "data": false})
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sess, err := Connect(t.Context(), parseTestServerEndpoint(t, srv.URL), "nacos", "secret", ClientOptions{IsDev: true})
	require.NoError(t, err)

	// 1. public 或空白命名空间直接跳过。
	for _, skip := range []string{"", " ", "public"} {
		created, ensErr := sess.EnsureNamespace(t.Context(), skip, "", "")
		require.NoError(t, ensErr)
		require.False(t, created)
	}
	require.Equal(t, 0, createCalls)

	// 2. 已存在时直接跳过创建。
	mode = "already_exists"
	created, err := sess.EnsureNamespace(t.Context(), "prod", "prod", "desc")
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, 0, createCalls)

	// 3. 不存在时首次创建成功，且同时携带 namespaceId 与 customNamespaceId。
	mode = "create_ok"
	createCalls = 0
	created, err = sess.EnsureNamespace(t.Context(), "prod", "", "go-blade prod environment")
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, 1, createCalls)
	require.Equal(t, "prod", seenForm.Get("namespaceId"))
	require.Equal(t, "prod", seenForm.Get("customNamespaceId"))
	require.Equal(t, "prod", seenForm.Get("namespaceName"))
	require.Equal(t, "go-blade prod environment", seenForm.Get("namespaceDesc"))

	// 4. 并发创建冲突后回查已存在应按幂等成功返回 created=false。
	mode = "concurrent_conflict"
	createCalls = 0
	created, err = sess.EnsureNamespace(t.Context(), "prod", "prod", "")
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, 1, createCalls)

	// 5. 真正失败时必须报错。
	mode = "fail"
	createCalls = 0
	created, err = sess.EnsureNamespace(t.Context(), "prod", "prod", "")
	require.ErrorContains(t, err, "code=500")
	require.False(t, created)
}

func TestBuildHTTPClient_TransportPoolAndProxyDisabled(t *testing.T) {
	client, _, err := BuildHTTPClient(t.Context(), ServerEndpoint{
		Scheme: "http",
		IPAddr: "127.0.0.1",
		Port:   8848,
	}, ClientOptions{IsDev: true})
	require.NoError(t, err)

	tr, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	require.Nil(t, tr.Proxy)
	require.Equal(t, 64, tr.MaxIdleConnsPerHost)
	require.GreaterOrEqual(t, tr.MaxIdleConns, 128)
}
