package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

type mockNacosV3Server struct {
	mu           sync.Mutex
	content      string
	md5          string
	forceCasFail bool
	staleRead    bool
	lagReads     int
	loginCalls   int
	publishCalls int
	lastCasMD5   string
	lastForm     url.Values
	failLogin    bool
	redirectAll  bool
}

func newMockNacosV3Server(initial string) *mockNacosV3Server {
	sum := md5.Sum([]byte(initial))
	return &mockNacosV3Server{
		content: initial,
		md5:     hex.EncodeToString(sum[:]),
	}
}

func (m *mockNacosV3Server) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if m.redirectAll {
			http.Redirect(w, r, "/redirected", http.StatusFound)
			return
		}
		p := r.URL.Path
		switch {
		case strings.HasSuffix(p, "/v3/auth/user/login"):
			m.mu.Lock()
			m.loginCalls++
			fail := m.failLogin
			m.mu.Unlock()
			if fail {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"bad credentials"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"accessToken":"secret-mock-nacos-jwt-token","tokenTtl":18000}`))
		case strings.HasSuffix(p, "/v3/admin/cs/config"):
			switch r.Method {
			case http.MethodGet:
				m.mu.Lock()
				content := m.content
				digest := m.md5
				if m.lagReads > 0 {
					m.lagReads--
					content = `{"CA":"old","Issuer":"https://old/","Clients":{},"Policies":[]}`
					digest = "old-digest"
				} else if m.staleRead {
					content = `{"CA":"stale","Issuer":"https://stale/","Clients":{},"Policies":[]}`
					digest = "stale-digest"
				}
				m.mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":    0,
					"message": "success",
					"data": map[string]any{
						"dataId":    "blade-rpc-security.json",
						"groupName": "BLADE_RPC",
						"content":   content,
						"md5":       digest,
					},
				})
			case http.MethodPost:
				_ = r.ParseForm()
				casMD5 := r.FormValue("casMd5")
				newContent := r.FormValue("content")
				m.mu.Lock()
				defer m.mu.Unlock()
				m.publishCalls++
				m.lastCasMD5 = casMD5
				m.lastForm = r.PostForm
				if m.forceCasFail || casMD5 == "" || casMD5 != m.md5 {
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code":    20004,
						"message": "casMd5 conflict",
						"data":    false,
					})
					return
				}
				m.content = newContent
				sum := md5.Sum([]byte(newContent))
				m.md5 = hex.EncodeToString(sum[:])
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":    0,
					"message": "success",
					"data":    true,
				})
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func writeTestBootstrap(t *testing.T, dir, rawURL, username, password string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	require.NoError(t, err)
	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)
	content := "Nacos:\n" +
		"  ServerConfigs:\n" +
		"    - IPAddr: " + u.Hostname() + "\n" +
		"      Port: " + strconv.Itoa(port) + "\n" +
		"      Scheme: http\n" +
		"      ContextPath: /nacos\n" +
		"  ClientConfig:\n" +
		"    NamespaceID: dev-go\n" +
		"    TimeoutMs: 2000\n"
	if username != "" {
		content += "    Username: " + username + "\n"
	}
	if password != "" {
		content += "    Password: " + password + "\n"
	}
	content += "  Group: DEFAULT_GROUP\n"
	p := filepath.Join(dir, "bootstrap.yaml")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o644))
	return p
}

func buildAnnotatedTestFile(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	so := &descriptorpb.ServiceOptions{}
	proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
		LogicalService:     "ai",
		DefaultRpcScope:    "blade.rpc.ai.access",
		DefaultRpcIdentity: bladev1.RpcIdentity_USER,
		GatewayExposed:     true,
		BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
	})
	mo := &descriptorpb.MethodOptions{}
	proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
		Http: &bladev1.HttpBinding{
			Method:      "POST",
			Path:        "/blade-ai/chat",
			RequestMode: bladev1.RequestMode_JSON_STRICT,
		},
		Auth: &bladev1.AuthPolicy{
			Access:      bladev1.AccessLevel_PERMISSION,
			Permissions: []string{"ai_chat"},
			TenantMode:  bladev1.TenantMode_REQUIRED,
		},
	})
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("ai/v1/ai.proto"),
		Package:    proto.String("ai.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"api/proto/blade/v1/contract.proto"},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("ChatReq")},
			{Name: proto.String("ChatResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name:    proto.String("AIService"),
				Options: so,
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("Chat"),
						InputType:  proto.String(".ai.v1.ChatReq"),
						OutputType: proto.String(".ai.v1.ChatResp"),
						Options:    mo,
					},
				},
			},
		},
	}
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, files.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	fd, err := protodesc.NewFile(fdp, files)
	require.NoError(t, err)
	return fd
}

func TestParseCLIOptions_Validation(t *testing.T) {
	badArgSets := [][]string{
		{},
		{"-check", "-write"},
		{"-check", "-publish-nacos", "-f", "boot.yaml"},
		{"-dry-run", "-check"},
		{"-publish-nacos"},
		{"-check", "-f", "boot.yaml"},
		{"-publish-nacos", "-f", "boot.yaml", "-group", "bad group!"},
		{"-check", "extra-positional"},
	}
	for _, args := range badArgSets {
		_, err := parseCLIOptions(args)
		require.Error(t, err, "args=%v should fail", args)
	}

	okOpts, err := parseCLIOptions([]string{"-publish-nacos", "-f", "boot.yaml", "-group", "BLADE_RPC", "-dry-run"})
	require.NoError(t, err)
	require.True(t, okOpts.publishNacos)
	require.True(t, okOpts.dryRun)
	require.Equal(t, "BLADE_RPC", okOpts.group)
}

func TestSyncRPCPolicies_WriteCheckDriftAndLegacyConflict(t *testing.T) {
	tmp := t.TempDir()
	legacyPath := filepath.Join(tmp, "policies.legacy.json")
	policiesPath := filepath.Join(tmp, "policies.json")

	legacyContent := `[{"target":"legacy","methods":["/legacy.v1.LegacyService/*"],"scope":"blade.rpc.legacy.access","callers":["gateway"],"identity":"user"}]`
	require.NoError(t, os.WriteFile(legacyPath, []byte(legacyContent), 0o644))

	var out, errBuf bytes.Buffer
	err := runSync(context.Background(), cliOptions{
		write:        true,
		group:        defaultNacosRPCGroup,
		policiesPath: policiesPath,
		legacyPath:   legacyPath,
	}, allServiceProtoFiles, &out, &errBuf)
	require.NoError(t, err)

	firstBytes, err := os.ReadFile(policiesPath)
	require.NoError(t, err)

	// 二次写入保持字节级幂等。
	err = runSync(context.Background(), cliOptions{
		write:        true,
		group:        defaultNacosRPCGroup,
		policiesPath: policiesPath,
		legacyPath:   legacyPath,
	}, allServiceProtoFiles, &out, &errBuf)
	require.NoError(t, err)
	secondBytes, err := os.ReadFile(policiesPath)
	require.NoError(t, err)
	require.Equal(t, firstBytes, secondBytes)

	// -check 正常通过。
	out.Reset()
	errBuf.Reset()
	err = runSync(context.Background(), cliOptions{
		check:        true,
		group:        defaultNacosRPCGroup,
		policiesPath: policiesPath,
		legacyPath:   legacyPath,
	}, allServiceProtoFiles, &out, &errBuf)
	require.NoError(t, err)

	// 篡改 policies.json -> -check 必须失败并输出 diff。
	require.NoError(t, os.WriteFile(policiesPath, []byte("[]\n"), 0o644))
	out.Reset()
	errBuf.Reset()
	err = runSync(context.Background(), cliOptions{
		check:        true,
		group:        defaultNacosRPCGroup,
		policiesPath: policiesPath,
		legacyPath:   legacyPath,
	}, allServiceProtoFiles, &out, &errBuf)
	require.Error(t, err)
	require.Contains(t, err.Error(), "drift")
	require.Contains(t, errBuf.String(), "/legacy.v1.LegacyService/*")

	// 0 个已标注服务且 legacy 为空时保持 Fail-Closed。
	require.NoError(t, os.WriteFile(legacyPath, []byte("[]"), 0o644))
	err = runSync(context.Background(), cliOptions{
		check:        true,
		group:        defaultNacosRPCGroup,
		policiesPath: policiesPath,
		legacyPath:   legacyPath,
	}, []protoreflect.FileDescriptor{bladev1.File_api_proto_blade_v1_contract_proto}, &out, &errBuf)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no annotated services")

	// 已标注服务与 legacy 存在同服务冲突时拒绝生成。
	conflictLegacy := `[{"target":"ai","methods":["/ai.v1.AIService/Chat"],"scope":"blade.rpc.ai.access","callers":["gateway"],"identity":"user"}]`
	require.NoError(t, os.WriteFile(legacyPath, []byte(conflictLegacy), 0o644))
	annotatedFD := buildAnnotatedTestFile(t)
	err = runSync(context.Background(), cliOptions{
		check:        true,
		group:        defaultNacosRPCGroup,
		policiesPath: policiesPath,
		legacyPath:   legacyPath,
	}, []protoreflect.FileDescriptor{annotatedFD}, &out, &errBuf)
	require.Error(t, err)
	require.Contains(t, err.Error(), "legacy conflict")
}

func TestSyncRPCPolicies_PublishNacosPreserveBytesDryRunCASAndReadback(t *testing.T) {
	tmp := t.TempDir()
	legacyPath := filepath.Join(tmp, "policies.legacy.json")
	policiesPath := filepath.Join(tmp, "policies.json")
	legacyContent := `[{"target":"legacy","methods":["/legacy.v1.LegacyService/*"],"scope":"blade.rpc.legacy.access","callers":["gateway"],"identity":"user"}]`
	require.NoError(t, os.WriteFile(legacyPath, []byte(legacyContent), 0o644))

	const caSentinel = `"-----BEGIN CERTIFICATE-----\nSENTINEL-CA-PEM-KEEP\n-----END CERTIFICATE-----"`
	const issuerSentinel = `"https://rpc-ca.internal/"`
	const clientsSentinel = `{"gateway":"gw-secret-client-id-123","commerce":"comm-secret-client-id-456"}`
	// 故意打乱顶层键顺序（Clients -> Issuer -> Policies -> CA），验证流式替换逐字节保留键序和值内容。
	initialDoc := `{"Clients":` + clientsSentinel + `,"Issuer":` + issuerSentinel + `,"Policies":[],"CA":` + caSentinel + `}`

	t.Run("DryRunZeroWritesAndZeroSecretLeak", func(t *testing.T) {
		mock := newMockNacosV3Server(initialDoc)
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()
		boot := writeTestBootstrap(t, t.TempDir(), srv.URL, "nacos", "super-secret-nacos-pass")

		var out, errBuf bytes.Buffer
		err := runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			dryRun:        true,
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.NoError(t, err)

		mock.mu.Lock()
		require.Equal(t, 0, mock.publishCalls)
		require.Equal(t, initialDoc, mock.content)
		mock.mu.Unlock()

		combined := out.String() + errBuf.String()
		require.Contains(t, combined, "[dry-run]")
		require.Contains(t, combined, "commerce")
		require.Contains(t, combined, "gateway")
		for _, secret := range []string{"SENTINEL-CA-PEM-KEEP", "gw-secret-client-id-123", "comm-secret-client-id-456", "super-secret-nacos-pass", "secret-mock-nacos-jwt-token"} {
			require.NotContains(t, combined, secret)
		}
	})

	t.Run("PublishPreservesKeyOrderAndByteValuesWithCASAndNoopOnRepeat", func(t *testing.T) {
		mock := newMockNacosV3Server(initialDoc)
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()
		boot := writeTestBootstrap(t, t.TempDir(), srv.URL, "nacos", "super-secret-nacos-pass")

		var out, errBuf bytes.Buffer
		err := runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.NoError(t, err)

		combinedFirst := out.String() + errBuf.String()
		require.Contains(t, combinedFirst, "commerce")
		require.Contains(t, combinedFirst, "gateway")
		for _, secret := range []string{"SENTINEL-CA-PEM-KEEP", "gw-secret-client-id-123", "super-secret-nacos-pass", "secret-mock-nacos-jwt-token"} {
			require.NotContains(t, combinedFirst, secret)
		}

		mock.mu.Lock()
		require.Equal(t, 1, mock.publishCalls)
		require.NotEmpty(t, mock.lastCasMD5)
		require.Equal(t, "json", mock.lastForm.Get("type"))
		require.Equal(t, "BLADE_RPC", mock.lastForm.Get("groupName"))
		require.Equal(t, "blade-rpc-security.json", mock.lastForm.Get("dataId"))
		updated := mock.content
		mock.mu.Unlock()

		// 逐字节断言非 Policies 字段顺序与原始内容丝毫不差。
		expectedPrefix := `{"Clients":` + clientsSentinel + `,"Issuer":` + issuerSentinel + `,"Policies":`
		expectedSuffix := `,"CA":` + caSentinel + `}`
		require.True(t, strings.HasPrefix(updated, expectedPrefix), "updated=%s", updated)
		require.True(t, strings.HasSuffix(updated, expectedSuffix), "updated=%s", updated)

		// 再次同步应无变更、不触发第二次 POST。
		out.Reset()
		errBuf.Reset()
		err = runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.NoError(t, err)
		mock.mu.Lock()
		require.Equal(t, 1, mock.publishCalls)
		mock.mu.Unlock()
		require.Contains(t, out.String(), "无变更")
	})

	t.Run("CASConflictAbortsWithoutOverwrite", func(t *testing.T) {
		mock := newMockNacosV3Server(initialDoc)
		mock.forceCasFail = true
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()
		boot := writeTestBootstrap(t, t.TempDir(), srv.URL, "nacos", "super-secret-nacos-pass")

		var out, errBuf bytes.Buffer
		err := runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "CAS")

		mock.mu.Lock()
		require.Equal(t, 1, mock.publishCalls)
		require.Equal(t, initialDoc, mock.content)
		mock.mu.Unlock()

		for _, secret := range []string{"SENTINEL-CA-PEM-KEEP", "gw-secret-client-id-123", "super-secret-nacos-pass", "secret-mock-nacos-jwt-token"} {
			require.NotContains(t, err.Error(), secret)
			require.NotContains(t, out.String(), secret)
		}
	})

	t.Run("StaleReadbackFailsOnCanceledTimeout", func(t *testing.T) {
		mock := newMockNacosV3Server(initialDoc)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v3/admin/cs/config") {
				mock.mu.Lock()
				published := mock.publishCalls > 0
				mock.mu.Unlock()
				if published {
					// 模拟远端回读长期陈旧，触发超时失败。
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code": 0,
						"data": map[string]any{"content": initialDoc, "md5": mock.md5},
					})
					return
				}
			}
			mock.handler().ServeHTTP(w, r)
		}))
		defer srv.Close()
		boot := writeTestBootstrap(t, t.TempDir(), srv.URL, "nacos", "super-secret-nacos-pass")

		ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
		defer cancel()
		var out, errBuf bytes.Buffer
		err := runSync(ctx, cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "回读")
	})

	t.Run("ReadbackSucceedsAfterBriefLag", func(t *testing.T) {
		mock := newMockNacosV3Server(initialDoc)
		var postSeen int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v3/admin/cs/config") {
				mock.mu.Lock()
				pub := mock.publishCalls
				mock.mu.Unlock()
				if pub > 0 && postSeen == 0 {
					postSeen++
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code": 0,
						"data": map[string]any{"content": initialDoc, "md5": "old"},
					})
					return
				}
			}
			mock.handler().ServeHTTP(w, r)
		}))
		defer srv.Close()
		boot := writeTestBootstrap(t, t.TempDir(), srv.URL, "nacos", "super-secret-nacos-pass")

		var out, errBuf bytes.Buffer
		err := runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.NoError(t, err)
		require.Equal(t, 1, postSeen)
	})

	t.Run("RejectsNonLoopbackHTTPAndRedirectsAndLoginFailureRedacted", func(t *testing.T) {
		nonLoopbackBoot := filepath.Join(t.TempDir(), "remote-http.yaml")
		require.NoError(t, os.WriteFile(nonLoopbackBoot, []byte("Nacos:\n  ServerConfigs:\n    - IPAddr: 10.20.30.40\n      Port: 8848\n      Scheme: http\n  ClientConfig:\n    NamespaceID: prod\n"), 0o644))
		var out, errBuf bytes.Buffer
		err := runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: nonLoopbackBoot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "HTTPS")

		mock := newMockNacosV3Server(initialDoc)
		mock.failLogin = true
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()
		boot := writeTestBootstrap(t, t.TempDir(), srv.URL, "nacos", "super-secret-nacos-pass")
		err = runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "super-secret-nacos-pass")

		// 测试禁止 HTTP 重定向。
		mockRedir := newMockNacosV3Server(initialDoc)
		mockRedir.redirectAll = true
		srvRedir := httptest.NewServer(mockRedir.handler())
		defer srvRedir.Close()
		bootRedir := writeTestBootstrap(t, t.TempDir(), srvRedir.URL, "", "")
		err = runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: bootRedir,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "302")
	})

	t.Run("AllowsNoAuthWhenUsernameAndPasswordEmpty", func(t *testing.T) {
		mock := newMockNacosV3Server(initialDoc)
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()
		boot := writeTestBootstrap(t, t.TempDir(), srv.URL, "", "")

		var out, errBuf bytes.Buffer
		err := runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: boot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.NoError(t, err)
		mock.mu.Lock()
		require.Equal(t, 0, mock.loginCalls)
		require.Equal(t, 1, mock.publishCalls)
		mock.mu.Unlock()
	})

	t.Run("DevProfileAllowsPrivateHTTPAndRejectsPublicHTTP", func(t *testing.T) {
		// dev Profile 对公网 IP HTTP 依然拒绝
		devPublicBoot := filepath.Join(t.TempDir(), "dev-public-http.yaml")
		require.NoError(t, os.WriteFile(devPublicBoot, []byte("Profile: dev\nNacos:\n  ServerConfigs:\n    - IPAddr: 8.8.8.8\n      Port: 8848\n      Scheme: http\n  ClientConfig:\n    NamespaceID: dev\n"), 0o644))
		var out, errBuf bytes.Buffer
		err := runSync(context.Background(), cliOptions{
			publishNacos:  true,
			bootstrapPath: devPublicBoot,
			group:         "BLADE_RPC",
			policiesPath:  policiesPath,
			legacyPath:    legacyPath,
		}, allServiceProtoFiles, &out, &errBuf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "dev 环境仅允许通过 HTTP 访问回环或私有内网")

		// dev Profile 允许私有内网 IP 构造 HTTP 客户端（与 pkg/config 保持一致）
		_, base, buildErr := buildNacosServerClient(context.Background(), time.Second, true, pkgconfig.ServerConfig{IPAddr: "10.20.30.40", Port: 8848, Scheme: "http"})
		require.NoError(t, buildErr)
		require.Equal(t, "http://10.20.30.40:8848/nacos", base.String())

		// 非 dev Profile 拒绝私有内网 IP HTTP
		_, _, strictErr := buildNacosServerClient(context.Background(), time.Second, false, pkgconfig.ServerConfig{IPAddr: "10.20.30.40", Port: 8848, Scheme: "http"})
		require.Error(t, strictErr)
		require.Contains(t, strictErr.Error(), "HTTPS")
	})
}
