package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/md5"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/jwt"
)

type mockHydraServer struct {
	mu           sync.Mutex
	clients      map[string]hydraClientDoc
	createCalls  int
	patchCalls   int
	patchHistory map[string][][]map[string]any
	lifespanHits int
	server       *httptest.Server
}

func newMockHydraServer(t *testing.T) *mockHydraServer {
	t.Helper()
	m := &mockHydraServer{
		clients:      make(map[string]hydraClientDoc),
		patchHistory: make(map[string][][]map[string]any),
	}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/admin/clients":
			var doc hydraClientDoc
			if err := json.NewDecoder(r.Body).Decode(&doc); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			m.clients[doc.ClientID] = doc
			m.createCalls++
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(doc)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/admin/clients/"):
			id := strings.TrimPrefix(r.URL.Path, "/admin/clients/")
			doc, ok := m.clients[id]
			if !ok {
				http.NotFound(w, r)
				return
			}
			// 模拟 Hydra Admin GET 不回显 client_secret，且规范化 300s -> 5m0s
			resp := doc
			resp.ClientSecret = ""
			if resp.MachineAccessLifespan == "300s" {
				resp.MachineAccessLifespan = "5m0s"
			}
			_ = json.NewEncoder(w).Encode(resp)
		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/admin/clients/"):
			id := strings.TrimPrefix(r.URL.Path, "/admin/clients/")
			doc, ok := m.clients[id]
			if !ok {
				http.NotFound(w, r)
				return
			}
			var ops []map[string]any
			if err := json.NewDecoder(r.Body).Decode(&ops); err != nil {
				http.Error(w, "bad patch", http.StatusBadRequest)
				return
			}
			m.patchCalls++
			m.patchHistory[id] = append(m.patchHistory[id], ops)
			for _, op := range ops {
				path, _ := op["path"].(string)
				switch path {
				case "/scope":
					doc.Scope, _ = op["value"].(string)
				case "/audience":
					if arr, ok := op["value"].([]any); ok {
						aud := make([]string, 0, len(arr))
						for _, item := range arr {
							if s, ok := item.(string); ok {
								aud = append(aud, s)
							}
						}
						doc.Audience = aud
					}
				case "/client_secret":
					doc.ClientSecret, _ = op["value"].(string)
				case "/client_name":
					doc.ClientName, _ = op["value"].(string)
				case "/token_endpoint_auth_method":
					doc.TokenEndpointAuthMethod, _ = op["value"].(string)
				case "/grant_types":
					if arr, ok := op["value"].([]any); ok {
						grants := make([]string, 0, len(arr))
						for _, item := range arr {
							if s, ok := item.(string); ok {
								grants = append(grants, s)
							}
						}
						doc.GrantTypes = grants
					}
				}
			}
			m.clients[id] = doc
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(doc)
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/lifespans"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/admin/clients/"), "/lifespans")
			doc, ok := m.clients[id]
			if !ok {
				http.NotFound(w, r)
				return
			}
			var ls hydraLifespansDoc
			if err := json.NewDecoder(r.Body).Decode(&ls); err != nil {
				http.Error(w, "bad lifespan", http.StatusBadRequest)
				return
			}
			doc.MachineAccessLifespan = ls.MachineAccessLifespan
			m.clients[id] = doc
			m.lifespanHits++
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(doc)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(m.server.Close)
	return m
}

type mockNacosServer struct {
	mu                 sync.Mutex
	configs            map[string]string
	publishCalls       int
	failPublishOnceKey string
	failGetDataID      string
	failGetCode        int
	server             *httptest.Server
}

func newMockNacosServer(t *testing.T) *mockNacosServer {
	t.Helper()
	m := &mockNacosServer{
		configs: make(map[string]string),
	}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/nacos/v3/auth/user/login":
			_ = r.ParseForm()
			if r.FormValue("username") != "nacos-admin" || r.FormValue("password") != "nacos-pass" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"accessToken":"mock-nacos-token"}`))
		case r.URL.Path == "/nacos/v3/admin/cs/config":
			if r.Header.Get("Authorization") != "Bearer mock-nacos-token" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			if r.Method == http.MethodGet {
				q := r.URL.Query()
				key := q.Get("namespaceId") + "|" + q.Get("groupName") + "|" + q.Get("dataId")
				m.mu.Lock()
				failDataID := m.failGetDataID
				failCode := m.failGetCode
				val, ok := m.configs[key]
				m.mu.Unlock()
				if failDataID != "" && q.Get("dataId") == failDataID {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code":    failCode,
						"message": "injected nacos api error",
						"data":    nil,
					})
					return
				}
				if !ok {
					http.NotFound(w, r)
					return
				}
				sum := md5.Sum([]byte(val))
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 0,
					"data": map[string]any{
						"content": val,
						"md5":     hex.EncodeToString(sum[:]),
					},
				})
				return
			}
			if r.Method == http.MethodPost {
				_ = r.ParseForm()
				key := r.FormValue("namespaceId") + "|" + r.FormValue("groupName") + "|" + r.FormValue("dataId")
				content := r.FormValue("content")
				casMD5 := r.FormValue("casMd5")
				m.mu.Lock()
				if m.failPublishOnceKey != "" && m.failPublishOnceKey == key {
					m.failPublishOnceKey = ""
					m.mu.Unlock()
					http.Error(w, "injected transient publish failure", http.StatusInternalServerError)
					return
				}
				if prev, exists := m.configs[key]; exists && casMD5 != "" {
					sum := md5.Sum([]byte(prev))
					if hex.EncodeToString(sum[:]) != casMD5 {
						m.mu.Unlock()
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"code":20004,"data":false}`))
						return
					}
				}
				m.configs[key] = content
				m.publishCalls++
				m.mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": true})
				return
			}
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(m.server.Close)
	return m
}

func writeTestBootstrapYAML(t *testing.T, profile, namespaceID, nacosURL string) string {
	t.Helper()
	u, err := url.Parse(nacosURL)
	if err != nil {
		t.Fatalf("parse nacos url: %v", err)
	}
	t.Setenv("NACOS_USERNAME", "nacos-admin")
	t.Setenv("NACOS_PASSWORD", "nacos-pass")
	path := filepath.Join(t.TempDir(), "bootstrap.yaml")
	content := fmt.Sprintf(`Profile: %s
Nacos:
  ServerConfigs:
    - IpAddr: %s
      Port: %s
      Scheme: %s
      ContextPath: /nacos
  ClientConfig:
    NamespaceId: %s
    TimeoutMs: 5000
  Group: DEFAULT_GROUP
`, profile, u.Hostname(), u.Port(), u.Scheme, namespaceID)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write bootstrap yaml: %v", err)
	}
	return path
}

func generateTestPKIDir(t *testing.T, services []string) string {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "go-blade-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	if err := os.WriteFile(filepath.Join(dir, "ca.pem"), caPEM, 0o600); err != nil {
		t.Fatalf("write ca.pem: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}

	for idx, svc := range services {
		leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate leaf key for %s: %v", svc, err)
		}
		leafTmpl := &x509.Certificate{
			SerialNumber: big.NewInt(int64(idx + 10)),
			Subject:      pkix.Name{CommonName: "service-" + svc},
			DNSNames:     []string{"service-" + svc},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create leaf cert for %s: %v", svc, err)
		}
		leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
		keyDER, err := x509.MarshalECPrivateKey(leafKey)
		if err != nil {
			t.Fatalf("marshal leaf key for %s: %v", svc, err)
		}
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("service-%s.pem", svc)), leafPEM, 0o600); err != nil {
			t.Fatalf("write leaf cert for %s: %v", svc, err)
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("service-%s-key.pem", svc)), keyPEM, 0o600); err != nil {
			t.Fatalf("write leaf key for %s: %v", svc, err)
		}
	}
	return dir
}

func TestDeriveServicesFromPolicies_RealPoliciesAndPureBoundaries(t *testing.T) {
	policies, err := loadPoliciesFile(filepath.Join("..", "deploy", "rpc", "policies.json"))
	if err != nil {
		t.Fatalf("load real policies.json: %v", err)
	}
	specs, clients, err := deriveServicesFromPolicies(policies, []string{"000000", "shop"})
	if err != nil {
		t.Fatalf("derive services: %v", err)
	}
	byName := make(map[string]derivedServiceSpec, len(specs))
	for _, s := range specs {
		byName[s.Service] = s
	}
	expectedServices := []string{"ai", "auth", "commerce", "desk", "gateway", "resource", "system", "vpn"}
	if len(specs) != len(expectedServices) {
		t.Fatalf("expected %d services, got %d (%v)", len(expectedServices), len(specs), specs)
	}
	for _, name := range expectedServices {
		if _, ok := byName[name]; !ok {
			t.Fatalf("missing derived service %q", name)
		}
	}

	// 纯调用端 gateway：不提供 gRPC 服务，调用全部 7 个后端。
	gw := byName["gateway"]
	if !gw.IsCaller || gw.ServesRPC || gw.ClientID != "blade-rpc-gateway" {
		t.Fatalf("unexpected gateway spec: %+v", gw)
	}
	wantGWAud := []string{"service-ai", "service-auth", "service-commerce", "service-desk", "service-resource", "service-system", "service-vpn"}
	if !slices.Equal(gw.Audiences, wantGWAud) {
		t.Fatalf("gateway audiences = %v, want %v", gw.Audiences, wantGWAud)
	}
	if !slices.Contains(gw.Scopes, jwt.RPCMachineScope) ||
		!slices.Contains(gw.Scopes, "blade.rpc.commerce.access") ||
		!slices.Contains(gw.Scopes, jwt.RPCTenantScope("000000")) ||
		!slices.Contains(gw.Scopes, jwt.RPCTenantScope("shop")) {
		t.Fatalf("gateway scopes missing expected items: %v", gw.Scopes)
	}

	// 纯接收端 resource：不分配 ClientID，也不出现在 Clients 映射中。
	res := byName["resource"]
	if res.IsCaller || !res.ServesRPC || res.ClientID != "" {
		t.Fatalf("unexpected resource spec: %+v", res)
	}
	if _, exists := clients["resource"]; exists {
		t.Fatalf("pure receiver resource must not appear in Clients map")
	}

	// commerce 调用 ai/desk/resource/system/vpn（含退款通知与履约 scope）。
	comm := byName["commerce"]
	wantCommAud := []string{"service-ai", "service-desk", "service-resource", "service-system", "service-vpn"}
	if !slices.Equal(comm.Audiences, wantCommAud) {
		t.Fatalf("commerce audiences = %v, want %v", comm.Audiences, wantCommAud)
	}
	if !slices.Contains(comm.Scopes, "blade.rpc.vpn.fulfillment") ||
		!slices.Contains(comm.Scopes, "blade.rpc.resource.commerce-assets") ||
		!slices.Contains(comm.Scopes, "blade.rpc.system.commerce-roster") {
		t.Fatalf("commerce scopes missing expected items: %v", comm.Scopes)
	}

	// 合成策略验证：当 system 与 resource 均为纯接收端时，两者都不分配 ClientID。
	synthetic := []policyRule{
		{Target: "system", Methods: []string{"/system.v1.SystemService/*"}, Scope: "blade.rpc.system.access", Callers: []string{"gateway"}, Identity: "user"},
		{Target: "resource", Methods: []string{"/resource.v1.ResourceService/*"}, Scope: "blade.rpc.resource.access", Callers: []string{"gateway"}, Identity: "user"},
	}
	synSpecs, synClients, err := deriveServicesFromPolicies(synthetic, []string{"000000"})
	if err != nil {
		t.Fatalf("derive synthetic policies: %v", err)
	}
	for _, s := range synSpecs {
		switch s.Service {
		case "gateway":
			if !s.IsCaller || s.ServesRPC || s.ClientID != "blade-rpc-gateway" {
				t.Fatalf("unexpected synthetic gateway: %+v", s)
			}
		case "system", "resource":
			if s.IsCaller || !s.ServesRPC || s.ClientID != "" {
				t.Fatalf("pure receiver %s must not get client_id: %+v", s.Service, s)
			}
		}
	}
	if len(synClients) != 1 || synClients["gateway"] != "blade-rpc-gateway" {
		t.Fatalf("unexpected synthetic clients map: %v", synClients)
	}
}

func TestRunBootstrap_DevIdempotentAndIncrementalUpdateWithoutSecretRotation(t *testing.T) {
	hydra := newMockHydraServer(t)
	nacos := newMockNacosServer(t)
	bootstrapFile := writeTestBootstrapYAML(t, pkgconfig.ProfileDev, "dev", nacos.server.URL)

	policiesDir := t.TempDir()
	policiesPath := filepath.Join(policiesDir, "policies.json")
	rawPolicies, err := os.ReadFile(filepath.Join("..", "deploy", "rpc", "policies.json"))
	if err != nil {
		t.Fatalf("read repo policies.json: %v", err)
	}
	if err := os.WriteFile(policiesPath, rawPolicies, 0o600); err != nil {
		t.Fatalf("write temp policies.json: %v", err)
	}

	seed1 := "dev-bootstrap-root-seed-0123456789abcdef"
	var out1 bytes.Buffer
	opts := bootstrapOptions{
		BootstrapPath: bootstrapFile,
		PoliciesPath:  policiesPath,
		HydraAdminURL: hydra.server.URL,
		Issuer:        "http://127.0.0.1:4444/",
		Tenants:       "000000",
		TokenTTL:      "300s",
		Group:         "BLADE_RPC",
		SecretSeed:    seed1,
	}

	// 第 1 次执行：dev 免 PKI 证书，创建全部调用方客户端并发布 9 份配置（1 共享 + 8 服务）。
	if err := runBootstrap(context.Background(), opts, &out1); err != nil {
		t.Fatalf("first runBootstrap failed: %v", err)
	}
	if hydra.createCalls != 7 {
		t.Fatalf("expected 7 caller clients created (all except pure receiver resource), got %d", hydra.createCalls)
	}
	if _, exists := hydra.clients["blade-rpc-resource"]; exists {
		t.Fatalf("pure receiver resource must not be created in Hydra")
	}
	if nacos.publishCalls != 9 {
		t.Fatalf("expected 9 Nacos configs published (1 shared + 8 services), got %d", nacos.publishCalls)
	}
	// 验证输出脱敏：不含任何根密钥或派生客户端密钥。
	if strings.Contains(out1.String(), seed1) {
		t.Fatalf("stdout leaked bootstrap seed")
	}
	initialSecrets := make(map[string]string)
	for id, doc := range hydra.clients {
		if doc.ClientSecret == "" {
			t.Fatalf("hydra client %s missing secret", id)
		}
		initialSecrets[id] = doc.ClientSecret
		if strings.Contains(out1.String(), doc.ClientSecret) {
			t.Fatalf("stdout leaked client secret for %s", id)
		}
	}
	// 验证纯接收端 resource 在 dev 免证书时凭据为空对象且无 ClientSecret。
	resRaw := nacos.configs["dev|BLADE_RPC|resource-rpc-credential.json"]
	var resCred rpcCredentialPayload
	if err := json.Unmarshal([]byte(resRaw), &resCred); err != nil {
		t.Fatalf("unmarshal resource credential: %v", err)
	}
	if resCred.ClientSecret != "" || resCred.Certificate != "" || resCred.PrivateKey != "" {
		t.Fatalf("unexpected resource dev credential: %+v", resCred)
	}

	// 第 2 次执行（完全相同输入）：严格幂等，零创建、零 PATCH、零 Nacos 重复发布。
	prevCreates, prevPatches, prevPubs := hydra.createCalls, hydra.patchCalls, nacos.publishCalls
	var out2 bytes.Buffer
	if err := runBootstrap(context.Background(), opts, &out2); err != nil {
		t.Fatalf("second idempotent runBootstrap failed: %v", err)
	}
	if hydra.createCalls != prevCreates || hydra.patchCalls != prevPatches || nacos.publishCalls != prevPubs {
		t.Fatalf("second run should be strictly idempotent: creates=%d->%d patches=%d->%d pubs=%d->%d",
			prevCreates, hydra.createCalls, prevPatches, hydra.patchCalls, prevPubs, nacos.publishCalls)
	}

	// 第 3 次执行：增量新增一条规则（赋予 desk 调用 resource 的权限），且故意更换不同 seed，
	// 验证只 PATCH desk 的 scope/audience，绝不轮换已有客户端密钥。
	var rules []policyRule
	if err := json.Unmarshal(rawPolicies, &rules); err != nil {
		t.Fatalf("unmarshal policies: %v", err)
	}
	rules = append(rules, policyRule{
		Target:   "resource",
		Methods:  []string{"/resource.v1.ResourceService/GetFile"},
		Scope:    "blade.rpc.resource.desk-read",
		Callers:  []string{"desk"},
		Identity: "user",
	})
	updatedPolicies, err := json.MarshalIndent(rules, "", "  ")
	if err != nil {
		t.Fatalf("marshal updated policies: %v", err)
	}
	if err := os.WriteFile(policiesPath, updatedPolicies, 0o600); err != nil {
		t.Fatalf("write updated policies: %v", err)
	}

	opts3 := opts
	opts3.SecretSeed = "different-seed-must-not-rotate-running-replicas-9999"
	opts3.RotateSecrets = false
	var out3 bytes.Buffer
	if err := runBootstrap(context.Background(), opts3, &out3); err != nil {
		t.Fatalf("third incremental runBootstrap failed: %v", err)
	}
	deskDoc := hydra.clients["blade-rpc-desk"]
	if !slices.Contains(deskDoc.Audience, "service-resource") || !strings.Contains(deskDoc.Scope, "blade.rpc.resource.desk-read") {
		t.Fatalf("incremental rule not synced to blade-rpc-desk: aud=%v scope=%q", deskDoc.Audience, deskDoc.Scope)
	}
	for id, wantSecret := range initialSecrets {
		if hydra.clients[id].ClientSecret != wantSecret {
			t.Fatalf("client %s secret unexpectedly rotated during non-rotate incremental run", id)
		}
	}
	for _, ops := range hydra.patchHistory["blade-rpc-desk"] {
		for _, op := range ops {
			if op["path"] == "/client_secret" {
				t.Fatalf("unexpected /client_secret patch op during incremental update: %v", ops)
			}
		}
	}

	// 第 4 次执行：显式请求 -rotate-secrets=true 后，全部调用方密钥按新根密钥轮换。
	opts4 := opts3
	opts4.RotateSecrets = true
	var out4 bytes.Buffer
	if err := runBootstrap(context.Background(), opts4, &out4); err != nil {
		t.Fatalf("fourth rotate runBootstrap failed: %v", err)
	}
	for id, oldSecret := range initialSecrets {
		if hydra.clients[id].ClientSecret == oldSecret {
			t.Fatalf("expected client %s secret to rotate when -rotate-secrets=true", id)
		}
		if strings.Contains(out4.String(), hydra.clients[id].ClientSecret) {
			t.Fatalf("stdout leaked rotated secret for %s", id)
		}
	}
}

func TestRunBootstrap_ProdAndTestRequireCompletePKI_FailFastBeforeMutation(t *testing.T) {
	backendServices := []string{"ai", "auth", "commerce", "desk", "resource", "system", "vpn"}
	seed := "prod-bootstrap-root-seed-0123456789abcdef"

	for _, profile := range []string{pkgconfig.ProfileProd, pkgconfig.ProfileTest} {
		t.Run(profile+"_missing_pki_dir_fails_fast_zero_writes", func(t *testing.T) {
			hydra := newMockHydraServer(t)
			nacos := newMockNacosServer(t)
			bootstrapFile := writeTestBootstrapYAML(t, profile, profile, nacos.server.URL)

			err := runBootstrap(context.Background(), bootstrapOptions{
				BootstrapPath: bootstrapFile,
				PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
				HydraAdminURL: hydra.server.URL,
				Issuer:        "https://hydra-rpc/",
				Tenants:       "000000",
				TokenTTL:      "300s",
				Group:         "BLADE_RPC",
				SecretSeed:    seed,
			}, &bytes.Buffer{})
			if err == nil {
				t.Fatalf("expected error for %s without -pki-dir", profile)
			}
			if hydra.createCalls != 0 || nacos.publishCalls != 0 {
				t.Fatalf("must fail fast before mutating Hydra (%d) or Nacos (%d)", hydra.createCalls, nacos.publishCalls)
			}
		})

		t.Run(profile+"_missing_single_receiver_key_fails_fast_zero_writes", func(t *testing.T) {
			hydra := newMockHydraServer(t)
			nacos := newMockNacosServer(t)
			bootstrapFile := writeTestBootstrapYAML(t, profile, profile, nacos.server.URL)
			pkiDir := generateTestPKIDir(t, backendServices)
			if err := os.Remove(filepath.Join(pkiDir, "service-vpn-key.pem")); err != nil {
				t.Fatalf("remove vpn key: %v", err)
			}

			err := runBootstrap(context.Background(), bootstrapOptions{
				BootstrapPath: bootstrapFile,
				PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
				HydraAdminURL: hydra.server.URL,
				Issuer:        "https://hydra-rpc/",
				Tenants:       "000000",
				TokenTTL:      "300s",
				Group:         "BLADE_RPC",
				PKIDir:        pkiDir,
				SecretSeed:    seed,
			}, &bytes.Buffer{})
			if err == nil {
				t.Fatalf("expected error for %s missing service-vpn-key.pem", profile)
			}
			if hydra.createCalls != 0 || nacos.publishCalls != 0 {
				t.Fatalf("must fail fast before mutating Hydra (%d) or Nacos (%d)", hydra.createCalls, nacos.publishCalls)
			}
		})

		t.Run(profile+"_missing_ca_fails_fast_zero_writes", func(t *testing.T) {
			hydra := newMockHydraServer(t)
			nacos := newMockNacosServer(t)
			bootstrapFile := writeTestBootstrapYAML(t, profile, profile, nacos.server.URL)
			pkiDir := generateTestPKIDir(t, backendServices)
			if err := os.Remove(filepath.Join(pkiDir, "ca.pem")); err != nil {
				t.Fatalf("remove ca.pem: %v", err)
			}

			err := runBootstrap(context.Background(), bootstrapOptions{
				BootstrapPath: bootstrapFile,
				PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
				HydraAdminURL: hydra.server.URL,
				Issuer:        "https://hydra-rpc/",
				Tenants:       "000000",
				TokenTTL:      "300s",
				Group:         "BLADE_RPC",
				PKIDir:        pkiDir,
				SecretSeed:    seed,
			}, &bytes.Buffer{})
			if err == nil {
				t.Fatalf("expected error for %s missing ca.pem", profile)
			}
			if hydra.createCalls != 0 || nacos.publishCalls != 0 {
				t.Fatalf("must fail fast before mutating Hydra (%d) or Nacos (%d)", hydra.createCalls, nacos.publishCalls)
			}
		})

		t.Run(profile+"_mismatched_cert_san_fails_fast_zero_writes", func(t *testing.T) {
			hydra := newMockHydraServer(t)
			nacos := newMockNacosServer(t)
			bootstrapFile := writeTestBootstrapYAML(t, profile, profile, nacos.server.URL)
			pkiDir := generateTestPKIDir(t, backendServices)
			aiCert, err := os.ReadFile(filepath.Join(pkiDir, "service-ai.pem"))
			if err != nil {
				t.Fatalf("read ai cert: %v", err)
			}
			aiKey, err := os.ReadFile(filepath.Join(pkiDir, "service-ai-key.pem"))
			if err != nil {
				t.Fatalf("read ai key: %v", err)
			}
			// 故意将 ai 证书与私钥覆盖给 vpn，触发 ValidateNacosSecurity SAN 校验失败。
			if err := os.WriteFile(filepath.Join(pkiDir, "service-vpn.pem"), aiCert, 0o600); err != nil {
				t.Fatalf("overwrite vpn cert: %v", err)
			}
			if err := os.WriteFile(filepath.Join(pkiDir, "service-vpn-key.pem"), aiKey, 0o600); err != nil {
				t.Fatalf("overwrite vpn key: %v", err)
			}

			err = runBootstrap(context.Background(), bootstrapOptions{
				BootstrapPath: bootstrapFile,
				PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
				HydraAdminURL: hydra.server.URL,
				Issuer:        "https://hydra-rpc/",
				Tenants:       "000000",
				TokenTTL:      "300s",
				Group:         "BLADE_RPC",
				PKIDir:        pkiDir,
				SecretSeed:    seed,
			}, &bytes.Buffer{})
			if err == nil {
				t.Fatalf("expected error for %s mismatched cert SAN", profile)
			}
			if hydra.createCalls != 0 || nacos.publishCalls != 0 {
				t.Fatalf("must fail fast before mutating Hydra (%d) or Nacos (%d)", hydra.createCalls, nacos.publishCalls)
			}
		})

		t.Run(profile+"_plaintext_issuer_rejected_zero_writes", func(t *testing.T) {
			hydra := newMockHydraServer(t)
			nacos := newMockNacosServer(t)
			bootstrapFile := writeTestBootstrapYAML(t, profile, profile, nacos.server.URL)
			pkiDir := generateTestPKIDir(t, backendServices)

			err := runBootstrap(context.Background(), bootstrapOptions{
				BootstrapPath: bootstrapFile,
				PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
				HydraAdminURL: hydra.server.URL,
				Issuer:        "http://127.0.0.1:4444/",
				Tenants:       "000000",
				TokenTTL:      "300s",
				Group:         "BLADE_RPC",
				PKIDir:        pkiDir,
				SecretSeed:    seed,
			}, &bytes.Buffer{})
			if err == nil {
				t.Fatalf("expected error for %s plaintext issuer", profile)
			}
			if hydra.createCalls != 0 || nacos.publishCalls != 0 {
				t.Fatalf("must fail fast before mutating Hydra (%d) or Nacos (%d)", hydra.createCalls, nacos.publishCalls)
			}
		})

		t.Run(profile+"_complete_pki_succeeds_and_redacts_secrets", func(t *testing.T) {
			hydra := newMockHydraServer(t)
			nacos := newMockNacosServer(t)
			bootstrapFile := writeTestBootstrapYAML(t, profile, profile, nacos.server.URL)
			pkiDir := generateTestPKIDir(t, backendServices)

			var out bytes.Buffer
			err := runBootstrap(context.Background(), bootstrapOptions{
				BootstrapPath: bootstrapFile,
				PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
				HydraAdminURL: hydra.server.URL,
				Issuer:        "https://hydra-rpc/",
				Tenants:       "000000",
				TokenTTL:      "300s",
				Group:         "BLADE_RPC",
				PKIDir:        pkiDir,
				SecretSeed:    seed,
			}, &out)
			if err != nil {
				t.Fatalf("%s bootstrap with full PKI failed: %v", profile, err)
			}
			// 验证输出不含私钥或根密钥。
			if strings.Contains(out.String(), "PRIVATE KEY") || strings.Contains(out.String(), seed) {
				t.Fatalf("stdout leaked sensitive material: %s", out.String())
			}
			// 纯调用端 gateway 不得分配服务端证书私钥。
			var gwCred rpcCredentialPayload
			if err := json.Unmarshal([]byte(nacos.configs[profile+"|BLADE_RPC|gateway-rpc-credential.json"]), &gwCred); err != nil {
				t.Fatalf("unmarshal gateway cred: %v", err)
			}
			if gwCred.Certificate != "" || gwCred.PrivateKey != "" || gwCred.ClientSecret == "" {
				t.Fatalf("unexpected gateway prod credential: cert=%t key=%t secret=%t",
					gwCred.Certificate != "", gwCred.PrivateKey != "", gwCred.ClientSecret != "")
			}
			// 纯接收端 resource 含证书私钥但无 ClientSecret。
			var resCred rpcCredentialPayload
			if err := json.Unmarshal([]byte(nacos.configs[profile+"|BLADE_RPC|resource-rpc-credential.json"]), &resCred); err != nil {
				t.Fatalf("unmarshal resource cred: %v", err)
			}
			if resCred.Certificate == "" || resCred.PrivateKey == "" || resCred.ClientSecret != "" {
				t.Fatalf("unexpected resource prod credential: cert=%t key=%t secret=%t",
					resCred.Certificate != "", resCred.PrivateKey != "", resCred.ClientSecret != "")
			}
			// 共享配置包含 CA。
			var shared rpcSecuritySharedPayload
			if err := json.Unmarshal([]byte(nacos.configs[profile+"|BLADE_RPC|blade-rpc-security.json"]), &shared); err != nil {
				t.Fatalf("unmarshal shared security: %v", err)
			}
			if !strings.Contains(shared.CA, "BEGIN CERTIFICATE") {
				t.Fatalf("shared security missing CA PEM")
			}
		})
	}
}

func TestRunBootstrap_PartialFailureRecovery_NacosNonZeroErrorCode_AndNoProxyBypass(t *testing.T) {
	seed := "recovery-bootstrap-root-seed-0123456789abcdef"

	t.Run("partial_nacos_publish_failure_recovers_with_matching_secrets", func(t *testing.T) {
		hydra := newMockHydraServer(t)
		nacos := newMockNacosServer(t)
		nacos.failPublishOnceKey = "dev|BLADE_RPC|desk-rpc-credential.json"
		bootstrapFile := writeTestBootstrapYAML(t, pkgconfig.ProfileDev, "dev", nacos.server.URL)

		opts := bootstrapOptions{
			BootstrapPath: bootstrapFile,
			PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
			HydraAdminURL: hydra.server.URL,
			Issuer:        "http://127.0.0.1:4444/",
			Tenants:       "000000",
			TokenTTL:      "300s",
			Group:         "BLADE_RPC",
			SecretSeed:    seed,
		}
		// 第 1 次执行：Hydra 客户端全部创建成功，Nacos 发布在 desk-rpc-credential.json 中途失败。
		if err := runBootstrap(context.Background(), opts, &bytes.Buffer{}); err == nil {
			t.Fatalf("expected injected mid-way Nacos publish failure")
		}
		if len(hydra.clients) != 7 {
			t.Fatalf("expected Hydra clients created before Nacos failure, got %d", len(hydra.clients))
		}
		if _, ok := nacos.configs["dev|BLADE_RPC|desk-rpc-credential.json"]; ok {
			t.Fatalf("desk credential should be absent after injected failure")
		}

		// 第 2 次重跑（RotateSecrets=false）：补齐缺失的 Nacos 凭据，且全部调用方在 Hydra 与 Nacos 的密钥完全一致。
		if err := runBootstrap(context.Background(), opts, &bytes.Buffer{}); err != nil {
			t.Fatalf("recovery rerun failed: %v", err)
		}
		for svc, clientID := range map[string]string{
			"ai": "blade-rpc-ai", "auth": "blade-rpc-auth", "commerce": "blade-rpc-commerce",
			"desk": "blade-rpc-desk", "gateway": "blade-rpc-gateway", "system": "blade-rpc-system", "vpn": "blade-rpc-vpn",
		} {
			raw, ok := nacos.configs["dev|BLADE_RPC|"+svc+"-rpc-credential.json"]
			if !ok {
				t.Fatalf("missing recovered Nacos credential for %s", svc)
			}
			var cred rpcCredentialPayload
			if err := json.Unmarshal([]byte(raw), &cred); err != nil {
				t.Fatalf("unmarshal %s cred: %v", svc, err)
			}
			if cred.ClientSecret == "" || cred.ClientSecret != hydra.clients[clientID].ClientSecret {
				t.Fatalf("secret mismatch for %s between Hydra and Nacos after recovery", svc)
			}
		}
	})

	t.Run("nacos_http200_nonzero_error_code_aborts_without_rotating_hydra_secret", func(t *testing.T) {
		hydra := newMockHydraServer(t)
		nacos := newMockNacosServer(t)
		bootstrapFile := writeTestBootstrapYAML(t, pkgconfig.ProfileDev, "dev", nacos.server.URL)

		opts := bootstrapOptions{
			BootstrapPath: bootstrapFile,
			PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
			HydraAdminURL: hydra.server.URL,
			Issuer:        "http://127.0.0.1:4444/",
			Tenants:       "000000",
			TokenTTL:      "300s",
			Group:         "BLADE_RPC",
			SecretSeed:    seed,
		}
		if err := runBootstrap(context.Background(), opts, &bytes.Buffer{}); err != nil {
			t.Fatalf("initial run failed: %v", err)
		}
		origGatewaySecret := hydra.clients["blade-rpc-gateway"].ClientSecret
		prevPatches := hydra.patchCalls

		// 模拟 Nacos 返回 HTTP 200 但业务错误码 code=10001（如访问拒绝），绝不能误判为缺失并触发密钥轮换。
		nacos.mu.Lock()
		nacos.failGetDataID = "gateway-rpc-credential.json"
		nacos.failGetCode = 10001
		nacos.mu.Unlock()

		optsDifferentSeed := opts
		optsDifferentSeed.SecretSeed = "another-seed-that-must-not-be-applied-on-error-9999"
		err := runBootstrap(context.Background(), optsDifferentSeed, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "code=10001") {
			t.Fatalf("expected non-zero Nacos error code failure, got %v", err)
		}
		if hydra.patchCalls != prevPatches || hydra.clients["blade-rpc-gateway"].ClientSecret != origGatewaySecret {
			t.Fatalf("Nacos API error must not mutate or rotate live Hydra client secret")
		}
	})

	t.Run("ignores_http_proxy_and_rejects_invalid_group", func(t *testing.T) {
		hydra := newMockHydraServer(t)
		nacos := newMockNacosServer(t)
		bootstrapFile := writeTestBootstrapYAML(t, pkgconfig.ProfileDev, "dev", nacos.server.URL)

		proxyHit := false
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxyHit = true
			http.Error(w, "proxy forbidden", http.StatusBadGateway)
		}))
		t.Cleanup(proxy.Close)
		t.Setenv("HTTP_PROXY", proxy.URL)
		t.Setenv("HTTPS_PROXY", proxy.URL)
		t.Setenv("NO_PROXY", "")

		// 非法分组名直接 Fail-Fast 拒绝
		badGroupErr := runBootstrap(context.Background(), bootstrapOptions{
			BootstrapPath: bootstrapFile,
			PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
			HydraAdminURL: hydra.server.URL,
			Issuer:        "http://127.0.0.1:4444/",
			Group:         "INVALID GROUP!",
			SecretSeed:    seed,
		}, &bytes.Buffer{})
		if badGroupErr == nil {
			t.Fatalf("expected invalid group name to fail")
		}

		// 正常执行时完全忽略环境变量代理
		if err := runBootstrap(context.Background(), bootstrapOptions{
			BootstrapPath: bootstrapFile,
			PoliciesPath:  filepath.Join("..", "deploy", "rpc", "policies.json"),
			HydraAdminURL: hydra.server.URL,
			Issuer:        "http://127.0.0.1:4444/",
			Group:         "BLADE_RPC",
			SecretSeed:    seed,
		}, &bytes.Buffer{}); err != nil {
			t.Fatalf("bootstrap should succeed without using HTTP_PROXY: %v", err)
		}
		if proxyHit {
			t.Fatalf("rpc-bootstrap must not route Hydra/Nacos requests through HTTP_PROXY")
		}
	})
}
