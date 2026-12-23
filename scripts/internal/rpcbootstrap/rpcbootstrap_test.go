package rpcbootstrap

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
	"errors"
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
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/nacosv3"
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
	forceCASConflict   bool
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
				casMD5 := r.Header.Get("casMd5")
				if casMD5 == "" {
					casMD5 = r.FormValue("casMd5")
				}
				m.mu.Lock()
				if m.failPublishOnceKey != "" && m.failPublishOnceKey == key {
					m.failPublishOnceKey = ""
					m.mu.Unlock()
					http.Error(w, "injected transient publish failure", http.StatusInternalServerError)
					return
				}
				if m.forceCASConflict {
					m.mu.Unlock()
					w.WriteHeader(http.StatusInternalServerError)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code":    nacosv3.CodeResourceConflict,
						"message": "Cas publish fail, server md5 may have changed.",
						"data":    nil,
					})
					return
				}
				if prev, exists := m.configs[key]; exists && casMD5 != "" {
					sum := md5.Sum([]byte(prev))
					if hex.EncodeToString(sum[:]) != casMD5 {
						m.mu.Unlock()
						w.WriteHeader(http.StatusInternalServerError)
						_ = json.NewEncoder(w).Encode(map[string]any{
							"code":    nacosv3.CodeResourceConflict,
							"message": "Cas publish fail, server md5 may have changed.",
							"data":    nil,
						})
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

func repoPoliciesPath() string {
	return filepath.Join("..", "..", "..", "deploy", "rpc", "policies.json")
}

func TestDeriveServicesFromPolicies_RealPoliciesAndPureBoundaries(t *testing.T) {
	policies, err := loadPoliciesFile(repoPoliciesPath())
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

	// MSG-BE-04 后 resource 可通过 DispatchEvent 调用 service-desk，不再是纯接收方。
	res := byName["resource"]
	if !res.IsCaller || !res.ServesRPC || res.ClientID != "blade-rpc-resource" {
		t.Fatalf("unexpected resource spec: %+v", res)
	}
	if !slices.Equal(res.Audiences, []string{"service-desk"}) {
		t.Fatalf("resource audiences = %v, want [service-desk]", res.Audiences)
	}
	if !slices.Contains(res.Scopes, "blade.rpc.desk.notif-dispatch") {
		t.Fatalf("resource scopes missing blade.rpc.desk.notif-dispatch: %v", res.Scopes)
	}
	if _, exists := clients["resource"]; !exists {
		t.Fatalf("caller resource must appear in Clients map")
	}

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

	synthetic := []contract.PolicyRule{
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
	rawPolicies, err := os.ReadFile(repoPoliciesPath())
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

	if err := runBootstrap(context.Background(), opts, &out1); err != nil {
		t.Fatalf("first runBootstrap failed: %v", err)
	}
	if hydra.createCalls != 8 {
		t.Fatalf("expected 8 caller clients created, got %d", hydra.createCalls)
	}
	if _, exists := hydra.clients["blade-rpc-resource"]; !exists {
		t.Fatalf("caller resource must be created in Hydra")
	}
	if nacos.publishCalls != 9 {
		t.Fatalf("expected 9 Nacos configs published (1 shared + 8 services), got %d", nacos.publishCalls)
	}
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
	resRaw := nacos.configs["dev|BLADE_RPC|resource-rpc-credential.json"]
	var resCred rpcCredentialPayload
	if err := json.Unmarshal([]byte(resRaw), &resCred); err != nil {
		t.Fatalf("unmarshal resource credential: %v", err)
	}
	if resCred.ClientSecret == "" || resCred.Certificate != "" || resCred.PrivateKey != "" {
		t.Fatalf("unexpected resource dev credential: %+v", resCred)
	}

	prevCreates, prevPatches, prevPubs := hydra.createCalls, hydra.patchCalls, nacos.publishCalls
	var out2 bytes.Buffer
	if err := runBootstrap(context.Background(), opts, &out2); err != nil {
		t.Fatalf("second idempotent runBootstrap failed: %v", err)
	}
	if hydra.createCalls != prevCreates || hydra.patchCalls != prevPatches || nacos.publishCalls != prevPubs {
		t.Fatalf("second run should be strictly idempotent: creates=%d->%d patches=%d->%d pubs=%d->%d",
			prevCreates, hydra.createCalls, prevPatches, hydra.patchCalls, prevPubs, nacos.publishCalls)
	}

	var rules []contract.PolicyRule
	if err := json.Unmarshal(rawPolicies, &rules); err != nil {
		t.Fatalf("unmarshal policies: %v", err)
	}
	rules = append(rules, contract.PolicyRule{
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
				PoliciesPath:  repoPoliciesPath(),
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
				PoliciesPath:  repoPoliciesPath(),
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
				PoliciesPath:  repoPoliciesPath(),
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
			if err := os.WriteFile(filepath.Join(pkiDir, "service-vpn.pem"), aiCert, 0o600); err != nil {
				t.Fatalf("overwrite vpn cert: %v", err)
			}
			if err := os.WriteFile(filepath.Join(pkiDir, "service-vpn-key.pem"), aiKey, 0o600); err != nil {
				t.Fatalf("overwrite vpn key: %v", err)
			}

			err = runBootstrap(context.Background(), bootstrapOptions{
				BootstrapPath: bootstrapFile,
				PoliciesPath:  repoPoliciesPath(),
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
				PoliciesPath:  repoPoliciesPath(),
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
				PoliciesPath:  repoPoliciesPath(),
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
			if strings.Contains(out.String(), "PRIVATE KEY") || strings.Contains(out.String(), seed) {
				t.Fatalf("stdout leaked sensitive material: %s", out.String())
			}
			var gwCred rpcCredentialPayload
			if err := json.Unmarshal([]byte(nacos.configs[profile+"|BLADE_RPC|gateway-rpc-credential.json"]), &gwCred); err != nil {
				t.Fatalf("unmarshal gateway cred: %v", err)
			}
			if gwCred.Certificate != "" || gwCred.PrivateKey != "" || gwCred.ClientSecret == "" {
				t.Fatalf("unexpected gateway prod credential: cert=%t key=%t secret=%t",
					gwCred.Certificate != "", gwCred.PrivateKey != "", gwCred.ClientSecret != "")
			}
			var resCred rpcCredentialPayload
			if err := json.Unmarshal([]byte(nacos.configs[profile+"|BLADE_RPC|resource-rpc-credential.json"]), &resCred); err != nil {
				t.Fatalf("unmarshal resource cred: %v", err)
			}
			if resCred.Certificate == "" || resCred.PrivateKey == "" || resCred.ClientSecret == "" {
				t.Fatalf("unexpected resource prod credential: cert=%t key=%t secret=%t",
					resCred.Certificate != "", resCred.PrivateKey != "", resCred.ClientSecret != "")
			}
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
			PoliciesPath:  repoPoliciesPath(),
			HydraAdminURL: hydra.server.URL,
			Issuer:        "http://127.0.0.1:4444/",
			Tenants:       "000000",
			TokenTTL:      "300s",
			Group:         "BLADE_RPC",
			SecretSeed:    seed,
		}
		if err := runBootstrap(context.Background(), opts, &bytes.Buffer{}); err == nil {
			t.Fatalf("expected injected mid-way Nacos publish failure")
		}
		if len(hydra.clients) != 8 {
			t.Fatalf("expected Hydra clients created before Nacos failure, got %d", len(hydra.clients))
		}
		if _, ok := nacos.configs["dev|BLADE_RPC|desk-rpc-credential.json"]; ok {
			t.Fatalf("desk credential should be absent after injected failure")
		}

		if err := runBootstrap(context.Background(), opts, &bytes.Buffer{}); err != nil {
			t.Fatalf("recovery rerun failed: %v", err)
		}
		for svc, clientID := range map[string]string{
			"ai": "blade-rpc-ai", "auth": "blade-rpc-auth", "commerce": "blade-rpc-commerce",
			"desk": "blade-rpc-desk", "gateway": "blade-rpc-gateway", "resource": "blade-rpc-resource", "system": "blade-rpc-system", "vpn": "blade-rpc-vpn",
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
			PoliciesPath:  repoPoliciesPath(),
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

	t.Run("nacos_cas_conflict_20005_aborts_with_ErrCASConflict", func(t *testing.T) {
		hydra := newMockHydraServer(t)
		nacos := newMockNacosServer(t)
		bootstrapFile := writeTestBootstrapYAML(t, pkgconfig.ProfileDev, "dev", nacos.server.URL)

		opts := bootstrapOptions{
			BootstrapPath: bootstrapFile,
			PoliciesPath:  repoPoliciesPath(),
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
		nacos.mu.Lock()
		nacos.forceCASConflict = true
		nacos.mu.Unlock()

		opts.RotateSecrets = true
		opts.SecretSeed = "rotate-seed-triggers-nacos-cas-conflict-0123456789"
		err := runBootstrap(context.Background(), opts, &bytes.Buffer{})
		if !errors.Is(err, nacosv3.ErrCASConflict) {
			t.Fatalf("expected ErrCASConflict on 20005 CAS mismatch, got %v", err)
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

		badGroupErr := runBootstrap(context.Background(), bootstrapOptions{
			BootstrapPath: bootstrapFile,
			PoliciesPath:  repoPoliciesPath(),
			HydraAdminURL: hydra.server.URL,
			Issuer:        "http://127.0.0.1:4444/",
			Group:         "INVALID GROUP!",
			SecretSeed:    seed,
		}, &bytes.Buffer{})
		if badGroupErr == nil {
			t.Fatalf("expected invalid group name to fail")
		}

		if err := runBootstrap(context.Background(), bootstrapOptions{
			BootstrapPath: bootstrapFile,
			PoliciesPath:  repoPoliciesPath(),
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
