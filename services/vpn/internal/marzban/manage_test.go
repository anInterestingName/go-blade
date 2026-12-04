package marzban

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
)

func panelUser(w http.ResponseWriter, username, state, note string, quota any, nextPlan any, includePlan bool, expires ...int64) {
	user := map[string]any{
		"username": username, "status": state, "created_at": "2026-11-20T01:02:03.123456",
		"data_limit": quota, "expire": nil, "used_traffic": 10,
		"note": note, "admin": map[string]string{"username": "fixture"},
		"proxies":  map[string]any{"vless": map[string]string{"id": "masked-fixture"}},
		"inbounds": map[string][]string{"vless": {"test"}},
	}
	if len(expires) > 0 {
		user["expire"] = expires[0]
	}
	if includePlan {
		user["next_plan"] = nextPlan
	}
	_ = json.NewEncoder(w).Encode(user)
}

// TestVPNManagedChanges 验证限定 PUT 字段、拒绝有计划及不明确数据，并正确识别上游状态变化。
func TestVPNManagedChanges(t *testing.T) {
	const version = testRemoteVersion
	var writes atomic.Int32
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			emitToken(w, "admin", 0)
			return
		}
		switch r.Method {
		case http.MethodGet:
			switch r.URL.Path {
			case "/api/user/planned":
				panelUser(w, "planned", "active", "", nil, map[string]int64{"data_limit": 100}, true)
			case "/api/user/unknown":
				panelUser(w, "unknown", "active", "", nil, nil, false)
			case "/api/user/limited":
				panelUser(w, "limited", "limited", "", 4, nil, true)
			case "/api/user/expired":
				panelUser(w, "expired", "expired", "", 40, nil, true)
			case "/api/user/valid":
				panelUser(w, "valid", "limited", "", 4, nil, true)
			case "/api/user/stopme":
				panelUser(w, "stopme", "active", "", nil, nil, true)
			case "/api/user/resume":
				panelUser(w, "resume", "disabled", "", nil, nil, true)
			case "/api/user/unexpire":
				panelUser(w, "unexpire", "expired", "", 4, nil, true, 1)
			case "/api/user/lagged":
				panelUser(w, "lagged", "active", "", nil, nil, true, 1)
			default:
				http.NotFound(w, r)
			}
		case http.MethodPut:
			writes.Add(1)
			var body map[string]json.RawMessage
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 1 {
				t.Error("PUT 必须只包含要改动的字段")
			}
			switch r.URL.Path {
			case "/api/user/valid":
				if string(body["data_limit"]) != "0" {
					t.Error("应发送明确的零值配额")
				}
				// 后台可同时把账号改为过期，配额核实只比较目标字段。
				panelUser(w, "valid", "expired", "", nil, nil, true)
			case "/api/user/stopme":
				if string(body["status"]) != `"disabled"` {
					t.Error("停用状态请求无效")
				}
				panelUser(w, "stopme", "disabled", "", nil, nil, true)
			case "/api/user/resume":
				if string(body["status"]) != `"active"` {
					t.Error("恢复状态请求无效")
				}
				panelUser(w, "resume", "active", "", nil, nil, true)
			case "/api/user/unexpire":
				if string(body["expire"]) != "0" {
					t.Error("取消到期必须发送明确的零值")
				}
				panelUser(w, "unexpire", "active", "", 4, nil, true)
			}
		default:
			t.Error("意外的 HTTP 方法", r.Method)
		}
	})
	zero := int64(0)
	enable := true
	for _, name := range []string{"planned", "unknown"} {
		if _, err := client.ChangeAccount(t.Context(), name, version, AccountChange{QuotaBytes: &zero}); !errors.Is(err, ErrUnsafeChange) {
			t.Fatalf("%s 不应写入: %v", name, err)
		}
	}
	for _, name := range []string{"limited", "expired", "lagged"} {
		if _, err := client.ChangeAccount(t.Context(), name, version, AccountChange{Enabled: &enable}); !errors.Is(err, ErrUnsafeChange) {
			t.Fatalf("%s 不应直接恢复: %v", name, err)
		}
	}
	if _, err := client.ChangeAccount(t.Context(), "valid", "different-fingerprint", AccountChange{QuotaBytes: &zero}); !errors.Is(err, ErrUnsafeChange) {
		t.Fatalf("绑定指纹变化后不应写入: %v", err)
	}
	if writes.Load() != 0 {
		t.Fatal("不安全请求发送了 PUT")
	}
	out, err := client.ChangeAccount(t.Context(), "valid", version, AccountChange{QuotaBytes: &zero})
	if err != nil || out.Status != "expired" || out.QuotaBytes != nil || writes.Load() != 1 {
		t.Fatalf("零值配额或独立状态未正确核实: %v %v", out, err)
	}
	disable := false
	for _, tc := range []struct {
		name   string
		change AccountChange
	}{
		{"stopme", AccountChange{Enabled: &disable}},
		{"resume", AccountChange{Enabled: &enable}},
		{"unexpire", AccountChange{ExpiresAt: &zero}},
	} {
		if out, err := client.ChangeAccount(t.Context(), tc.name, version, tc.change); err != nil || !tc.change.Matches(out) {
			t.Fatalf("%s 没有完成变更: %v %v", tc.name, out, err)
		}
	}
	if writes.Load() != 4 {
		t.Fatalf("面板写调用次数错误: %d", writes.Load())
	}
}

// TestVPNManagedCreateReadback 验证 409 和 503 不会重试写入，回读须匹配稳定标记。
func TestVPNManagedCreateReadback(t *testing.T) {
	var attempts atomic.Int32
	const marker = "fixture-operation-marker"
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/admin/token":
			emitToken(w, "admin", 0)
		case r.Method == http.MethodPost && r.URL.Path == "/api/user":
			var body struct {
				Username string                     `json:"username"`
				Note     string                     `json:"note"`
				Proxies  map[string]json.RawMessage `json:"proxies"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Username != "fixture_created" ||
				body.Note != marker || len(body.Proxies) != 1 || string(body.Proxies["vless"]) != "{}" {
				t.Error("创建请求未保持稳定用户名、标记和部署协议")
			}
			if attempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
			} else {
				w.WriteHeader(http.StatusConflict)
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/fixture_created":
			panelUser(w, "fixture_created", "active", marker, nil, nil, true)
		default:
			t.Error("意外的面板请求", r.Method, r.URL.Path)
			fmt.Fprint(w, "{}")
		}
	})
	zero := int64(0)
	change := AccountChange{QuotaBytes: &zero, ExpiresAt: &zero}
	if _, err := client.CreateAccount(t.Context(), "fixture_created", marker, "vless", change); !errors.Is(err, ErrUnavailable) || attempts.Load() != 1 {
		t.Fatalf("失败未被保留为可回查结果: %v", err)
	}
	if _, err := client.CreateAccount(t.Context(), "fixture_created", marker, "vless", change); !errors.Is(err, ErrWriteConflict) || attempts.Load() != 2 {
		t.Fatalf("未识别 409: %v", err)
	}
	if _, err := client.FindCreatedAccount(t.Context(), "fixture_created", "foreign-op", "vless", change); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("误认领其他操作的账户: %v", err)
	}
	if _, err := client.FindCreatedAccount(t.Context(), "fixture_created", marker, "vless", change); err != nil {
		t.Fatal(err)
	}
}

// TestVPNSudoPanelAccounts 验证超级管理员可纳管不同管理员的账号，且创建按操作标记核实。
func TestVPNSudoPanelAccounts(t *testing.T) {
	const marker = "sudo-fixture-operation-marker"
	var writes atomic.Int32
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			emitToken(w, "sudo", 0)
			return
		}
		if r.Header.Get("Authorization") == "" {
			t.Error("缺少面板管理员令牌")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/system":
			fmt.Fprint(w, `{"version":"0.8.4"}`)
		case "/api/users":
			if r.URL.Query().Has("admin") {
				t.Error("认领候选误按面板管理员筛选")
			}
			fmt.Fprint(w, `{"total":2,"users":[{"username":"legacy_user","admin":{"username":"previous-admin"}},{"username":"unassigned","admin":null}]}`)
		case "/api/user/legacy_user":
			state := "active"
			if r.Method == http.MethodPut {
				writes.Add(1)
				state = "disabled"
			}
			fmt.Fprintf(w, `{"username":"legacy_user","status":%q,"created_at":%q,"used_traffic":0,"next_plan":null,"admin":{"username":"previous-admin"}}`, state, testRemoteVersion)
		case "/api/user", "/api/user/managed_user":
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusCreated)
			}
			fmt.Fprintf(w, `{"username":"managed_user","status":"active","created_at":%q,"used_traffic":0,"proxies":{"vless":{"id":"fixture"}},"note":%q,"admin":null}`, testRemoteVersion, marker)
		case "/api/user/no_marker":
			panelUser(w, "no_marker", "active", "", nil, nil, true)
		default:
			t.Error("意外的面板请求", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	})
	if version, err := client.Version(t.Context()); err != nil || version != "0.8.4" {
		t.Fatalf("超级管理员无法探测面板: %q %v", version, err)
	}
	names, _, err := client.SearchUsernames(t.Context(), "", 0)
	if err != nil || len(names) != 2 || names[0] != "legacy_user" || names[1] != "unassigned" {
		t.Fatalf("超级管理员无法获取存量账号: %v %v", names, err)
	}
	disable := false
	if _, err := client.ChangeAccount(t.Context(), "legacy_user", "wrong-version", AccountChange{Enabled: &disable}); !errors.Is(err, ErrUnsafeChange) {
		t.Fatalf("绑定指纹变化后应拒绝变更: %v", err)
	}
	if result, err := client.ChangeAccount(t.Context(), "legacy_user", testRemoteVersion, AccountChange{Enabled: &disable}); err != nil || result.Status != "disabled" || writes.Load() != 1 {
		t.Fatalf("已绑定账号的变更未完成: %v %v", result, err)
	}
	if _, err := client.CreateAccount(t.Context(), "managed_user", marker, "vless", AccountChange{}); err != nil {
		t.Fatalf("无面板管理员归属的创建响应应可核实: %v", err)
	}
	if _, err := client.FindCreatedAccount(t.Context(), "managed_user", marker, "vless", AccountChange{}); err != nil {
		t.Fatalf("无面板管理员归属的创建回读应可核实: %v", err)
	}
	if _, err := client.FindCreatedAccount(t.Context(), "managed_user", "foreign-marker", "vless", AccountChange{}); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("错误标记应拒绝认领: %v", err)
	}
	if _, err := client.FindCreatedAccount(t.Context(), "no_marker", "", "vless", AccountChange{}); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("空标记应拒绝认领: %v", err)
	}
}
