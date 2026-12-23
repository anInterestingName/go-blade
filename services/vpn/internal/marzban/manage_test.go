package marzban

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func panelUser(w http.ResponseWriter, username, state, note string, quota any, nextPlan any, includePlan bool, expires ...int64) {
	user := map[string]any{
		"username": username, "status": state, "created_at": "2026-11-20T01:02:03.123456",
		"data_limit": quota, "expire": nil, "used_traffic": 10, "lifetime_used_traffic": 10,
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

// TestAccountChangeMatchesInboundSet 验证确认交付需要精确匹配完整入站集合。
func TestAccountChangeMatchesInboundSet(t *testing.T) {
	change := AccountChange{Inbounds: map[string][]string{"vless": {"香港", "美国"}}}
	for _, tc := range []struct {
		name string
		got  map[string][]string
		want bool
	}{
		{name: "顺序可变", got: map[string][]string{"vless": {"美国", "香港"}}, want: true},
		{name: "漏掉标签", got: map[string][]string{"vless": {"香港"}}},
		{name: "额外标签", got: map[string][]string{"vless": {"美国", "香港", "美国 AI"}}},
		{name: "额外协议", got: map[string][]string{"vless": {"美国", "香港"}, "vmess": {"香港"}}},
		{name: "重复标签", got: map[string][]string{"vless": {"香港", "香港"}}},
		{name: "面板省略字段"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if change.Matches(AccountSnapshot{Inbounds: tc.got}) != tc.want {
				t.Fatalf("入站匹配结果应为 %t", tc.want)
			}
		})
	}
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
			case "/api/user/reactivate_expired":
				past := time.Now().Add(-time.Hour).Unix()
				fmt.Fprintf(w, `{"username":"reactivate_expired","status":"disabled","created_at":%q,"used_traffic":10,"lifetime_used_traffic":10,"data_limit":10,"expire":%d,"next_plan":null}`, version, past)
			case "/api/user/disabled_past":
				past := time.Now().Add(-time.Hour).Unix()
				fmt.Fprintf(w, `{"username":"disabled_past","status":"disabled","created_at":%q,"used_traffic":0,"lifetime_used_traffic":0,"data_limit":100,"expire":%d,"next_plan":null}`, version, past)
			case "/api/user/disabled_over":
				future := time.Now().Add(time.Hour).Unix()
				fmt.Fprintf(w, `{"username":"disabled_over","status":"disabled","created_at":%q,"used_traffic":100,"lifetime_used_traffic":100,"data_limit":100,"expire":%d,"next_plan":null}`, version, future)
			case "/api/user/unexpire":
				panelUser(w, "unexpire", "expired", "", 4, nil, true, 1)
			case "/api/user/lagged":
				panelUser(w, "lagged", "active", "", nil, nil, true, 1)
			case "/api/user/expired_state":
				past := time.Now().Add(-time.Hour).Unix()
				fmt.Fprintf(w, `{"username":"expired_state","status":"expired","created_at":%q,"used_traffic":10,"lifetime_used_traffic":10,"data_limit":40,"expire":%d,"next_plan":null}`, version, past)
			case "/api/user/limited_state":
				fmt.Fprintf(w, `{"username":"limited_state","status":"limited","created_at":%q,"used_traffic":10,"lifetime_used_traffic":10,"data_limit":4,"expire":null,"next_plan":null}`, version)
			case "/api/user/on_hold_state":
				fmt.Fprintf(w, `{"username":"on_hold_state","status":"on_hold","created_at":%q,"used_traffic":0,"lifetime_used_traffic":0,"data_limit":40,"expire":null,"next_plan":null}`, version)
			default:
				http.NotFound(w, r)
			}
		case http.MethodPut:
			writes.Add(1)
			var body map[string]json.RawMessage
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error("PUT 请求体 JSON 无效")
			}
			switch r.URL.Path {
			case "/api/user/valid":
				if len(body) != 1 || string(body["data_limit"]) != "0" {
					t.Error("应发送明确的零值配额")
				}
				// 后台可同时把账号改为过期，配额核实只比较目标字段。
				panelUser(w, "valid", "expired", "", nil, nil, true)
			case "/api/user/stopme":
				if len(body) != 1 || string(body["status"]) != `"disabled"` {
					t.Error("停用状态请求无效")
				}
				panelUser(w, "stopme", "disabled", "", nil, nil, true)
			case "/api/user/resume":
				if len(body) != 1 || string(body["status"]) != `"active"` {
					t.Error("恢复状态请求无效")
				}
				panelUser(w, "resume", "active", "", nil, nil, true)
			case "/api/user/reactivate_expired":
				if string(body["status"]) != `"active"` {
					t.Error("过期后复购激活必须携带 status=active")
				}
				var quota int64
				var exp int64
				_ = json.Unmarshal(body["data_limit"], &quota)
				_ = json.Unmarshal(body["expire"], &exp)
				fmt.Fprintf(w, `{"username":"reactivate_expired","status":"active","created_at":%q,"used_traffic":10,"lifetime_used_traffic":10,"data_limit":%d,"expire":%d,"reset_strategy":"no_reset","data_limit_reset_strategy":"no_reset","next_plan":null}`, version, quota, exp)
			case "/api/user/expired_state":
				if string(body["status"]) != `"active"` {
					t.Error("expired 状态联合激活必须携带 status=active")
				}
				var exp int64
				_ = json.Unmarshal(body["expire"], &exp)
				fmt.Fprintf(w, `{"username":"expired_state","status":"active","created_at":%q,"used_traffic":10,"lifetime_used_traffic":10,"data_limit":40,"expire":%d,"reset_strategy":"no_reset","data_limit_reset_strategy":"no_reset","next_plan":null}`, version, exp)
			case "/api/user/limited_state":
				if string(body["status"]) != `"active"` {
					t.Error("limited 状态联合激活必须携带 status=active")
				}
				var quota int64
				_ = json.Unmarshal(body["data_limit"], &quota)
				fmt.Fprintf(w, `{"username":"limited_state","status":"active","created_at":%q,"used_traffic":10,"lifetime_used_traffic":10,"data_limit":%d,"expire":null,"reset_strategy":"no_reset","data_limit_reset_strategy":"no_reset","next_plan":null}`, version, quota)
			case "/api/user/expired_state_get":
				// unused
			case "/api/user/unexpire":
				if len(body) != 1 || string(body["expire"]) != "0" {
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
	for _, name := range []string{"limited", "expired", "lagged", "disabled_past", "disabled_over"} {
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
	newQuota := int64(2048)
	future := time.Now().Add(24 * time.Hour).Unix()
	reactivate := AccountChange{Enabled: &enable, QuotaBytes: &newQuota, ExpiresAt: &future, DisableAutomaticReset: true}
	if out, err := client.ChangeAccount(t.Context(), "reactivate_expired", version, reactivate); err != nil || out.Status != "active" || !reactivate.Matches(out) {
		t.Fatalf("携带新周期与充足配额时应将 disabled 过期/超流量账户恢复为 active: %+v %v", out, err)
	}
	if out, err := client.ChangeAccount(t.Context(), "expired_state", version, AccountChange{Enabled: &enable, ExpiresAt: &future}); err != nil || out.Status != "active" {
		t.Fatalf("expired 状态携带新到期时间应恢复为 active: %+v %v", out, err)
	}
	if out, err := client.ChangeAccount(t.Context(), "limited_state", version, AccountChange{Enabled: &enable, QuotaBytes: &newQuota}); err != nil || out.Status != "active" {
		t.Fatalf("limited 状态携带新配额应恢复为 active: %+v %v", out, err)
	}
	if _, err := client.ChangeAccount(t.Context(), "on_hold_state", version, AccountChange{Enabled: &enable, QuotaBytes: &newQuota, ExpiresAt: &future}); !errors.Is(err, ErrUnsafeChange) {
		t.Fatalf("on_hold 状态应继续严拒恢复: %v", err)
	}
	if writes.Load() != 7 {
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
			fmt.Fprintf(w, `{"username":"legacy_user","status":%q,"created_at":%q,"used_traffic":0,"lifetime_used_traffic":0,"next_plan":null,"admin":{"username":"previous-admin"}}`, state, testRemoteVersion)
		case "/api/user", "/api/user/managed_user":
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusCreated)
			}
			fmt.Fprintf(w, `{"username":"managed_user","status":"active","created_at":%q,"used_traffic":0,"lifetime_used_traffic":0,"proxies":{"vless":{"id":"fixture"}},"note":%q,"admin":null}`, testRemoteVersion, marker)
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

// TestWriteAccountUnauthorizedInvalidatesTokenAndMarksNotSent 验证写请求遇 401 时失效缓存令牌并标记未发送可重试。
func TestWriteAccountUnauthorizedInvalidatesTokenAndMarksNotSent(t *testing.T) {
	const marker = "retry-marker"
	var logins, puts, posts atomic.Int32
	var rejectAuth atomic.Bool
	rejectAuth.Store(true)
	now := time.Unix(1700000000, 0)

	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			n := logins.Add(1)
			emitToken(w, "admin", now.Add(time.Duration(n)*5*time.Minute).Unix())
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/narrow_win":
			panelUser(w, "narrow_win", "active", "", nil, nil, true)
		case r.Method == http.MethodPut && r.URL.Path == "/api/user/narrow_win":
			puts.Add(1)
			if rejectAuth.Load() {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			panelUser(w, "narrow_win", "disabled", "", nil, nil, true)
		case r.Method == http.MethodPost && r.URL.Path == "/api/user":
			posts.Add(1)
			if rejectAuth.Load() {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusCreated)
			panelUser(w, "created_retry", "active", marker, nil, nil, true)
		case r.Method == http.MethodPost && r.URL.Path == "/api/user_forbidden":
			w.WriteHeader(http.StatusForbidden)
		default:
			t.Errorf("意外请求: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	})
	client.now = func() time.Time { return now }

	// 1. GET 成功但紧随其后的 PUT 遇到 401：应失效令牌并同时包含 ErrWriteRejected 与 ErrWriteNotSent。
	disable := false
	_, err := client.ChangeAccount(t.Context(), "narrow_win", testRemoteVersion, AccountChange{Enabled: &disable})
	if !errors.Is(err, ErrWriteRejected) || !errors.Is(err, ErrWriteNotSent) {
		t.Fatalf("PUT 401 应返回 ErrWriteRejected + ErrWriteNotSent，实际: %v", err)
	}
	if puts.Load() != 1 || logins.Load() != 1 {
		t.Fatalf("预期 puts=1 logins=1，实际 puts=%d logins=%d", puts.Load(), logins.Load())
	}

	// 2. 令牌已失效且仍在登录冷却期内：CreateAccount 不会拿旧令牌发 POST，仍返回 ErrWriteNotSent。
	_, err = client.CreateAccount(t.Context(), "created_retry", marker, "vless", AccountChange{})
	if !errors.Is(err, ErrWriteRejected) || !errors.Is(err, ErrWriteNotSent) {
		t.Fatalf("冷却期内未重登应返回 ErrWriteRejected + ErrWriteNotSent，实际: %v", err)
	}
	if posts.Load() != 0 {
		t.Fatalf("旧令牌未清缓存导致继续发送了 POST: posts=%d", posts.Load())
	}

	// 3. 冷却期过后重新登录获取新令牌，PUT 与 POST 均应恢复成功。
	now = now.Add(loginInterval + time.Second)
	rejectAuth.Store(false)
	out, err := client.ChangeAccount(t.Context(), "narrow_win", testRemoteVersion, AccountChange{Enabled: &disable})
	if err != nil || out.Status != "disabled" {
		t.Fatalf("刷新令牌后 ChangeAccount 重试失败: %v %v", out, err)
	}
	if logins.Load() != 2 || puts.Load() != 2 {
		t.Fatalf("预期刷新后 logins=2 puts=2，实际 logins=%d puts=%d", logins.Load(), puts.Load())
	}

	// 4. 冷却期后再遇 CreateAccount 401 同样清缓存并可重试成功。
	now = now.Add(loginInterval + time.Second)
	rejectAuth.Store(true)
	_, err = client.CreateAccount(t.Context(), "created_retry", marker, "vless", AccountChange{})
	if !errors.Is(err, ErrWriteRejected) || !errors.Is(err, ErrWriteNotSent) {
		t.Fatalf("POST 401 应返回 ErrWriteRejected + ErrWriteNotSent，实际: %v", err)
	}
	now = now.Add(loginInterval + time.Second)
	rejectAuth.Store(false)
	created, err := client.CreateAccount(t.Context(), "created_retry", marker, "vless", AccountChange{})
	if err != nil || created.Username != "created_retry" {
		t.Fatalf("刷新令牌后 CreateAccount 重试失败: %v %v", created, err)
	}

	// 5. 403/400 等非 401 拒绝仍仅返回 ErrWriteRejected（不包含 ErrWriteNotSent），且不失效令牌。
	if _, err := client.writeAccount(t.Context(), http.MethodPost, "/api/user_forbidden", "/api/user", map[string]string{}); !errors.Is(err, ErrWriteRejected) || errors.Is(err, ErrWriteNotSent) {
		t.Fatalf("403 应保持永久拒绝而不标记未发送，实际: %v", err)
	}
	if client.token == nil {
		t.Fatal("403 不应清空已缓存的管理员令牌")
	}
}

// TestVPNResetAccountUsage 验证 ResetAccountUsage 前置安全校验与 POST /reset 解析。
func TestVPNResetAccountUsage(t *testing.T) {
	var resets atomic.Int32
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			emitToken(w, "admin", 0)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/onhold":
			panelUser(w, "onhold", "on_hold", "", nil, nil, true)
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/planned":
			panelUser(w, "planned", "active", "", nil, map[string]int64{"data_limit": 100}, true)
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/resetme":
			fmt.Fprintf(w, `{"username":"resetme","status":"limited","created_at":%q,"used_traffic":90,"lifetime_used_traffic":150,"data_limit":90,"expire":1800000000,"next_plan":null}`, testRemoteVersion)
		case r.Method == http.MethodPost && r.URL.Path == "/api/user/resetme/reset":
			resets.Add(1)
			fmt.Fprintf(w, `{"username":"resetme","status":"active","created_at":%q,"used_traffic":0,"lifetime_used_traffic":150,"data_limit":90,"expire":1800000000,"next_plan":null}`, testRemoteVersion)
		default:
			http.NotFound(w, r)
		}
	})
	if _, err := client.ResetAccountUsage(t.Context(), "onhold", testRemoteVersion); !errors.Is(err, ErrUnsafeChange) {
		t.Fatalf("on_hold 账户应拒绝重置: %v", err)
	}
	if _, err := client.ResetAccountUsage(t.Context(), "planned", testRemoteVersion); !errors.Is(err, ErrUnsafeChange) {
		t.Fatalf("含 next_plan 账户应拒绝重置: %v", err)
	}
	if _, err := client.ResetAccountUsage(t.Context(), "resetme", "2020-01-01T00:00:00Z"); !errors.Is(err, ErrUnsafeChange) {
		t.Fatalf("created_at 不一致应拒绝重置: %v", err)
	}
	if resets.Load() != 0 {
		t.Fatalf("前置校验失败不得调用 /reset: %d", resets.Load())
	}
	snap, err := client.ResetAccountUsage(t.Context(), "resetme", testRemoteVersion)
	if err != nil || resets.Load() != 1 || snap.UsedBytes == nil || *snap.UsedBytes != 0 ||
		snap.LifetimeUsedBytes == nil || *snap.LifetimeUsedBytes != 150 || snap.Status != "active" {
		t.Fatalf("ResetAccountUsage 结果异常: %+v %v", snap, err)
	}
}

// TestVPNRevokeSubscription 验证 RevokeSubscription 核验 created_at 与 next_plan==null 并调用 revoke_sub。
func TestVPNRevokeSubscription(t *testing.T) {
	var revokes atomic.Int32
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			emitToken(w, "admin", 0)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/planned":
			panelUser(w, "planned", "active", "", nil, map[string]int64{"data_limit": 100}, true)
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/revokeme":
			fmt.Fprintf(w, `{"username":"revokeme","status":"active","created_at":%q,"used_traffic":12,"lifetime_used_traffic":12,"data_limit":100,"expire":1800000000,"next_plan":null,"subscription_url":"https://panel.example.com/sub/secret-old"}`, testRemoteVersion)
		case r.Method == http.MethodPost && r.URL.Path == "/api/user/revokeme/revoke_sub":
			revokes.Add(1)
			fmt.Fprintf(w, `{"username":"revokeme","status":"active","created_at":%q,"used_traffic":12,"lifetime_used_traffic":12,"data_limit":100,"expire":1800000000,"next_plan":null,"subscription_url":"https://panel.example.com/sub/secret-new"}`, testRemoteVersion)
		default:
			http.NotFound(w, r)
		}
	})

	if _, err := client.RevokeSubscription(t.Context(), "planned", testRemoteVersion); !errors.Is(err, ErrUnsafeChange) {
		t.Fatalf("存在 next_plan 时应拒绝吊销: %v", err)
	}
	if _, err := client.RevokeSubscription(t.Context(), "revokeme", "2020-01-01T00:00:00Z"); !errors.Is(err, ErrRemoteIdentityMismatch) {
		t.Fatalf("created_at 不一致应返回 ErrRemoteIdentityMismatch: %v", err)
	}
	if _, err := client.RevokeSubscription(t.Context(), "missing", testRemoteVersion); !errors.Is(err, ErrNotFound) {
		t.Fatalf("远端缺失应包含 ErrNotFound: %v", err)
	}
	if revokes.Load() != 0 {
		t.Fatalf("校验失败时不得发送 revoke_sub: %d", revokes.Load())
	}

	snap, err := client.RevokeSubscription(t.Context(), "revokeme", testRemoteVersion)
	if err != nil || revokes.Load() != 1 || snap.Username != "revokeme" || snap.Status != "active" {
		t.Fatalf("RevokeSubscription 结果异常: %+v %v", snap, err)
	}
}

// TestVPNDeleteAccount 验证 DeleteAccount 对 404 幂等成功、created_at 不一致严禁发送 DELETE 并返回 ErrRemoteIdentityMismatch。
func TestVPNDeleteAccount(t *testing.T) {
	var deletes atomic.Int32
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			emitToken(w, "admin", 0)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/rebuilt":
			panelUser(w, "rebuilt", "active", "", nil, nil, true)
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/deleteme":
			panelUser(w, "deleteme", "disabled", "", nil, nil, true)
		case r.Method == http.MethodDelete && r.URL.Path == "/api/user/deleteme":
			deletes.Add(1)
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, `{}`)
		case r.Method == http.MethodDelete && r.URL.Path == "/api/user/rebuilt":
			deletes.Add(1)
			t.Fatal("created_at 不一致时严禁向面板发送 DELETE")
		default:
			http.NotFound(w, r)
		}
	})

	// 1. 远端 404 视为已删除并幂等返回成功
	if outcome, err := client.DeleteAccountOutcome(t.Context(), "ghost_404", testRemoteVersion); err != nil || outcome != "not_found" {
		t.Fatalf("远端 404 应幂等返回 not_found 且无错误: outcome=%q err=%v", outcome, err)
	}
	if err := client.DeleteAccount(t.Context(), "ghost_404", testRemoteVersion); err != nil {
		t.Fatalf("DeleteAccount 404 应幂等成功: %v", err)
	}

	// 2. created_at 不一致返回 ErrRemoteIdentityMismatch，严禁发送 DELETE
	if outcome, err := client.DeleteAccountOutcome(t.Context(), "rebuilt", "2020-01-01T00:00:00Z"); !errors.Is(err, ErrRemoteIdentityMismatch) || outcome != "identity_mismatch_skipped" {
		t.Fatalf("created_at 不一致应返回 ErrRemoteIdentityMismatch: outcome=%q err=%v", outcome, err)
	}
	if deletes.Load() != 0 {
		t.Fatalf("身份不一致不得发送 DELETE: %d", deletes.Load())
	}

	// 3. 身份一致正常删除
	if outcome, err := client.DeleteAccountOutcome(t.Context(), "deleteme", testRemoteVersion); err != nil || outcome != "deleted" || deletes.Load() != 1 {
		t.Fatalf("DeleteAccount 正常删除失败: outcome=%q err=%v deletes=%d", outcome, err, deletes.Load())
	}

	// 4. DeleteAccountOutcome 遇 401 失效令牌后重试一次成功；若第二次仍 401 则返回 ErrWriteRejected+ErrWriteNotSent
	var retryLogins, retryDeletes atomic.Int32
	var forceAlways401 atomic.Bool
	now := time.Unix(1700000000, 0)
	retryClient := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/admin/token" {
			n := retryLogins.Add(1)
			emitToken(w, "admin", now.Add(time.Duration(n)*5*time.Minute).Unix())
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/user/deleteme_401":
			panelUser(w, "deleteme_401", "active", "", nil, nil, true)
		case r.Method == http.MethodDelete && r.URL.Path == "/api/user/deleteme_401":
			n := retryDeletes.Add(1)
			if forceAlways401.Load() || n == 1 {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	})
	retryClient.now = func() time.Time {
		now = now.Add(loginInterval + time.Second)
		return now
	}
	if outcome, err := retryClient.DeleteAccountOutcome(t.Context(), "deleteme_401", testRemoteVersion); err != nil || outcome != "deleted" || retryDeletes.Load() != 2 || retryLogins.Load() != 2 {
		t.Fatalf("DeleteAccountOutcome 401 刷新令牌后应重试成功: outcome=%q err=%v deletes=%d logins=%d", outcome, err, retryDeletes.Load(), retryLogins.Load())
	}

	forceAlways401.Store(true)
	retryDeletes.Store(0)
	if _, err := retryClient.DeleteAccountOutcome(t.Context(), "deleteme_401", testRemoteVersion); !errors.Is(err, ErrWriteRejected) || !errors.Is(err, ErrWriteNotSent) || retryDeletes.Load() != 2 {
		t.Fatalf("连续两次 401 应返回 ErrWriteRejected+ErrWriteNotSent: err=%v deletes=%d", err, retryDeletes.Load())
	}
}
