package marzban

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

const testRemoteVersion = "2026-11-20T01:02:03.123456Z"

const testRemoteAccount = `{"username":"fixture_a","status":"active","used_traffic":0,"lifetime_used_traffic":0,"data_limit":null,"expire":0,"created_at":"2026-11-20T01:02:03.123456","subscription_url":"/secret","links":["vless://secret"]}`

// TestVPNAccountReads 验证定向批量查询、空授权、脱敏映射和远端同名重建检查。
func TestVPNAccountReads(t *testing.T) {
	var batch, usages atomic.Int32
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			emitToken(w, "admin", 0)
		case "/api/users":
			batch.Add(1)
			if !reflect.DeepEqual(r.URL.Query()["username"], []string{"fixture_a", "missing"}) || r.URL.Query().Get("limit") != "2" {
				t.Errorf("查询批次越界 %v", r.URL.Query())
			}
			fmt.Fprintf(w, `{"total":500,"users":[%s,{"username":"not_in_local_page"}]}`, testRemoteAccount)
		case "/api/user/fixture_a":
			fmt.Fprint(w, testRemoteAccount)
		case "/api/user/fixture_a/usage":
			usages.Add(1)
			fmt.Fprint(w, `{"username":"fixture_a","usages":[{"node_name":"internal-host","used_traffic":2},{"used_traffic":7}]}`)
		case "/api/user/missing":
			http.NotFound(w, r)
		case "/api/user/moved":
			w.WriteHeader(http.StatusForbidden)
		case "/api/user/broken":
			w.WriteHeader(http.StatusBadGateway)
		default:
			t.Errorf("未预期路径 %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})

	if accounts, err := client.Accounts(t.Context(), nil); err != nil || len(accounts) != 0 || batch.Load() != 0 {
		t.Fatalf("空范围读取面板 %v %v", accounts, err)
	}
	accounts, err := client.Accounts(t.Context(), []string{"fixture_a", "missing"})
	account := accounts["fixture_a"]
	if err != nil || len(accounts) != 1 || account.CreatedAt != testRemoteVersion || account.QuotaBytes != nil ||
		account.ExpiresAt == nil || *account.ExpiresAt != 0 || account.UsedBytes == nil || *account.UsedBytes != 0 {
		t.Fatalf("不符合预期的批量结果 %v %v", accounts, err)
	}
	if _, err := client.Account(t.Context(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("缺失账户 %v", err)
	}
	if _, err := client.Account(t.Context(), "moved"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("面板账号已失去账户访问权 %v", err)
	}
	if _, err := client.Account(t.Context(), "broken"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("面板故障 %v", err)
	}
	if _, err := client.AccountUsage(t.Context(), "fixture_a", "2026-11-19T00:00:00Z"); !errors.Is(err, ErrNotFound) || usages.Load() != 0 {
		t.Fatalf("读取了同名重建账户的用量 %v", err)
	}
	if usage, err := client.AccountUsage(t.Context(), "fixture_a", testRemoteVersion); err != nil || usage != 9 || usages.Load() != 1 {
		t.Fatalf("用量汇总 %d %v", usage, err)
	}
}

// TestSearchUsernames 验证远端分页偏移量按实际行数前进，匹配结果只包含用户名。
func TestSearchUsernames(t *testing.T) {
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			emitToken(w, "admin", 0)
		case "/api/users":
			q := r.URL.Query()
			if r.Method != http.MethodGet || q.Get("search") != "fixture_" || q.Get("limit") != "20" || q.Get("sort") != "username" || q.Has("username") {
				t.Errorf("用户名搜索参数错误: %v", q)
			}
			switch q.Get("offset") {
			case "0":
				fmt.Fprint(w, `{"total":4,"users":[{"username":"Fixture_A","subscription_url":"redacted"},{"username":"different","note":"fixture_"},{"username":"bad/name"}]}`)
			case "3":
				fmt.Fprint(w, `{"total":4,"users":[{"username":"fixture_b"}]}`)
			default:
				fmt.Fprint(w, `{"users":[]}`)
			}
		default:
			http.NotFound(w, r)
		}
	})
	names, next, err := client.SearchUsernames(t.Context(), "fixture_", 0)
	if err != nil || !reflect.DeepEqual(names, []string{"Fixture_A"}) || next == nil || *next != 3 {
		t.Fatalf("首批用户名或偏移量有误: %v %v %v", names, next, err)
	}
	names, next, err = client.SearchUsernames(t.Context(), "fixture_", *next)
	if err != nil || !reflect.DeepEqual(names, []string{"fixture_b"}) || next != nil {
		t.Fatalf("末批用户名或偏移量有误: %v %v %v", names, next, err)
	}
	if _, _, err := client.SearchUsernames(t.Context(), "fixture_", 4); !errors.Is(err, ErrResponse) {
		t.Fatalf("缺少总数的响应应拒绝: %v", err)
	}
}

// TestAccountsBatchingAndURLLimit 验证大面板分批查询、去重、URL 长度上限及失败不返回部分结果。
func TestAccountsBatchingAndURLLimit(t *testing.T) {
	t.Run("分批汇总与去重", func(t *testing.T) {
		var batchSizes []int
		client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/admin/token":
				emitToken(w, "admin", 0)
			case "/api/users":
				if len(r.URL.RequestURI()) >= 2560 {
					t.Errorf("单批 URL 超过 2.5 KiB: %d", len(r.URL.RequestURI()))
				}
				names := r.URL.Query()["username"]
				if len(names) > accountBatchSize {
					t.Errorf("单批数量超过 %d: %d", accountBatchSize, len(names))
				}
				if r.URL.Query().Get("limit") != strconv.Itoa(len(names)) {
					t.Errorf("limit=%s 与批大小 %d 不一致", r.URL.Query().Get("limit"), len(names))
				}
				batchSizes = append(batchSizes, len(names))
				users := make([]map[string]any, 0, len(names)+1)
				for _, name := range names {
					users = append(users, map[string]any{
						"username":              name,
						"status":                "active",
						"used_traffic":          12,
						"lifetime_used_traffic": 12,
						"data_limit":            100,
						"expire":                1800000000,
						"created_at":            testRemoteVersion,
					})
				}
				// 额外返回非本批请求的用户，验证不会干扰分批合并。
				extra := "not_in_local_page"
				if len(names) > 0 && names[0] != "user_000" {
					extra = "user_000"
				}
				users = append(users, map[string]any{
					"username":              extra,
					"status":                "active",
					"used_traffic":          99,
					"lifetime_used_traffic": 99,
					"created_at":            testRemoteVersion,
				})
				_ = json.NewEncoder(w).Encode(map[string]any{"total": 500, "users": users})
			default:
				http.NotFound(w, r)
			}
		})

		input := make([]string, 0, 125)
		for i := range 123 {
			input = append(input, fmt.Sprintf("user_%03d", i))
		}
		input = append(input, "user_000", "user_122") // 跨批重复用户名应去重

		got, err := client.Accounts(t.Context(), input)
		if err != nil {
			t.Fatalf("分批查询失败: %v", err)
		}
		if len(got) != 123 {
			t.Fatalf("汇总账户数 = %d, want 123", len(got))
		}
		if !reflect.DeepEqual(batchSizes, []int{50, 50, 23}) {
			t.Fatalf("批大小序列 = %v, want [50 50 23]", batchSizes)
		}
		if got["user_000"].UsedBytes == nil || *got["user_000"].UsedBytes != 12 {
			t.Fatalf("额外返回用户覆盖了首批结果: %+v", got["user_000"])
		}
	})

	t.Run("长编码用户名收紧单批URL小于2.5KiB", func(t *testing.T) {
		var calls int
		client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/admin/token" {
				emitToken(w, "admin", 0)
				return
			}
			calls++
			if len(r.URL.RequestURI()) >= 2560 {
				t.Errorf("URL 超出 2.5 KiB: %d", len(r.URL.RequestURI()))
			}
			names := r.URL.Query()["username"]
			users := make([]map[string]any, 0, len(names))
			for _, name := range names {
				users = append(users, map[string]any{
					"username": name, "status": "active", "used_traffic": 1, "lifetime_used_traffic": 1, "created_at": testRemoteVersion,
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"total": 50, "users": users})
		})

		heavy := make([]string, 0, 50)
		prefix := "a" + strings.Repeat("@", 28)
		for i := range 50 {
			heavy = append(heavy, fmt.Sprintf("%s_%02d", prefix, i))
		}
		got, err := client.Accounts(t.Context(), heavy)
		if err != nil || len(got) != 50 {
			t.Fatalf("URL 长度受限分批失败: len=%d err=%v", len(got), err)
		}
		if calls < 2 {
			t.Fatalf("长编码用户名应拆分多批以保证单 URL < 2.5 KiB, calls=%d", calls)
		}
	})

	t.Run("任一批次失败返回错误不漏标missing", func(t *testing.T) {
		var calls atomic.Int32
		client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/admin/token" {
				emitToken(w, "admin", 0)
				return
			}
			if calls.Add(1) == 2 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			names := r.URL.Query()["username"]
			users := make([]map[string]any, 0, len(names))
			for _, name := range names {
				users = append(users, map[string]any{
					"username": name, "status": "active", "used_traffic": 1, "lifetime_used_traffic": 1, "created_at": testRemoteVersion,
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"total": 80, "users": users})
		})

		input := make([]string, 0, 80)
		for i := range 80 {
			input = append(input, fmt.Sprintf("fail_%03d", i))
		}
		if _, err := client.Accounts(t.Context(), input); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("第二批 502 应返回 ErrUnavailable，实际: %v", err)
		}
		if _, err := client.Accounts(t.Context(), []string{"valid_user", "bad/user"}); !errors.Is(err, ErrResponse) {
			t.Fatalf("非法用户名应直接返回 ErrResponse，实际: %v", err)
		}
	})
}

// TestLifetimeUsedTrafficNormalize 验证 lifetime_used_traffic 校验边界。
func TestLifetimeUsedTrafficNormalize(t *testing.T) {
	intPtr := func(v int64) *int64 { return &v }
	valid := AccountSnapshot{
		Username:          "u1",
		Status:            "active",
		UsedBytes:         intPtr(10),
		LifetimeUsedBytes: intPtr(25),
		CreatedAt:         testRemoteVersion,
	}
	if !valid.normalize() {
		t.Fatal("合法 lifetime_used_traffic >= used_traffic 应通过 normalize")
	}
	negative := AccountSnapshot{
		Username:          "u2",
		Status:            "active",
		UsedBytes:         intPtr(0),
		LifetimeUsedBytes: intPtr(-1),
		CreatedAt:         testRemoteVersion,
	}
	if negative.normalize() {
		t.Fatal("负数 lifetime_used_traffic 应被 normalize 拒绝")
	}
	smaller := AccountSnapshot{
		Username:          "u3",
		Status:            "active",
		UsedBytes:         intPtr(50),
		LifetimeUsedBytes: intPtr(40),
		CreatedAt:         testRemoteVersion,
	}
	if smaller.normalize() {
		t.Fatal("lifetime_used_traffic < used_traffic 应被 normalize 拒绝")
	}
}
