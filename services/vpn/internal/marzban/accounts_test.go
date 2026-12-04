package marzban

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
)

const testRemoteVersion = "2026-11-20T01:02:03.123456Z"

const testRemoteAccount = `{"username":"fixture_a","status":"active","used_traffic":0,"data_limit":null,"expire":0,"created_at":"2026-11-20T01:02:03.123456","subscription_url":"/secret","links":["vless://secret"]}`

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
