package middleware

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
)

func TestPermissionsContext(t *testing.T) {
	ctx := context.Background()
	if perms := FromPermissions(ctx); perms != nil {
		t.Fatalf("expected nil permissions on empty context, got %v", perms)
	}

	ctx = WithPermissions(ctx, []string{" user:add ", "user:edit", ""})
	got := FromPermissions(ctx)
	if len(got) != 2 || got[0] != "user:add" || got[1] != "user:edit" {
		t.Fatalf("unexpected permissions from context: %v", got)
	}
}

func TestRequirePermissions(t *testing.T) {
	okHandler := func(w http.ResponseWriter, r *http.Request) {
		response.OkJson(r.Context(), w, "perm_ok")
	}

	mw := RequirePermissions("system:user:add", "system:user:edit")(okHandler)

	// 1. 无权限码且非超管 -> 403
	t.Run("Missing Permissions Forbidden", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/user", nil)
		ctx := WithClaims(req.Context(), &jwt.BladeClaims{
			UserID:   20,
			RoleName: "editor",
		})
		ctx = WithPermissions(ctx, []string{"system:user:add"}) // 缺少 system:user:edit
		rec := httptest.NewRecorder()
		mw(rec, req.WithContext(ctx))

		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected HTTP 403 when missing one required permission, got %d", rec.Code)
		}
		var resp response.Response[any]
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		if resp.Code != xerr.Forbidden {
			t.Fatalf("expected xerr.Forbidden, got %d", resp.Code)
		}
	})

	// 2. 具备全部所需权限码 -> 200 放行
	t.Run("All Required Permissions Present Allowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/user", nil)
		ctx := WithClaims(req.Context(), &jwt.BladeClaims{
			UserID:   21,
			RoleName: "editor",
		})
		ctx = WithPermissions(ctx, []string{"system:user:view", "system:user:add", "system:user:edit"})
		rec := httptest.NewRecorder()
		mw(rec, req.WithContext(ctx))

		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200 when all permissions satisfied, got %d", rec.Code)
		}
	})

	// 3. 超级管理员角色 administrator 免权限码校验直接放行 -> 200
	t.Run("Administrator Bypasses Permission Check", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/user", nil)
		ctx := WithClaims(req.Context(), &jwt.BladeClaims{
			UserID:   1,
			RoleName: "administrator",
		})
		rec := httptest.NewRecorder()
		mw(rec, req.WithContext(ctx))

		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200 for administrator without explicit permissions, got %d", rec.Code)
		}
	})

	// 4. 全局通配权限码（*、*/*、*:*、*:*:*）统一放行 -> 200
	for _, wc := range []string{"*", "*/*", "*:*", "*:*:*"} {
		t.Run("Wildcard_"+wc, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/user", nil)
			ctx := WithClaims(req.Context(), &jwt.BladeClaims{
				UserID:   22,
				RoleName: "editor",
			})
			ctx = WithPermissions(ctx, []string{wc})
			rec := httptest.NewRecorder()
			mw(rec, req.WithContext(ctx))

			if rec.Code != http.StatusOK {
				t.Fatalf("expected HTTP 200 for wildcard %q, got %d", wc, rec.Code)
			}
		})
	}
}
