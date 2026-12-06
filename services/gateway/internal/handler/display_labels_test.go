// Package handler 验证网关管理读模型和精确字典参数的兼容契约。
package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type displayLabelSystemClient struct {
	systemv1.SystemServiceClient
	user   *systemv1.UserInfo
	list   *systemv1.ListUsersRequest
	detail *systemv1.GetUserDetailRequest
	dict   *systemv1.ListDictsRequest
}

func (c *displayLabelSystemClient) ListUsers(_ context.Context, in *systemv1.ListUsersRequest, _ ...grpc.CallOption) (*systemv1.ListUsersResponse, error) {
	c.list = in
	return &systemv1.ListUsersResponse{Records: []*systemv1.UserInfo{c.user}, Total: 1, Size: 10, Current: 1}, nil
}

func (c *displayLabelSystemClient) GetUser(_ context.Context, _ *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       1,
			TenantId: "000000",
			Account:  "admin",
			Name:     "Admin",
			RoleId:   "1",
			Status:   1,
		},
		Roles:       []string{"administrator"},
		Permissions: []string{"user:list", "user:edit"},
	}, nil
}

func (c *displayLabelSystemClient) GetUserDetail(_ context.Context, in *systemv1.GetUserDetailRequest, _ ...grpc.CallOption) (*systemv1.GetUserDetailResponse, error) {
	c.detail = in
	return &systemv1.GetUserDetailResponse{User: c.user}, nil
}

func (c *displayLabelSystemClient) ListDicts(_ context.Context, in *systemv1.ListDictsRequest, _ ...grpc.CallOption) (*systemv1.ListDictsResponse, error) {
	c.dict = in
	return &systemv1.ListDictsResponse{Size: 10, Current: 1}, nil
}

// TestManagedUserTranslationBridge 验证管理入口开启翻译并保留 ID 精度。
func TestManagedUserTranslationBridge(t *testing.T) {
	const raw = "1123598814738675001"
	client := &displayLabelSystemClient{user: &systemv1.UserInfo{
		Id: 1123598814738675002, DeptId: 1123598814738675001,
		Translations: map[string]*systemv1.TranslationField{
			"dept_id": {Items: []*systemv1.TranslationItem{{Value: raw, Label: "研发部"}}},
		},
	}}
	jwtHandler, err := jwt.NewJWTHandler("test-secret-key-32bytes-for-test!", time.Hour, time.Hour, "blade")
	require.NoError(t, err)
	tokRes, err := jwtHandler.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   1,
		DeptID:   1,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "admin",
		UserName: "Admin",
	})
	require.NoError(t, err)
	tok := tokRes.AccessToken
	s := &svc.ServiceContext{SystemClient: client, JWTHandler: jwtHandler, TokenValidator: jwtHandler}
	srv := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(srv.Stop)
	RegisterHandlers(srv, s)

	list := httptest.NewRecorder()
	listReq := httptest.NewRequest(http.MethodGet, "/blade-system/user/list", nil)
	listReq.Header.Set("Blade-Auth", "bearer "+tok)
	srv.ServeHTTP(list, listReq)
	require.True(t, client.list.GetIncludeTranslations())
	require.Contains(t, list.Body.String(), `"dept_id":"`+raw+`"`)
	require.Contains(t, list.Body.String(), `"translations":{"dept_id":{"items":[{"value":"`+raw+`","label":"研发部"}]}}`)

	detailReq := httptest.NewRequest(http.MethodGet, "/blade-system/user/detail?id=1123598814738675002", nil)
	detailReq.Header.Set("Blade-Auth", "bearer "+tok)
	detail := httptest.NewRecorder()
	srv.ServeHTTP(detail, detailReq)
	require.True(t, client.detail.GetIncludeTranslations())
	require.EqualValues(t, 1123598814738675002, client.detail.GetUserId())
	require.Contains(t, detail.Body.String(), `"translations"`)

	client.user.Translations = nil
	legacyReq := httptest.NewRequest(http.MethodGet, "/blade-system/user/detail?id=1", nil)
	legacyReq.Header.Set("Blade-Auth", "bearer "+tok)
	legacy := httptest.NewRecorder()
	srv.ServeHTTP(legacy, legacyReq)
	require.NotContains(t, legacy.Body.String(), `"translations"`)
}

// TestExactDictionaryBridge 验证新旧查询参数和非法输入的行为。
func TestExactDictionaryBridge(t *testing.T) {
	client := &displayLabelSystemClient{}
	jwtHandler, err := jwt.NewJWTHandler("test-secret-key-32bytes-for-test!", time.Hour, time.Hour, "blade")
	require.NoError(t, err)
	tokRes, err := jwtHandler.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   1,
		DeptID:   1,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "admin",
		UserName: "Admin",
	})
	require.NoError(t, err)
	s := &svc.ServiceContext{SystemClient: client, JWTHandler: jwtHandler, TokenValidator: jwtHandler}
	srv := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(srv.Stop)
	RegisterHandlers(srv, s)

	for _, test := range []struct {
		query string
		valid bool
		exact bool
	}{
		{"?code=notice", true, false},
		{"?code=%20notice%20&exact_code=true", true, true},
		{"?exact_code=false&code=notice", true, false},
		{"?code=%20&exact_code=true", false, false},
		{"?code=notice&exact_code=1x", false, false},
	} {
		client.dict = nil
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/blade-system/dict/list"+test.query, nil)
		req.Header.Set("Blade-Auth", "bearer "+tokRes.AccessToken)
		srv.ServeHTTP(w, req)
		if test.valid {
			require.NotNil(t, client.dict, test.query)
			require.Equal(t, test.exact, client.dict.GetExactCode())
			require.Equal(t, "notice", client.dict.GetCode())
		} else {
			require.Nil(t, client.dict, test.query)
			require.Contains(t, w.Body.String(), `"code":400`)
		}
	}
}
