// Package test 验证核心13–23接入的用户详情、分页和资源内容端到端契约。
package test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/translation"
	"github.com/stretchr/testify/require"
)

// TestGateway_CoreManagedUserDetailAndPagination 验证管理详情指向目标用户，冻结账号、数据范围、权限及分页均正确。
func TestGateway_CoreManagedUserDetailAndPagination(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")
	dept, err := g.system.SaveDept(ctx, &systemv1.SaveDeptRequest{DeptName: "当前部门"})
	require.NoError(t, err)
	otherDept, err := g.system.SaveDept(ctx, &systemv1.SaveDeptRequest{DeptName: "范围外部门"})
	require.NoError(t, err)
	role, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{RoleName: "维护者", RoleAlias: "editor", DataScopeType: 3})
	require.NoError(t, err)
	actor, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{Account: "editor", Name: "维护者", DeptId: dept.Id, RoleId: snowflake.ID(role.Id).String()})
	require.NoError(t, err)
	frozen, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{Account: "frozen", Name: "目标用户", DeptId: dept.Id, RoleId: snowflake.ID(role.Id).String(), Status: 2})
	require.NoError(t, err)
	outside, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{Account: "outside", Name: "不可见", DeptId: otherDept.Id})
	require.NoError(t, err)
	tokens, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: actor.Id})
	require.NoError(t, err)
	readAsEditor := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Blade-Auth", "bearer "+tokens.AccessToken)
		req.Header.Set("Blade-Tenant-Id", "100001")
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		return w
	}
	read := func(id int64) *httptest.ResponseRecorder {
		return readAsEditor(fmt.Sprintf("/blade-system/user/detail?id=%d", id))
	}
	require.Equal(t, http.StatusForbidden, read(frozen.Id).Code, "没有管理读权限时网关拒绝")
	require.NoError(t, g.db.Exec("INSERT INTO blade_menu(id,code,name,category,action) VALUES(77001,'core_user_list','用户查询',2,'user:list')").Error)
	require.NoError(t, g.db.Exec("INSERT INTO blade_role_menu(id,role_id,menu_id) VALUES(77001,?,77001)", role.Id).Error)
	if g.ctx.PermCache != nil {
		require.NoError(t, g.ctx.PermCache.InvalidateAll(ctx))
	}
	var detail response.Response[struct {
		ID           string                       `json:"id"`
		Name         string                       `json:"name"`
		Status       int                          `json:"status"`
		Translations map[string]translation.Field `json:"translations"`
	}]
	decodeRegressionResponse(t, read(frozen.Id), &detail)
	require.True(t, detail.Success)
	require.Equal(t, snowflake.ID(frozen.Id).String(), detail.Data.ID)
	require.Equal(t, 2, detail.Data.Status)
	require.Equal(t, []translation.Item{{Value: snowflake.ID(dept.Id).String(), Label: "当前部门"}}, detail.Data.Translations["dept_id"].Items)
	require.Equal(t, []translation.Item{{Value: snowflake.ID(role.Id).String(), Label: "维护者"}}, detail.Data.Translations["role_id"].Items)
	require.Equal(t, http.StatusForbidden, readAsEditor("/blade-system/role/list").Code)
	require.NotEqual(t, snowflake.ID(actor.Id).String(), detail.Data.ID)
	require.NotContains(t, read(frozen.Id).Body.String(), "password")
	var incomplete response.Response[json.RawMessage]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-system/user/submit", "application/json", fmt.Sprintf(`{"id":"%d","role_id":""}`, frozen.Id)), &incomplete)
	require.Equal(t, 400, incomplete.Code, "部分更新必须被拒绝，不能清空其余资料")
	decodeRegressionResponse(t, read(outside.Id), &detail)
	require.Equal(t, 404, detail.Code)
	decodeRegressionResponse(t, g.request(t, "100002", http.MethodGet, fmt.Sprintf("/blade-system/user/detail?id=%d", frozen.Id), "", ""), &detail)
	require.Equal(t, 404, detail.Code)
	var page response.Response[struct {
		Current int `json:"current"`
		Size    int `json:"size"`
		Total   int `json:"total"`
		Records []struct {
			ID string `json:"id"`
		} `json:"records"`
	}]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodGet, "/blade-system/user/list?current=2&size=1", "", ""), &page)
	require.Equal(t, 2, page.Data.Current)
	require.Equal(t, 1, page.Data.Size)
	require.Greater(t, page.Data.Total, 2)
	require.Len(t, page.Data.Records, 1)
}

// TestGateway_CoreGlobalMenuInvalidatesOtherTenant 验证全局菜单变更不能让其他租户继续使用旧权限缓存。
func TestGateway_CoreGlobalMenuInvalidatesOtherTenant(t *testing.T) {
	g := newRegressionGateway(t)
	global := regressionTenant(t, g, "000000")
	other := regressionTenant(t, g, "100001")
	menu, err := g.system.SaveMenu(global, &systemv1.SaveMenuRequest{Name: "用户查询", Code: "core_read", Category: 2, Action: "user:list"})
	require.NoError(t, err)
	role, err := g.system.SaveRole(other, &systemv1.SaveRoleRequest{RoleName: "读取者", RoleAlias: "reader", DataScopeType: 1})
	require.NoError(t, err)
	_, err = g.system.GrantRoleMenus(other, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{role.Id}, MenuIds: []int64{menu.Id}})
	require.NoError(t, err)
	user, err := g.system.SaveUser(other, &systemv1.SaveUserRequest{Account: "reader", Name: "读取者", RoleId: snowflake.ID(role.Id).String()})
	require.NoError(t, err)
	tokens, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: user.Id})
	require.NoError(t, err)
	read := func() int {
		req := httptest.NewRequest(http.MethodGet, "/blade-system/user/list", nil)
		req.Header.Set("Blade-Auth", "bearer "+tokens.AccessToken)
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		return w.Code
	}
	require.Equal(t, http.StatusOK, read())
	require.NotNil(t, g.ctx.PermCache)
	_, err = g.system.SaveMenu(global, &systemv1.SaveMenuRequest{Id: menu.Id, Name: "用户导出", Code: "core_read", Category: 2, Action: "user:export"})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return read() == http.StatusForbidden }, 2*time.Second, 10*time.Millisecond)
}

// TestGateway_CoreResourceReadableAndSigned 验证大文件经 S3/MinIO 预签名直传上传、预签名直链读取与篡改签名拒绝。
func TestGateway_CoreResourceReadableAndSigned(t *testing.T) {
	g := newRegressionGateway(t)
	content := append([]byte{137, 80, 78, 71, 13, 10, 26, 10}, bytes.Repeat([]byte{0}, 4*1024*1024)...)
	uploaded := g.directUpload(t, "100001", "core.png", content, "image/png")
	require.Equal(t, "core.png", uploaded.OriginalName)

	// 跨租户不得获取预签名直链
	var rejected response.Response[json.RawMessage]
	decodeRegressionResponse(t, g.request(t, "100002", http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?method=GET&objectKey="+url.QueryEscape(uploaded.Name), "", ""), &rejected)
	require.False(t, rejected.Success)

	// 本租户获取预签名直链并直接从对象存储读取
	var signed response.Response[struct {
		URL    string `json:"url"`
		Direct bool   `json:"direct"`
	}]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?method=GET&objectKey="+url.QueryEscape(uploaded.Name), "", ""), &signed)
	require.True(t, signed.Success)
	require.True(t, signed.Data.Direct)

	resp, err := http.Get(signed.Data.URL)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, content, body)

	// 篡改 SigV4 签名必须被拒绝（403）
	parsed, err := url.Parse(signed.Data.URL)
	require.NoError(t, err)
	query := parsed.Query()
	query.Set("X-Amz-Signature", strings.Repeat("0", 64))
	parsed.RawQuery = query.Encode()
	badResp, err := http.Get(parsed.String())
	require.NoError(t, err)
	_ = badResp.Body.Close()
	require.Equal(t, http.StatusForbidden, badResp.StatusCode)
}
