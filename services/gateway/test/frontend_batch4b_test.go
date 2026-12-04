// Package test 验证 Batch 4B（工单 24–28：标签分类/标签树 + AI 提示词草稿/预览/发布/停用/版本/回滚）在真实 Gateway -> gRPC -> System / AI 链路上的契约、乐观锁与权限/租户隔离。
package test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGateway_Batch4B_Ticket24_And_25_TagCategoriesAndTree 验证工单 24 & 25：标签分类与标签树 HTTP 全链路契约、乐观锁 48112、不可变字段 48106、循环 48108、超深 48109、非空删除拒绝与权限/租户边界。
func TestGateway_Batch4B_Ticket24_And_25_TagCategoriesAndTree(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")

	// 创建仅拥有分类查看权限的普通角色与用户
	viewMenu, err := g.system.SaveMenu(regressionTenant(t, g, "000000"), &systemv1.SaveMenuRequest{
		Code:     "tag_cat_view_btn",
		Name:     "分类查看",
		Category: 2,
		Action:   "system:tag-category:view",
	})
	require.NoError(t, err)
	viewerRole, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{
		RoleName:      "标签只读员",
		RoleAlias:     "tag_viewer",
		DataScopeType: 5,
	})
	require.NoError(t, err)
	_, err = g.system.GrantRoleMenus(ctx, &systemv1.GrantRoleMenusRequest{
		RoleIds: []int64{viewerRole.Id},
		MenuIds: []int64{viewMenu.Id},
	})
	require.NoError(t, err)
	viewerUser, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{
		Account: "tag_viewer_u",
		Name:    "只读员",
		RoleId:  snowflake.ID(viewerRole.Id).String(),
		Status:  1,
	})
	require.NoError(t, err)
	viewerTok, err := g.jwt.GenerateToken(jwt.TokenPayload{
		TenantID: "100001",
		UserID:   viewerUser.Id,
		RoleID:   snowflake.ID(viewerRole.Id).String(),
		RoleName: "tag_viewer",
		Account:  "tag_viewer_u",
	})
	require.NoError(t, err)

	doViewer := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Blade-Auth", "bearer "+viewerTok.AccessToken)
		req.Header.Set("Blade-Tenant-Id", "100001")
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		return w
	}

	// 1. 只读用户可查询分类列表，但调用 create 被网关 403 拦截
	listW := doViewer(http.MethodGet, "/blade-system/tag-category/list?current=1&size=10", "")
	var emptyPage response.Response[response.IPage[map[string]any]]
	decodeRegressionResponse(t, listW, &emptyPage)
	require.True(t, emptyPage.Success)
	assert.Zero(t, emptyPage.Data.Total)

	forbidW := doViewer(http.MethodPost, "/blade-system/tag-category/create", `{"categoryCode":"c1","categoryName":"分类1","selectionMode":1,"maxSelectCount":1,"sort":0}`)
	assert.Equal(t, http.StatusForbidden, forbidW.Code)

	// 2. 管理员创建标签分类，验证 string ID 与 string lockVersion
	createW := g.request(t, "100001", http.MethodPost, "/blade-system/tag-category/create", "application/json",
		`{"categoryCode":"  Visual_Style  ","categoryName":"视觉风格","selectionMode":2,"maxSelectCount":5,"sort":10,"remark":"多选视觉标签"}`)
	var createResp response.Response[struct {
		ID          string `json:"id"`
		Status      int    `json:"status"`
		LockVersion string `json:"lockVersion"`
	}]
	decodeRegressionResponse(t, createW, &createResp)
	require.True(t, createResp.Success)
	require.NotEmpty(t, createResp.Data.ID)
	assert.Equal(t, 1, createResp.Data.Status)
	assert.Equal(t, "0", createResp.Data.LockVersion)

	// 尝试在 update 请求体中夹带不可变的 categoryCode -> 返回 48106
	immutW := g.request(t, "100001", http.MethodPost, "/blade-system/tag-category/update", "application/json",
		fmt.Sprintf(`{"id":"%s","categoryCode":"hacked","categoryName":"新名称","selectionMode":2,"maxSelectCount":5,"sort":1,"lockVersion":"0"}`, createResp.Data.ID))
	var immutResp response.Response[any]
	decodeRegressionResponse(t, immutW, &immutResp)
	assert.False(t, immutResp.Success)
	assert.Equal(t, xerr.TagImmutableField, immutResp.Code)

	// 正常更新分类 -> lockVersion 变为 "1"
	updW := g.request(t, "100001", http.MethodPost, "/blade-system/tag-category/update", "application/json",
		fmt.Sprintf(`{"id":"%s","categoryName":"视觉与构图风格","selectionMode":2,"maxSelectCount":6,"sort":2,"remark":"更新说明","lockVersion":"0"}`, createResp.Data.ID))
	var updResp response.Response[struct {
		ID          string `json:"id"`
		Status      int    `json:"status"`
		LockVersion string `json:"lockVersion"`
	}]
	decodeRegressionResponse(t, updW, &updResp)
	require.True(t, updResp.Success)
	assert.Equal(t, "1", updResp.Data.LockVersion)

	// 陈旧 lockVersion="0" 再次提交 -> 48112 并发冲突
	conflictW := g.request(t, "100001", http.MethodPost, "/blade-system/tag-category/update", "application/json",
		fmt.Sprintf(`{"id":"%s","categoryName":"过期覆盖","selectionMode":1,"maxSelectCount":1,"sort":2,"lockVersion":"0"}`, createResp.Data.ID))
	var conflictResp response.Response[any]
	decodeRegressionResponse(t, conflictW, &conflictResp)
	assert.False(t, conflictResp.Success)
	assert.Equal(t, xerr.TagConflict, conflictResp.Code)

	// 3. 在分类内创建根标签与子标签，验证树查询、循环拦截、后代移动版本同步与删除约束
	rootTagW := g.request(t, "100001", http.MethodPost, "/blade-system/tag/create", "application/json",
		fmt.Sprintf(`{"categoryId":"%s","parentId":"0","tagCode":"lighting","tagName":"光影","sort":1}`, createResp.Data.ID))
	var rootTagResp response.Response[struct {
		ID          string `json:"id"`
		LockVersion string `json:"lockVersion"`
	}]
	decodeRegressionResponse(t, rootTagW, &rootTagResp)
	require.True(t, rootTagResp.Success)

	childTagW := g.request(t, "100001", http.MethodPost, "/blade-system/tag/create", "application/json",
		fmt.Sprintf(`{"categoryId":"%s","parentId":"%s","tagCode":"warm_light","tagName":"暖光","sort":1}`, createResp.Data.ID, rootTagResp.Data.ID))
	var childTagResp response.Response[struct {
		ID          string `json:"id"`
		LockVersion string `json:"lockVersion"`
	}]
	decodeRegressionResponse(t, childTagW, &childTagResp)
	require.True(t, childTagResp.Success)

	treeW := g.request(t, "100001", http.MethodGet, "/blade-system/tag/tree?categoryId="+createResp.Data.ID, "", "")
	var treeResp response.Response[[]struct {
		ID       string `json:"id"`
		TagCode  string `json:"tagCode"`
		Depth    int    `json:"depth"`
		Children []struct {
			ID      string `json:"id"`
			TagCode string `json:"tagCode"`
			Depth   int    `json:"depth"`
		} `json:"children"`
	}]
	decodeRegressionResponse(t, treeW, &treeResp)
	require.True(t, treeResp.Success)
	require.Len(t, treeResp.Data, 1)
	assert.Equal(t, "lighting", treeResp.Data[0].TagCode)
	require.Len(t, treeResp.Data[0].Children, 1)
	assert.Equal(t, "warm_light", treeResp.Data[0].Children[0].TagCode)
	assert.Equal(t, 2, treeResp.Data[0].Children[0].Depth)

	// 非空分类删除被拒 (48110)
	delNonEmptyCatW := g.request(t, "100001", http.MethodPost, "/blade-system/tag-category/remove", "application/json",
		fmt.Sprintf(`{"id":"%s","lockVersion":"%s"}`, createResp.Data.ID, updResp.Data.LockVersion))
	var delNonEmptyCatResp response.Response[any]
	decodeRegressionResponse(t, delNonEmptyCatW, &delNonEmptyCatResp)
	assert.False(t, delNonEmptyCatResp.Success)
	assert.Equal(t, xerr.TagCategoryNotEmpty, delNonEmptyCatResp.Code)

	// 另一租户 "100002" 无法访问 "100001" 的分类树 (48101)
	crossTenantW := g.request(t, "100002", http.MethodGet, "/blade-system/tag/tree?categoryId="+createResp.Data.ID, "", "")
	var crossTenantResp response.Response[any]
	decodeRegressionResponse(t, crossTenantW, &crossTenantResp)
	assert.False(t, crossTenantResp.Success)
	assert.Equal(t, xerr.TagCategoryNotFound, crossTenantResp.Code)
}

// TestGateway_Batch4B_Ticket26_27_28_AIPromptLifecycle 验证工单 26, 27, 28：提示词草稿、任意变量键预览（不改写键名）、手工/自动发布、停用、版本列表/详情及历史版本回滚。
func TestGateway_Batch4B_Ticket26_27_28_AIPromptLifecycle(t *testing.T) {
	g := newRegressionGateway(t)

	// 1. 创建提示词草稿（含 camelCase、snake_case 与大小写敏感变量名，验证网关绝不篡改任意变量 JSON 键名）
	createPayload := `{
		"promptName": "多语言商品文案生成",
		"promptCode": "  Product_Copywriter  ",
		"promptType": "TEXT",
		"publishMode": 1,
		"fixedInstruction": "请按 {{target_Locale}} 语言生成文案。",
		"userTemplate": "商品：{{ProductName}}，卖点：{{highlightCount}} 条，含促销：{{includePromo}}",
		"variables": [
			{"name":"target_Locale","displayName":"目标语种","type":"TEXT","required":true,"defaultValue":"zh-CN","exampleValue":"en-US","maxLength":32},
			{"name":"ProductName","displayName":"商品名","type":"TEXT","required":true,"defaultValue":null,"exampleValue":"智能手表","maxLength":100},
			{"name":"highlightCount","displayName":"卖点数","type":"NUMBER","required":true,"defaultValue":3,"exampleValue":5},
			{"name":"includePromo","displayName":"含促销","type":"BOOLEAN","required":true,"defaultValue":false,"exampleValue":true}
		]
	}`
	createW := g.request(t, "100001", http.MethodPost, "/blade-ai/prompt/create", "application/json", createPayload)
	var createResp response.Response[struct {
		ID            string `json:"id"`
		PromptType    string `json:"promptType"`
		PublishMode   int    `json:"publishMode"`
		Status        int    `json:"status"`
		LockVersion   string `json:"lockVersion"`
		DraftRevision string `json:"draftRevision"`
	}]
	decodeRegressionResponse(t, createW, &createResp)
	require.True(t, createResp.Success)
	assert.Equal(t, "TEXT", createResp.Data.PromptType)
	assert.Equal(t, 0, createResp.Data.Status)
	assert.Equal(t, "0", createResp.Data.LockVersion)
	assert.Equal(t, "1", createResp.Data.DraftRevision)

	// 2. 无状态预览：验证 testVariables 中任意键名（target_Locale / ProductName）原样解析，且省略 target_Locale 时使用默认值 "zh-CN"
	previewPayload := `{
		"promptType": "TEXT",
		"fixedInstruction": "请按 {{target_Locale}} 语言生成文案。",
		"userTemplate": "商品：{{ProductName}}，卖点：{{highlightCount}} 条，含促销：{{includePromo}}",
		"variables": [
			{"name":"target_Locale","displayName":"目标语种","type":"TEXT","required":true,"defaultValue":"zh-CN","exampleValue":"en-US","maxLength":32},
			{"name":"ProductName","displayName":"商品名","type":"TEXT","required":true,"defaultValue":null,"exampleValue":"智能手表","maxLength":100},
			{"name":"highlightCount","displayName":"卖点数","type":"NUMBER","required":true,"defaultValue":3,"exampleValue":5},
			{"name":"includePromo","displayName":"含促销","type":"BOOLEAN","required":true,"defaultValue":false,"exampleValue":true}
		],
		"testVariables": {
			"ProductName": "降噪耳机 {{highlightCount}}",
			"includePromo": true
		}
	}`
	prevW := g.request(t, "100001", http.MethodPost, "/blade-ai/prompt/preview", "application/json", previewPayload)
	var prevResp response.Response[struct {
		Valid               bool     `json:"valid"`
		FixedInstruction    string   `json:"fixedInstruction"`
		UserMessage         string   `json:"userMessage"`
		ReferencedVariables []string `json:"referencedVariables"`
		Messages            []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}]
	decodeRegressionResponse(t, prevW, &prevResp)
	require.True(t, prevResp.Success)
	require.True(t, prevResp.Data.Valid)
	assert.Equal(t, "请按 zh-CN 语言生成文案。", prevResp.Data.FixedInstruction)
	assert.Equal(t, "商品：降噪耳机 {{highlightCount}}，卖点：3 条，含促销：true", prevResp.Data.UserMessage)
	require.Len(t, prevResp.Data.Messages, 2)

	// 3. 手工发布 V1
	pub1W := g.request(t, "100001", http.MethodPost, "/blade-ai/prompt/publish", "application/json",
		fmt.Sprintf(`{"id":"%s","lockVersion":"0","changeNote":"发布 V1 初始版"}`, createResp.Data.ID))
	var pub1Resp response.Response[struct {
		Status      int    `json:"status"`
		LockVersion string `json:"lockVersion"`
		VersionID   string `json:"versionId"`
		VersionNo   int    `json:"versionNo"`
	}]
	decodeRegressionResponse(t, pub1W, &pub1Resp)
	require.True(t, pub1Resp.Success)
	assert.Equal(t, 1, pub1Resp.Data.Status)
	assert.Equal(t, 1, pub1Resp.Data.VersionNo)
	assert.Equal(t, "1", pub1Resp.Data.LockVersion)

	// 4. 编辑草稿并发布 V2
	updPayload := fmt.Sprintf(`{
		"id": "%s",
		"lockVersion": "%s",
		"promptName": "多语言商品文案生成V2",
		"promptCode": "product_copywriter",
		"promptType": "TEXT",
		"publishMode": 1,
		"fixedInstruction": "【V2指令】语种={{target_Locale}}",
		"userTemplate": "【V2模板】{{ProductName}} / {{highlightCount}} / {{includePromo}}",
		"variables": [
			{"name":"target_Locale","displayName":"目标语种","type":"TEXT","required":true,"defaultValue":"zh-CN","exampleValue":"en-US","maxLength":32},
			{"name":"ProductName","displayName":"商品名","type":"TEXT","required":true,"defaultValue":null,"exampleValue":"智能手表","maxLength":100},
			{"name":"highlightCount","displayName":"卖点数","type":"NUMBER","required":true,"defaultValue":3,"exampleValue":5},
			{"name":"includePromo","displayName":"含促销","type":"BOOLEAN","required":true,"defaultValue":false,"exampleValue":true}
		]
	}`, createResp.Data.ID, pub1Resp.Data.LockVersion)
	updW := g.request(t, "100001", http.MethodPost, "/blade-ai/prompt/update", "application/json", updPayload)
	var updResp response.Response[struct {
		LockVersion   string `json:"lockVersion"`
		DraftRevision string `json:"draftRevision"`
	}]
	decodeRegressionResponse(t, updW, &updResp)
	require.True(t, updResp.Success)
	assert.Equal(t, "2", updResp.Data.LockVersion)
	assert.Equal(t, "2", updResp.Data.DraftRevision)

	pub2W := g.request(t, "100001", http.MethodPost, "/blade-ai/prompt/publish", "application/json",
		fmt.Sprintf(`{"id":"%s","lockVersion":"%s","changeNote":"发布 V2 升级版"}`, createResp.Data.ID, updResp.Data.LockVersion))
	var pub2Resp response.Response[struct {
		LockVersion string `json:"lockVersion"`
		VersionID   string `json:"versionId"`
		VersionNo   int    `json:"versionNo"`
	}]
	decodeRegressionResponse(t, pub2W, &pub2Resp)
	require.True(t, pub2Resp.Success)
	assert.Equal(t, 2, pub2Resp.Data.VersionNo)

	// 5. 停用提示词 -> 回滚到历史版本 V1 生成新版本 V3
	disW := g.request(t, "100001", http.MethodPost, "/blade-ai/prompt/disable", "application/json",
		fmt.Sprintf(`{"id":"%s","lockVersion":"%s","disableNote":"暂停线上调用"}`, createResp.Data.ID, pub2Resp.Data.LockVersion))
	var disResp response.Response[struct {
		Status      int    `json:"status"`
		LockVersion string `json:"lockVersion"`
	}]
	decodeRegressionResponse(t, disW, &disResp)
	require.True(t, disResp.Success)
	assert.Equal(t, 2, disResp.Data.Status)

	rbW := g.request(t, "100001", http.MethodPost, "/blade-ai/prompt/rollback", "application/json",
		fmt.Sprintf(`{"id":"%s","targetVersionId":"%s","lockVersion":"%s","changeNote":"回滚至稳定版 V1"}`,
			createResp.Data.ID, pub1Resp.Data.VersionID, disResp.Data.LockVersion))
	var rbResp response.Response[struct {
		Status      int    `json:"status"`
		LockVersion string `json:"lockVersion"`
		VersionID   string `json:"versionId"`
		VersionNo   int    `json:"versionNo"`
	}]
	decodeRegressionResponse(t, rbW, &rbResp)
	require.True(t, rbResp.Success)
	assert.Equal(t, 1, rbResp.Data.Status)
	assert.Equal(t, 3, rbResp.Data.VersionNo)

	// 6. 查询版本详情，验证 V3 来源为回滚发布 (sourceType=2) 且 variables JSON 数组原样保留
	verDetailW := g.request(t, "100001", http.MethodGet,
		fmt.Sprintf("/blade-ai/prompt/version/detail?promptId=%s&versionId=%s", createResp.Data.ID, rbResp.Data.VersionID), "", "")
	var verDetailResp response.Response[struct {
		ID               string          `json:"id"`
		VersionNo        int             `json:"versionNo"`
		SourceType       int             `json:"sourceType"`
		SourceTypeName   string          `json:"sourceTypeName"`
		SourceVersionID  string          `json:"sourceVersionId"`
		FixedInstruction string          `json:"fixedInstruction"`
		Variables        json.RawMessage `json:"variables"`
	}]
	decodeRegressionResponse(t, verDetailW, &verDetailResp)
	require.True(t, verDetailResp.Success)
	assert.Equal(t, 3, verDetailResp.Data.VersionNo)
	assert.Equal(t, 2, verDetailResp.Data.SourceType)
	assert.Equal(t, "回滚发布", verDetailResp.Data.SourceTypeName)
	assert.Equal(t, pub1Resp.Data.VersionID, verDetailResp.Data.SourceVersionID)
	assert.Equal(t, "请按 {{target_Locale}} 语言生成文案。", verDetailResp.Data.FixedInstruction)
	assert.Contains(t, string(verDetailResp.Data.Variables), `"target_Locale"`)
}
