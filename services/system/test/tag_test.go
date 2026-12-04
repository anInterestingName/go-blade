// Package test 验证 Batch 4B 系统管理微服务标签分类与多级标签树（工单 24–25）的业务规则、并发锁、层级约束与租户隔离。
package test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/glebarez/sqlite"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func assertBizCode(t *testing.T, err error, expectedCode int) {
	t.Helper()
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "expected gRPC status error, got: %v", err)
	code, _, isBiz := xerr.ParseGrpcBizError(st.Message())
	require.True(t, isBiz, "expected encoded biz error in message: %s", st.Message())
	assert.Equal(t, expectedCode, code)
}

func newTagSQLite(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "system_tag.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	return db
}

func setupTagTestServer(t *testing.T, db *gorm.DB) (systemv1.SystemServiceServer, context.Context, context.Context, context.Context) {
	t.Helper()
	var srv systemv1.SystemServiceServer
	if db == nil {
		db = newTagSQLite(t)
		var err error
		srv, err = testkit.NewEmbeddedSystemServer(db, nil)
		require.NoError(t, err)
	} else {
		srv = testkit.NewSystemServerForExistingSchema(db)
	}

	// 租户 A 管理员
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (101, '100001', '管理员', 'administrator', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (1001, '100001', 'admin_a', 'hash', '管理员A', '101', 1, 0)`).Error)

	// 租户 B 管理员
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (201, '100002', '管理员B', 'administrator', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (2001, '100002', 'admin_b', 'hash', '管理员B', '201', 1, 0)`).Error)

	// 租户 A 只读角色用户（仅授予分类查看与标签查看按钮）
	require.NoError(t, db.Exec(`INSERT INTO blade_menu (id, parent_id, code, name, category, action, status, is_deleted) VALUES (5001, 0, 'fixture_tag_category_view', '分类查看', 2, 'system:tag-category:view', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_menu (id, parent_id, code, name, category, action, status, is_deleted) VALUES (5002, 0, 'fixture_tag_view', '标签查看', 2, 'system:tag:view', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (102, '100001', '只读人员', 'tag_viewer', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES (6001, 102, 5001), (6002, 102, 5002)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (1002, '100001', 'viewer_a', 'hash', '只读员A', '102', 1, 0)`).Error)

	ctxAdminA := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   1001,
		RoleID:   "101",
		RoleName: "administrator",
	})
	ctxAdminB := jwt.WithClaims(tenant.WithTenant(context.Background(), "100002"), &jwt.BladeClaims{
		TenantID: "100002",
		UserID:   2001,
		RoleID:   "201",
		RoleName: "administrator",
	})
	ctxViewerA := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   1002,
		RoleID:   "102",
		RoleName: "tag_viewer",
	})

	_ = model.TagCategory{}
	_ = snowflake.ID(0)
	return srv, ctxAdminA, ctxAdminB, ctxViewerA
}

// TestTagCategories_And_TagTree_Workflow 完整覆盖工单 24 与工单 25 的分类规则、乐观锁、8级深度、循环检测、子树重算、有效选项与跨租户隔离。
func TestTagCategories_And_TagTree_Workflow(t *testing.T) {
	exerciseTagTreeWorkflow(t, nil)
}

func exerciseTagTreeWorkflow(t *testing.T, db *gorm.DB) {
	t.Helper()
	srv, ctxAdminA, ctxAdminB, ctxViewerA := setupTagTestServer(t, db)

	// 1. 权限边界：只读用户可查空列表，但新增分类被拒绝
	emptyList, err := srv.ListTagCategories(ctxViewerA, &systemv1.ListTagCategoriesRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	assert.Zero(t, emptyList.Total)

	_, err = srv.CreateTagCategory(ctxViewerA, &systemv1.CreateTagCategoryRequest{
		CategoryCode:   "style",
		CategoryName:   "视觉风格",
		SelectionMode:  1,
		MaxSelectCount: 1,
	})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))

	// 2. 分类校验：非法编码与非法选择规则
	_, err = srv.CreateTagCategory(ctxAdminA, &systemv1.CreateTagCategoryRequest{
		CategoryCode:   "123-bad",
		CategoryName:   "非法编码",
		SelectionMode:  1,
		MaxSelectCount: 1,
	})
	assertBizCode(t, err, xerr.TagCodeInvalid)

	_, err = srv.CreateTagCategory(ctxAdminA, &systemv1.CreateTagCategoryRequest{
		CategoryCode:   "single_bad",
		CategoryName:   "单选错误数量",
		SelectionMode:  1,
		MaxSelectCount: 3,
	})
	assertBizCode(t, err, xerr.TagSelectionRuleInvalid)

	// 3. 合法创建分类（编码自动 trim + lowercase），且另一租户可使用相同编码
	catA, err := srv.CreateTagCategory(ctxAdminA, &systemv1.CreateTagCategoryRequest{
		CategoryCode:   "  Scene_Style  ",
		CategoryName:   "场景风格",
		SelectionMode:  2,
		MaxSelectCount: 5,
		Sort:           10,
		Remark:         "多选风格标签",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, catA.Status)
	assert.EqualValues(t, 0, catA.LockVersion)

	catB, err := srv.CreateTagCategory(ctxAdminB, &systemv1.CreateTagCategoryRequest{
		CategoryCode:   "scene_style",
		CategoryName:   "租户B同码分类",
		SelectionMode:  1,
		MaxSelectCount: 1,
	})
	require.NoError(t, err)
	assert.NotEqual(t, catA.Id, catB.Id)

	// 同租户重复编码被拒
	_, err = srv.CreateTagCategory(ctxAdminA, &systemv1.CreateTagCategoryRequest{
		CategoryCode:   "scene_style",
		CategoryName:   "重复分类",
		SelectionMode:  1,
		MaxSelectCount: 1,
	})
	assertBizCode(t, err, xerr.TagCategoryCodeDuplicate)

	// 跨租户详情隔离
	_, err = srv.GetTagCategoryDetail(ctxAdminB, &systemv1.GetTagCategoryDetailRequest{Id: catA.Id})
	assertBizCode(t, err, xerr.TagCategoryNotFound)

	// 4. 分类乐观锁并发更新与同状态幂等切换
	upd1, err := srv.UpdateTagCategory(ctxAdminA, &systemv1.UpdateTagCategoryRequest{
		Id:             catA.Id,
		CategoryName:   "场景与构图风格",
		SelectionMode:  2,
		MaxSelectCount: 8,
		Sort:           5,
		Remark:         "已更新说明",
		LockVersion:    0,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, upd1.LockVersion)

	// 使用陈旧 lockVersion=0 再次更新触发 48112 冲突
	_, err = srv.UpdateTagCategory(ctxAdminA, &systemv1.UpdateTagCategoryRequest{
		Id:             catA.Id,
		CategoryName:   "陈旧覆盖",
		SelectionMode:  1,
		MaxSelectCount: 1,
		LockVersion:    0,
	})
	assertBizCode(t, err, xerr.TagConflict)

	// 同状态启用请求幂等返回，不递增 lockVersion
	sameSt, err := srv.ChangeTagCategoryStatus(ctxAdminA, &systemv1.ChangeTagCategoryStatusRequest{
		Id:          catA.Id,
		Status:      1,
		LockVersion: 0,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, sameSt.LockVersion)

	// 5. 构建分类内多级标签树（超过10项 + 8级最大深度校验 + 循环检测 + 子树移动后代版本递增）
	rootTag, err := srv.CreateTag(ctxAdminA, &systemv1.CreateTagRequest{
		CategoryId: catA.Id,
		ParentId:   0,
		TagCode:    "lighting",
		TagName:    "光影",
		Sort:       1,
	})
	require.NoError(t, err)

	childTag, err := srv.CreateTag(ctxAdminA, &systemv1.CreateTagRequest{
		CategoryId: catA.Id,
		ParentId:   rootTag.Id,
		TagCode:    "warm_light",
		TagName:    "暖光",
		Sort:       1,
	})
	require.NoError(t, err)

	leafTag, err := srv.CreateTag(ctxAdminA, &systemv1.CreateTagRequest{
		CategoryId: catA.Id,
		ParentId:   childTag.Id,
		TagCode:    "sunset_glow",
		TagName:    "落日余晖",
		Sort:       1,
	})
	require.NoError(t, err)

	// 再新增 10 个根标签验证超过默认 10 条时不截断树
	for i := 1; i <= 10; i++ {
		_, err = srv.CreateTag(ctxAdminA, &systemv1.CreateTagRequest{
			CategoryId: catA.Id,
			ParentId:   0,
			TagCode:    fmt.Sprintf("extra_tag_%02d", i),
			TagName:    fmt.Sprintf("扩展标签%02d", i),
			Sort:       int32(10 + i),
		})
		require.NoError(t, err)
	}

	treeResp, err := srv.GetTagTree(ctxAdminA, &systemv1.GetTagTreeRequest{CategoryId: catA.Id})
	require.NoError(t, err)
	assert.Len(t, treeResp.Tree, 11)

	// 循环检测：将 rootTag 挂到自己的孙节点 leafTag 下必须返回 48108
	_, err = srv.UpdateTag(ctxAdminA, &systemv1.UpdateTagRequest{
		Id:          rootTag.Id,
		ParentId:    leafTag.Id,
		TagName:     "光影",
		Sort:        1,
		LockVersion: rootTag.LockVersion,
	})
	assertBizCode(t, err, xerr.TagCycleDetected)

	// 8 级深度上限：构造一条 8 级链，第 9 级创建必须返回 48109
	parentID := int64(0)
	var deepChain []int64
	for d := 1; d <= 8; d++ {
		n, cErr := srv.CreateTag(ctxAdminA, &systemv1.CreateTagRequest{
			CategoryId: catA.Id,
			ParentId:   parentID,
			TagCode:    fmt.Sprintf("depth_lv_%d", d),
			TagName:    fmt.Sprintf("层级%d", d),
			Sort:       100,
		})
		require.NoError(t, cErr)
		parentID = n.Id
		deepChain = append(deepChain, n.Id)
	}
	_, err = srv.CreateTag(ctxAdminA, &systemv1.CreateTagRequest{
		CategoryId: catA.Id,
		ParentId:   parentID,
		TagCode:    "depth_lv_9",
		TagName:    "超深第9级",
	})
	assertBizCode(t, err, xerr.TagDepthExceeded)

	// 将含 2 级子树的 childTag 移动到第 7 级节点下（结果孙节点将达第 9 级），必须整体拒绝返回 48109
	_, err = srv.UpdateTag(ctxAdminA, &systemv1.UpdateTagRequest{
		Id:          childTag.Id,
		ParentId:    deepChain[6], // depth=7 -> child=8 -> leaf=9 (>8)
		TagName:     "暖光",
		Sort:        1,
		LockVersion: childTag.LockVersion,
	})
	assertBizCode(t, err, xerr.TagDepthExceeded)

	// 将 childTag 提升为顶级标签（parent=0），验证 leafTag 的 depth 从 3 变为 2 且 lockVersion 同步递增
	movedChild, err := srv.UpdateTag(ctxAdminA, &systemv1.UpdateTagRequest{
		Id:          childTag.Id,
		ParentId:    0,
		TagName:     "暖光体系",
		Sort:        2,
		LockVersion: childTag.LockVersion,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, movedChild.LockVersion)

	leafDetail, err := srv.GetTagDetail(ctxAdminA, &systemv1.GetTagDetailRequest{Id: leafTag.Id})
	require.NoError(t, err)
	assert.EqualValues(t, 2, leafDetail.Tag.Depth)
	assert.Equal(t, fmt.Sprintf("0,%d", childTag.Id), leafDetail.Tag.Ancestors)
	assert.EqualValues(t, 1, leafDetail.Tag.LockVersion)

	// 6. 状态不级联但有效选项按完整路径实时过滤
	stChild, err := srv.ChangeTagStatus(ctxAdminA, &systemv1.ChangeTagStatusRequest{
		Id:          childTag.Id,
		Status:      0,
		LockVersion: movedChild.LockVersion,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 0, stChild.Status)

	leafAfterParentDisable, err := srv.GetTagDetail(ctxAdminA, &systemv1.GetTagDetailRequest{Id: leafTag.Id})
	require.NoError(t, err)
	assert.EqualValues(t, 1, leafAfterParentDisable.Tag.Status, "停用父标签不应级联改写子标签保存状态")

	optsResp, err := srv.GetTagOptions(ctxAdminA, &systemv1.GetTagOptionsRequest{CategoryId: catA.Id})
	require.NoError(t, err)
	for _, opt := range optsResp.Options {
		assert.NotEqual(t, childTag.Id, opt.Id)
		assert.NotEqual(t, leafTag.Id, opt.Id, "父标签停用后其后代不应出现在有效选项中")
	}

	// 7. 删除约束与删除后编码不可复用
	_, err = srv.RemoveTagCategory(ctxAdminA, &systemv1.RemoveTagCategoryRequest{
		Id:          catA.Id,
		LockVersion: upd1.LockVersion,
	})
	assertBizCode(t, err, xerr.TagCategoryNotEmpty)

	_, err = srv.RemoveTag(ctxAdminA, &systemv1.RemoveTagRequest{
		Id:          childTag.Id,
		LockVersion: stChild.LockVersion,
	})
	assertBizCode(t, err, xerr.TagHasChildren)

	// 删除叶子标签 leafTag 后，原编码 sunset_glow 不可在同一分类复用
	delLeaf, err := srv.RemoveTag(ctxAdminA, &systemv1.RemoveTagRequest{
		Id:          leafTag.Id,
		LockVersion: leafAfterParentDisable.Tag.LockVersion,
	})
	require.NoError(t, err)
	assert.True(t, delLeaf.Success)

	_, err = srv.CreateTag(ctxAdminA, &systemv1.CreateTagRequest{
		CategoryId: catA.Id,
		ParentId:   0,
		TagCode:    "sunset_glow",
		TagName:    "复用已删标签编码",
	})
	assertBizCode(t, err, xerr.TagCodeDuplicate)

	// 删除空分类 catB 后，原编码 scene_style 在租户 B 内不可复用
	delCatB, err := srv.RemoveTagCategory(ctxAdminB, &systemv1.RemoveTagCategoryRequest{
		Id:          catB.Id,
		LockVersion: catB.LockVersion,
	})
	require.NoError(t, err)
	assert.True(t, delCatB.Success)

	_, err = srv.CreateTagCategory(ctxAdminB, &systemv1.CreateTagCategoryRequest{
		CategoryCode:   "scene_style",
		CategoryName:   "复用已删分类编码",
		SelectionMode:  1,
		MaxSelectCount: 1,
	})
	assertBizCode(t, err, xerr.TagCategoryCodeDuplicate)
}

// TestTagTree_FullReadDepthAndParentConstraints 验证超过默认页大小的完整树、最大深度及同分类父节点约束。
func TestTagTree_FullReadDepthAndParentConstraints(t *testing.T) {
	exerciseTagTreeConstraints(t, nil)
}

func exerciseTagTreeConstraints(t *testing.T, db *gorm.DB) {
	t.Helper()
	srv, ctx, _, _ := setupTagTestServer(t, db)
	category, err := srv.CreateTagCategory(ctx, &systemv1.CreateTagCategoryRequest{
		CategoryCode: "tree_limits", CategoryName: "树边界", SelectionMode: 2, MaxSelectCount: 20,
	})
	require.NoError(t, err)
	var parent int64
	for i := 0; i < 12; i++ {
		tag, err := srv.CreateTag(ctx, &systemv1.CreateTagRequest{CategoryId: category.Id, TagCode: fmt.Sprintf("root_%d", i), TagName: "根标签"})
		require.NoError(t, err)
		if i == 0 {
			parent = tag.Id
		}
	}
	rootID := parent
	for depth := 2; depth <= 8; depth++ {
		child, err := srv.CreateTag(ctx, &systemv1.CreateTagRequest{CategoryId: category.Id, ParentId: parent, TagCode: fmt.Sprintf("depth_%d", depth), TagName: "深层标签"})
		require.NoError(t, err)
		parent = child.Id
	}
	_, err = srv.CreateTag(ctx, &systemv1.CreateTagRequest{CategoryId: category.Id, ParentId: parent, TagCode: "too_deep", TagName: "超深标签"})
	assertBizCode(t, err, xerr.TagDepthExceeded)
	tree, err := srv.GetTagTree(ctx, &systemv1.GetTagTreeRequest{CategoryId: category.Id})
	require.NoError(t, err)
	require.Len(t, tree.Tree, 12)
	options, err := srv.GetTagOptions(ctx, &systemv1.GetTagOptionsRequest{CategoryId: category.Id})
	require.NoError(t, err)
	assert.Len(t, options.Options, 19)
	another, err := srv.CreateTagCategory(ctx, &systemv1.CreateTagCategoryRequest{
		CategoryCode: "another_tree", CategoryName: "另一分类", SelectionMode: 1, MaxSelectCount: 1,
	})
	require.NoError(t, err)
	_, err = srv.CreateTag(ctx, &systemv1.CreateTagRequest{CategoryId: another.Id, ParentId: rootID, TagCode: "foreign_parent", TagName: "跨分类父节点"})
	assertBizCode(t, err, xerr.TagParentInvalid)
	_, err = srv.ChangeTagCategoryStatus(ctx, &systemv1.ChangeTagCategoryStatusRequest{Id: category.Id, Status: 0, LockVersion: category.LockVersion})
	require.NoError(t, err)
	options, err = srv.GetTagOptions(ctx, &systemv1.GetTagOptionsRequest{CategoryId: category.Id})
	require.NoError(t, err)
	assert.Empty(t, options.Options)
}
