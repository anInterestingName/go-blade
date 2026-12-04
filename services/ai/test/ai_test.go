// Package test 验证 AI 提示词微服务（工单 26–28）的草稿、变量预览、SYSTEM/OWN 访问边界、自动/手工发布、停用、不可变版本快照与历史回滚状态机。
package test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/glebarez/sqlite"
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	aiconfig "github.com/go-blade/services/ai/internal/config"
	aiserver "github.com/go-blade/services/ai/internal/server"
	aisvc "github.com/go-blade/services/ai/internal/svc"
	"github.com/go-blade/services/ai/testkit"
	systestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type systemIdentityClient struct {
	systemv1.SystemServiceClient
	server systemv1.SystemServiceServer
}

func (c systemIdentityClient) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	return c.server.GetUser(ctx, req)
}

func assertPromptBizCode(t *testing.T, err error, expectedCode int) {
	t.Helper()
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "expected gRPC status error: %v", err)
	code, _, isBiz := xerr.ParseGrpcBizError(st.Message())
	require.True(t, isBiz, "expected encoded biz error, got: %s", st.Message())
	assert.Equal(t, expectedCode, code)
}

func newAISQLite(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "ai_prompt.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	return db
}

func setupAITestServer(t *testing.T, db *gorm.DB) (aiv1.AIServiceServer, context.Context, context.Context, context.Context, context.Context, *gorm.DB) {
	t.Helper()
	var srv aiv1.AIServiceServer
	if db == nil {
		db = newAISQLite(t)
		systemServer, err := systestkit.NewEmbeddedSystemServer(db, nil)
		require.NoError(t, err)
		srv, err = testkit.NewEmbeddedAIServer(db, nil, systemIdentityClient{server: systemServer})
		require.NoError(t, err)
	} else {
		systemServer := systestkit.NewSystemServerForExistingSchema(db)
		cfg := aiconfig.Config{}
		disabled := false
		cfg.MQ.Enabled = &disabled
		svcCtx := aisvc.NewServiceContext(cfg)
		svcCtx.DB = db
		svcCtx.SystemClient = systemIdentityClient{server: systemServer}
		srv = aiserver.NewAIServer(svcCtx)
	}

	// 权限菜单种子
	for i, action := range []string{"view", "create", "edit", "copy", "delete", "preview", "publish", "disable", "rollback", "runtime"} {
		require.NoError(t, db.Exec("INSERT INTO blade_menu (id, code, name, category, action, status, is_deleted) VALUES (?, ?, ?, 2, ?, 1, 0)", 7001+i, "fixture_prompt_"+action, action, "ai:prompt:"+action).Error)
	}

	// 租户 A：管理员（ALL + 全部权限含 system-manage）、普通编辑员1（OWN + 无 publish/system-manage）、普通发布员2（OWN + 含 publish/rollback）
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (301, '100001', 'administrator', 'administrator', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (302, '100001', 'editor_own', 'editor_own', 5, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (303, '100001', 'publisher_own', 'publisher_own', 5, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (401, '100002', 'administrator', 'administrator', 1, 0)`).Error)

	// editor_own 拥有 view/create/edit/copy/delete/preview (7001..7006)
	for i, mid := range []int64{7001, 7002, 7003, 7004, 7005, 7006} {
		require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES (?, 302, ?)`, 8100+i, mid).Error)
	}
	// publisher_own 拥有 7001..7010（不含 system-manage）
	for i, mid := range []int64{7001, 7002, 7003, 7004, 7005, 7006, 7007, 7008, 7009, 7010} {
		require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES (?, 303, ?)`, 8200+i, mid).Error)
	}

	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (3001, '100001', 'u3001', 'fixture', '用户', '301', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (3002, '100001', 'u3002', 'fixture', '用户', '302', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (3003, '100001', 'u3003', 'fixture', '用户', '303', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (4001, '100002', 'u4001', 'fixture', '用户', '401', 1, 0)`).Error)

	ctxAdminA := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001", UserID: 3001, RoleID: "301", RoleName: "administrator",
	})
	ctxEditor1 := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001", UserID: 3002, RoleID: "302", RoleName: "editor_own",
	})
	ctxPub2 := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001", UserID: 3003, RoleID: "303", RoleName: "publisher_own",
	})
	ctxAdminB := jwt.WithClaims(tenant.WithTenant(context.Background(), "100002"), &jwt.BladeClaims{
		TenantID: "100002", UserID: 4001, RoleID: "401", RoleName: "administrator",
	})
	return srv, ctxAdminA, ctxEditor1, ctxPub2, ctxAdminB, db
}

func TestAIPrompt_DraftPreviewPublishRollback_FullStateMachine(t *testing.T) {
	exercisePromptWorkflow(t, nil)
}

func exercisePromptWorkflow(t *testing.T, db *gorm.DB) {
	t.Helper()
	srv, ctxAdminA, ctxEditor1, ctxPub2, ctxAdminB, _ := setupAITestServer(t, db)

	varsJSON := `[
		{"name":"userName","displayName":"用户名","type":"TEXT","required":true,"defaultValue":null,"exampleValue":"Alice","maxLength":20},
		{"name":"toneStyle","displayName":"语气","type":"TEXT","required":false,"defaultValue":"礼貌","exampleValue":"正式","maxLength":30},
		{"name":"maxItems","displayName":"条数","type":"NUMBER","required":true,"defaultValue":3,"exampleValue":5},
		{"name":"strictMode","displayName":"严格模式","type":"BOOLEAN","required":true,"defaultValue":false,"exampleValue":true}
	]`

	// 1. 工单 26：无状态预览校验（区分省略键使用默认值、字面量非递归防注入、valid=false 错误返回）
	previewInvalid, err := srv.PreviewPrompt(ctxEditor1, &aiv1.PreviewPromptRequest{
		PromptType:        "TEXT",
		FixedInstruction:  "请用{{toneStyle}}语气回答",
		UserTemplate:      "你好 {{userName}}，列出 {{maxItems}} 条（严格:{{strictMode}}）",
		VariablesJson:     varsJSON,
		TestVariablesJson: `{}`, // userName 必填且无默认值 -> valid=false
	})
	require.NoError(t, err)
	assert.False(t, previewInvalid.Valid)
	assert.Contains(t, previewInvalid.UnresolvedVariables, "userName")

	// 传入含双花括号的测试值，确认非递归字面量替换（不会把值内的 {{maxItems}} 二次展开），省略可选/有默认值的键自动使用默认值
	previewValid, err := srv.PreviewPrompt(ctxEditor1, &aiv1.PreviewPromptRequest{
		PromptType:        "TEXT",
		FixedInstruction:  "请用{{toneStyle}}语气回答",
		UserTemplate:      "你好 {{userName}}，列出 {{maxItems}} 条（严格:{{strictMode}}）",
		VariablesJson:     varsJSON,
		TestVariablesJson: `{"userName":"Bob {{maxItems}}","extraUnused":"x"}`,
	})
	require.NoError(t, err)
	assert.True(t, previewValid.Valid)
	assert.Equal(t, "请用礼貌语气回答", previewValid.FixedInstruction)
	assert.Equal(t, "你好 Bob {{maxItems}}，列出 3 条（严格:false）", previewValid.UserMessage)
	require.Len(t, previewValid.Messages, 2)
	assert.Equal(t, "SYSTEM", previewValid.Messages[0].Role)
	assert.Equal(t, "USER", previewValid.Messages[1].Role)
	assert.NotEmpty(t, previewValid.Warnings, "未定义测试变量应产生警告")

	// 2. SYSTEM 策略保护与 AUTO 发布权限边界
	// 普通编辑员尝试创建 SYSTEM 类型提示词 -> 48017
	_, err = srv.CreatePrompt(ctxPub2, &aiv1.CreatePromptRequest{
		PromptName:       "系统策略越权",
		PromptCode:       "sys_guard_test",
		PromptType:       "SYSTEM",
		PublishMode:      1,
		FixedInstruction: "system only",
		VariablesJson:    "[]",
	})
	assertPromptBizCode(t, err, xerr.PromptSystemPolicyForbidden)

	// 无 publish 权限的 editor1 尝试 AUTO 自动发布 -> PermissionDenied
	_, err = srv.CreatePrompt(ctxEditor1, &aiv1.CreatePromptRequest{
		PromptName:       "无发布权自动发布",
		PromptCode:       "auto_denied",
		PromptType:       "GENERAL",
		PublishMode:      2,
		FixedInstruction: "hello",
		VariablesJson:    "[]",
		ChangeNote:       "init",
	})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. OWN 与 ALL 数据范围边界：editor1 创建草稿，pub2（同租户 OWN）不可见、不可编辑，adminA（同租户 ALL）可见，adminB（跨租户）不可见
	draftE1, err := srv.CreatePrompt(ctxEditor1, &aiv1.CreatePromptRequest{
		PromptName:       "编辑员私有草稿",
		PromptCode:       "editor1_only",
		PromptType:       "GENERAL",
		PublishMode:      1,
		FixedInstruction: "草稿正文",
		VariablesJson:    "[]",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 0, draftE1.Status)

	_, err = srv.GetPromptDetail(ctxPub2, &aiv1.GetPromptDetailRequest{Id: draftE1.Id})
	assertPromptBizCode(t, err, xerr.PromptNotFound)

	_, err = srv.GetPromptDetail(ctxAdminB, &aiv1.GetPromptDetailRequest{Id: draftE1.Id})
	assertPromptBizCode(t, err, xerr.PromptNotFound)

	adminSeeE1, err := srv.GetPromptDetail(ctxAdminA, &aiv1.GetPromptDetailRequest{Id: draftE1.Id})
	require.NoError(t, err)
	assert.Equal(t, "editor1_only", adminSeeE1.Prompt.PromptCode)

	// 4. 工单 27 & 28：pub2 维护自己的提示词 -> 发布 V1 -> 编辑草稿（线上仍保持 V1）-> 发布 V2 -> 停用 -> 回滚至 V1 生成 V3（保留待发布草稿）
	created, err := srv.CreatePrompt(ctxPub2, &aiv1.CreatePromptRequest{
		PromptName:       "合同摘要助手",
		PromptCode:       "  Contract_Summary  ",
		PromptType:       "TEXT",
		PublishMode:      1,
		FixedInstruction: "你是专业法务助手，采用{{toneStyle}}风格。",
		UserTemplate:     "请为 {{userName}} 提取 {{maxItems}} 条要点（严格:{{strictMode}}）",
		VariablesJson:    varsJSON,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 0, created.Status)
	assert.EqualValues(t, 1, created.DraftRevision)
	assert.EqualValues(t, 0, created.LockVersion)

	// 未发布前运行时调用返回 48007
	_, err = srv.RenderPrompt(ctxPub2, &aiv1.RenderPromptRequest{
		Code:          "contract_summary",
		VariablesJson: `{"userName":"张三"}`,
	})
	assertPromptBizCode(t, err, xerr.PromptNotPublished)

	// 发布 V1
	pubV1, err := srv.PublishPrompt(ctxPub2, &aiv1.PublishPromptRequest{
		Id:          created.Id,
		LockVersion: created.LockVersion,
		ChangeNote:  "首次上线 V1",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, pubV1.Status)
	assert.EqualValues(t, 1, pubV1.VersionNo)
	assert.EqualValues(t, 1, pubV1.LockVersion)

	// 已有发布历史后禁止删除（返回 48009）
	_, err = srv.RemovePrompt(ctxPub2, &aiv1.RemovePromptRequest{
		Id:          created.Id,
		LockVersion: pubV1.LockVersion,
	})
	assertPromptBizCode(t, err, xerr.PromptDeleteForbidden)

	// 修改草稿为新内容（draftRevision=2, draftDirty=true），验证运行时仍渲染 V1 快照！
	updDraft2, err := srv.UpdatePrompt(ctxPub2, &aiv1.UpdatePromptRequest{
		Id:               created.Id,
		LockVersion:      pubV1.LockVersion,
		PromptName:       "合同摘要助手V2草稿",
		PromptCode:       "contract_summary",
		PromptType:       "TEXT",
		PublishMode:      1,
		FixedInstruction: "【V2草稿固定指令】{{toneStyle}}",
		UserTemplate:     "【V2草稿模板】{{userName}} - {{maxItems}} - {{strictMode}}",
		VariablesJson:    varsJSON,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, updDraft2.DraftRevision)
	assert.EqualValues(t, 2, updDraft2.LockVersion)

	runtimeDuringDraft, err := srv.RenderPrompt(ctxPub2, &aiv1.RenderPromptRequest{
		Code:          "contract_summary",
		VariablesJson: `{"userName":"李四"}`,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, runtimeDuringDraft.VersionNo)
	assert.Equal(t, "你是专业法务助手，采用礼貌风格。", runtimeDuringDraft.FixedInstruction)

	// 发布 V2
	pubV2, err := srv.PublishPrompt(ctxPub2, &aiv1.PublishPromptRequest{
		Id:          created.Id,
		LockVersion: updDraft2.LockVersion,
		ChangeNote:  "升级为 V2 模板",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, pubV2.VersionNo)

	// 再修改草稿为未发布的第 3 轮编辑（用于验证后续回滚不会覆盖当前草稿）
	updDraft3, err := srv.UpdatePrompt(ctxPub2, &aiv1.UpdatePromptRequest{
		Id:               created.Id,
		LockVersion:      pubV2.LockVersion,
		PromptName:       "合同摘要助手(未发布草稿3)",
		PromptCode:       "contract_summary",
		PromptType:       "TEXT",
		PublishMode:      1,
		FixedInstruction: "【未发布草稿3，回滚后必须保留】{{toneStyle}}",
		UserTemplate:     "草稿3 {{userName}} {{maxItems}} {{strictMode}}",
		VariablesJson:    varsJSON,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 3, updDraft3.DraftRevision)

	// 停用提示词 -> 运行时立即拒绝 (48008)
	disabled, err := srv.DisablePrompt(ctxPub2, &aiv1.DisablePromptRequest{
		Id:          created.Id,
		LockVersion: updDraft3.LockVersion,
		DisableNote: "线上紧急停用",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, disabled.Status)

	_, err = srv.RenderPrompt(ctxPub2, &aiv1.RenderPromptRequest{
		Code:          "contract_summary",
		VariablesJson: `{"userName":"李四"}`,
	})
	assertPromptBizCode(t, err, xerr.PromptDisabled)

	// 查询版本列表（倒序 V2, V1）
	verList, err := srv.ListPromptVersions(ctxPub2, &aiv1.ListPromptVersionsRequest{
		PromptId: created.Id,
		Current:  1,
		Size:     10,
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, verList.Total)
	assert.EqualValues(t, 2, verList.Records[0].VersionNo)
	assert.EqualValues(t, 1, verList.Records[1].VersionNo)
	assert.Len(t, verList.Records[1].ContentHash, 64)

	// 尝试回滚到当前生效版本 V2 -> 48010
	_, err = srv.RollbackPrompt(ctxPub2, &aiv1.RollbackPromptRequest{
		Id:              created.Id,
		TargetVersionId: pubV2.VersionId,
		LockVersion:     disabled.LockVersion,
		ChangeNote:      "非法回滚当前版本",
	})
	assertPromptBizCode(t, err, xerr.PromptRollbackTargetInvalid)

	// 回滚到历史版本 V1 -> 生成不可变新版本 V3 (source_type=2, source_version_id=V1)，恢复已发布态，且当前草稿3不被覆盖！
	rolledBack, err := srv.RollbackPrompt(ctxPub2, &aiv1.RollbackPromptRequest{
		Id:              created.Id,
		TargetVersionId: pubV1.VersionId,
		LockVersion:     disabled.LockVersion,
		ChangeNote:      "回滚恢复到稳定版 V1",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, rolledBack.Status)
	assert.EqualValues(t, 3, rolledBack.VersionNo)

	detailAfterRollback, err := srv.GetPromptDetail(ctxPub2, &aiv1.GetPromptDetailRequest{Id: created.Id})
	require.NoError(t, err)
	assert.EqualValues(t, 3, detailAfterRollback.Prompt.CurrentVersionNo)
	assert.True(t, detailAfterRollback.Prompt.DraftDirty, "回滚后应保留待发布草稿标记")
	assert.Contains(t, detailAfterRollback.Prompt.FixedInstruction, "【未发布草稿3，回滚后必须保留】")
	require.NotNil(t, detailAfterRollback.Prompt.CurrentVersion)
	assert.EqualValues(t, 2, detailAfterRollback.Prompt.CurrentVersion.SourceType)
	assert.EqualValues(t, pubV1.VersionId, detailAfterRollback.Prompt.CurrentVersion.SourceVersionId)

	// 运行时此时使用 V3（内容与 V1 一致）
	runtimeAfterRollback, err := srv.RenderPrompt(ctxPub2, &aiv1.RenderPromptRequest{
		Code:          "contract_summary",
		VariablesJson: `{"userName":"王五"}`,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 3, runtimeAfterRollback.VersionNo)
	assert.Equal(t, "你是专业法务助手，采用礼貌风格。", runtimeAfterRollback.FixedInstruction)

	// 5. AUTO 自动发布模式：保存即原子生成 V1，且拒绝调用独立手工发布接口 (48014)，复制结果强制降为 MANUAL 草稿
	autoCreated, err := srv.CreatePrompt(ctxPub2, &aiv1.CreatePromptRequest{
		PromptName:       "自动发布图像提示词",
		PromptCode:       "auto_img_prompt",
		PromptType:       "IMAGE",
		PublishMode:      2,
		FixedInstruction: "cinematic lighting",
		VariablesJson:    "[]",
		ChangeNote:       "创建并自动发布 V1",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, autoCreated.Status)
	assert.EqualValues(t, 1, autoCreated.VersionNo)
	assert.EqualValues(t, 1, autoCreated.LockVersion)

	_, err = srv.PublishPrompt(ctxPub2, &aiv1.PublishPromptRequest{
		Id:          autoCreated.Id,
		LockVersion: autoCreated.LockVersion,
		ChangeNote:  "AUTO模式不允许独立手工发布",
	})
	assertPromptBizCode(t, err, xerr.PromptPublishModeConflict)

	copied, err := srv.CopyPrompt(ctxPub2, &aiv1.CopyPromptRequest{
		SourcePromptId: autoCreated.Id,
		PromptName:     "自动发布副本",
		PromptCode:     "auto_img_copy",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 0, copied.Status, "复制出的新提示词必须为草稿态")
	assert.EqualValues(t, 1, copied.PublishMode, "复制出的新提示词必须固定为普通发布 MANUAL")
}

// TestAIPrompt_ConcurrentPublicationAndRollback 验证相同锁版本并发发布或编辑/回滚时只接受一次提交。
func TestAIPrompt_ConcurrentPublicationAndRollback(t *testing.T) {
	exercisePromptConcurrency(t, nil)
}

func exercisePromptConcurrency(t *testing.T, db *gorm.DB) {
	t.Helper()
	srv, ctx, _, _, _, _ := setupAITestServer(t, db)
	draft, err := srv.CreatePrompt(ctx, &aiv1.CreatePromptRequest{
		PromptName: "并发草稿", PromptCode: "concurrency", PromptType: "TEXT",
		PublishMode: 1, UserTemplate: "第一版", VariablesJson: "[]",
	})
	require.NoError(t, err)
	start := make(chan struct{})
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			_, err := srv.PublishPrompt(ctx, &aiv1.PublishPromptRequest{Id: draft.Id, LockVersion: draft.LockVersion, ChangeNote: "并发发布"})
			results <- err
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first == nil {
		assertPromptBizCode(t, second, xerr.PromptConflict)
	} else {
		require.NoError(t, second)
		assertPromptBizCode(t, first, xerr.PromptConflict)
	}
	versions, err := srv.ListPromptVersions(ctx, &aiv1.ListPromptVersionsRequest{PromptId: draft.Id})
	require.NoError(t, err)
	require.EqualValues(t, 1, versions.Total)
	v1 := versions.Records[0]
	detail, err := srv.GetPromptDetail(ctx, &aiv1.GetPromptDetailRequest{Id: draft.Id})
	require.NoError(t, err)
	updated, err := srv.UpdatePrompt(ctx, &aiv1.UpdatePromptRequest{
		Id: draft.Id, LockVersion: detail.Prompt.LockVersion, PromptCode: "concurrency",
		PromptName: "并发草稿", PromptType: "TEXT", PublishMode: 1, UserTemplate: "第二版", VariablesJson: "[]",
	})
	require.NoError(t, err)
	published, err := srv.PublishPrompt(ctx, &aiv1.PublishPromptRequest{Id: draft.Id, LockVersion: updated.LockVersion, ChangeNote: "第二版"})
	require.NoError(t, err)
	start = make(chan struct{})
	go func() {
		<-start
		_, err := srv.RollbackPrompt(ctx, &aiv1.RollbackPromptRequest{Id: draft.Id, LockVersion: published.LockVersion, TargetVersionId: v1.Id, ChangeNote: "并发回滚"})
		results <- err
	}()
	go func() {
		<-start
		_, err := srv.UpdatePrompt(ctx, &aiv1.UpdatePromptRequest{
			Id: draft.Id, LockVersion: published.LockVersion, PromptCode: "concurrency",
			PromptName: "新草稿", PromptType: "TEXT", PublishMode: 1, UserTemplate: "保留的第三版草稿", VariablesJson: "[]",
		})
		results <- err
	}()
	close(start)
	first, second = <-results, <-results
	if first == nil {
		assertPromptBizCode(t, second, xerr.PromptConflict)
	} else {
		require.NoError(t, second)
		assertPromptBizCode(t, first, xerr.PromptConflict)
	}
	snapshot, err := srv.GetPromptVersionDetail(ctx, &aiv1.GetPromptVersionDetailRequest{PromptId: draft.Id, VersionId: v1.Id})
	require.NoError(t, err)
	assert.Equal(t, v1.ContentHash, snapshot.Version.ContentHash)
	assert.Equal(t, "第一版", snapshot.Version.UserTemplate)
}

// TestAIPrompt_IdentityRevocation 验证旧 Claims 不能恢复被撤销权限，actions 与实时权限一致。
func TestAIPrompt_IdentityRevocation(t *testing.T) {
	exercisePromptRevocation(t, nil)
}

func exercisePromptRevocation(t *testing.T, source *gorm.DB) {
	t.Helper()
	srv, _, editor, _, _, db := setupAITestServer(t, source)
	draft, err := srv.CreatePrompt(editor, &aiv1.CreatePromptRequest{
		PromptName: "本人草稿", PromptCode: "revoke", PromptType: "TEXT",
		PublishMode: 1, UserTemplate: "原文", VariablesJson: "[]",
	})
	require.NoError(t, err)
	require.NoError(t, db.Exec("DELETE FROM blade_role_menu WHERE role_id = 302 AND menu_id = 7003").Error)
	detail, err := srv.GetPromptDetail(editor, &aiv1.GetPromptDetailRequest{Id: draft.Id})
	require.NoError(t, err)
	assert.False(t, detail.Prompt.Actions.Editable)
	forged := *jwt.FromClaims(editor)
	forged.RoleName = "administrator"
	_, err = srv.UpdatePrompt(jwt.WithClaims(editor, &forged), &aiv1.UpdatePromptRequest{Id: draft.Id, LockVersion: draft.LockVersion})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
	require.NoError(t, db.Exec("UPDATE blade_user SET status = 2 WHERE id = 3002").Error)
	_, err = srv.ListPrompts(editor, &aiv1.ListPromptsRequest{})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

// TestAIPrompt_RollbackCannotRestoreProtectedSystemContent 验证历史 SYSTEM 快照也要求系统策略权限。
func TestAIPrompt_RollbackCannotRestoreProtectedSystemContent(t *testing.T) {
	exercisePromptProtectedHistory(t, nil)
}

func exercisePromptProtectedHistory(t *testing.T, source *gorm.DB) {
	t.Helper()
	srv, admin, _, publisher, _, db := setupAITestServer(t, source)
	created, err := srv.CreatePrompt(admin, &aiv1.CreatePromptRequest{
		PromptName: "受保护快照", PromptCode: "protected_history", PromptType: "SYSTEM",
		PublishMode: 1, FixedInstruction: "系统策略", VariablesJson: "[]",
	})
	require.NoError(t, err)
	v1, err := srv.PublishPrompt(admin, &aiv1.PublishPromptRequest{Id: created.Id, LockVersion: created.LockVersion, ChangeNote: "系统版本"})
	require.NoError(t, err)
	draft, err := srv.UpdatePrompt(admin, &aiv1.UpdatePromptRequest{
		Id: created.Id, LockVersion: v1.LockVersion, PromptName: "普通内容", PromptCode: "protected_history",
		PromptType: "TEXT", PublishMode: 1, UserTemplate: "普通文本", VariablesJson: "[]",
	})
	require.NoError(t, err)
	v2, err := srv.PublishPrompt(admin, &aiv1.PublishPromptRequest{Id: created.Id, LockVersion: draft.LockVersion, ChangeNote: "普通版本"})
	require.NoError(t, err)
	require.NoError(t, db.Exec("UPDATE blade_role SET data_scope_type = 1 WHERE id = 303").Error)
	_, err = srv.RollbackPrompt(publisher, &aiv1.RollbackPromptRequest{
		Id: created.Id, TargetVersionId: v1.VersionId, LockVersion: v2.LockVersion, ChangeNote: "尝试恢复系统策略",
	})
	assertPromptBizCode(t, err, xerr.PromptSystemPolicyForbidden)
	detail, err := srv.GetPromptDetail(admin, &aiv1.GetPromptDetailRequest{Id: created.Id})
	require.NoError(t, err)
	assert.EqualValues(t, v2.VersionId, detail.Prompt.CurrentVersionId)
}
