// Package test 验证 AI 提示词 L2 prompt_meta、L1+L2 prompt_ver、L0 编译 AST 与 ListPrompts/RenderPrompt 列裁剪。
package test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	aiconfig "github.com/go-blade/services/ai/internal/config"
	"github.com/go-blade/services/ai/internal/model"
	aiserver "github.com/go-blade/services/ai/internal/server"
	aisvc "github.com/go-blade/services/ai/internal/svc"
	systestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type sqlQueryRecord struct {
	table string
	sql   string
}

type sqlQueryRecorder struct {
	mu      sync.Mutex
	queries []sqlQueryRecord
}

func (r *sqlQueryRecorder) record(table, sql string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queries = append(r.queries, sqlQueryRecord{table: table, sql: sql})
}

func (r *sqlQueryRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queries = nil
}

func (r *sqlQueryRecorder) snapshotForTablePrefix(prefix string) []sqlQueryRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []sqlQueryRecord
	for _, q := range r.queries {
		if strings.HasPrefix(q.table, prefix) || strings.Contains(q.sql, prefix) {
			out = append(out, q)
		}
	}
	return out
}

func attachPromptQueryRecorder(t *testing.T, db *gorm.DB) *sqlQueryRecorder {
	t.Helper()
	rec := &sqlQueryRecorder{}
	cbName := "ai_test_sql_recorder"
	require.NoError(t, db.Callback().Query().After("gorm:query").Register(cbName, func(tx *gorm.DB) {
		if tx == nil || tx.Statement == nil {
			return
		}
		rec.record(tx.Statement.Table, tx.Statement.SQL.String())
	}))
	return rec
}

func setupCachedAIServers(t *testing.T) (aiv1.AIServiceServer, aiv1.AIServiceServer, context.Context, *gorm.DB, *miniredis.Miniredis, *sqlQueryRecorder) {
	t.Helper()
	mr := miniredis.RunT(t)
	hostPort := strings.Split(mr.Addr(), ":")
	require.Len(t, hostPort, 2)

	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "ai_cache.db")), &gorm.Config{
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

	systemServer, err := systestkit.NewEmbeddedSystemServer(db, nil)
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&model.Prompt{}, &model.PromptVersion{}))

	disabled := false
	cfg := aiconfig.Config{}
	cfg.MQ.Enabled = &disabled
	cfg.Redis = pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType}

	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	svcCtx1 := aisvc.NewServiceContext(cfg)
	require.NotNil(t, svcCtx1.Redis, "ServiceContext.Redis 必须保留 InitRedis 返回值")
	svcCtx1.DB = db
	svcCtx1.SystemClient = systemIdentityClient{server: systemServer}
	srv1 := aiserver.NewAIServer(svcCtx1)

	svcCtx2 := aisvc.NewServiceContext(cfg)
	require.NotNil(t, svcCtx2.Redis)
	svcCtx2.DB = db
	svcCtx2.SystemClient = systemIdentityClient{server: systemServer}
	srv2 := aiserver.NewAIServer(svcCtx2)

	// 权限与角色种子
	for i, action := range []string{"view", "create", "edit", "copy", "delete", "preview", "publish", "disable", "rollback", "runtime"} {
		require.NoError(t, db.Exec("INSERT INTO blade_menu (id, code, name, category, action, status, is_deleted) VALUES (?, ?, ?, 2, ?, 1, 0)",
			7101+i, "fixture_prompt_cache_"+action, action, "ai:prompt:"+action).Error)
	}
	require.NoError(t, db.Exec(`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (311, '100001', 'administrator', 'administrator', 1, 0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (3101, '100001', 'u3101', 'fixture', '管理员', '311', 1, 0)`).Error)

	ctxAdmin := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001", UserID: 3101, RoleID: "311", RoleName: "administrator",
	})

	recorder := attachPromptQueryRecorder(t, db)
	return srv1, srv2, ctxAdmin, db, mr, recorder
}

func promptMetaRedisKey(tenantID, code string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(code))))
	return fmt.Sprintf("blade:ai:prompt_meta:{%s}:%s", tenantID, hex.EncodeToString(sum[:]))
}

func promptVerRedisKey(tenantID string, verID int64) string {
	return fmt.Sprintf("blade:ai:prompt_ver:{%s}:%d", tenantID, verID)
}

func TestAIPrompt_TieredCache_RenderWarmHitZeroDB_AndCrossReplicaInvalidation(t *testing.T) {
	srv1, srv2, ctxAdmin, _, mr, rec := setupCachedAIServers(t)

	varsJSON := `[{"name":"userName","displayName":"用户名","type":"TEXT","required":true,"defaultValue":null,"exampleValue":"Alice","maxLength":50}]`
	largeFixed := "固定指令 {{userName}} " + strings.Repeat("A", 512)
	largeUser := "用户输入 {{userName}} " + strings.Repeat("B", 512)

	// 1. 负缓存验证：不存在的编码第一次查询走 DB，第二次热命中返回 48001 且 0 AI DB 查询；随后 CreatePrompt(AUTO) 立即清除负缓存。
	rec.reset()
	_, err := srv1.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{Code: "newly_created_auto", VariablesJson: `{}`})
	assertPromptBizCode(t, err, xerr.PromptNotFound)
	assert.Len(t, rec.snapshotForTablePrefix("blade_ai_prompt"), 1)
	assert.True(t, mr.Exists(promptMetaRedisKey("100001", "newly_created_auto")))

	rec.reset()
	_, err = srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{Code: "newly_created_auto", VariablesJson: `{}`})
	assertPromptBizCode(t, err, xerr.PromptNotFound)
	assert.Empty(t, rec.snapshotForTablePrefix("blade_ai_prompt"), "负缓存热命中不得回源 AI DB")

	autoCreated, err := srv1.CreatePrompt(ctxAdmin, &aiv1.CreatePromptRequest{
		PromptName:       "自动发布缓存测试",
		PromptCode:       "newly_created_auto",
		PromptType:       "TEXT",
		PublishMode:      2,
		FixedInstruction: largeFixed,
		UserTemplate:     largeUser,
		VariablesJson:    varsJSON,
		ChangeNote:       "auto V1",
	})
	require.NoError(t, err)
	assert.False(t, mr.Exists(promptMetaRedisKey("100001", "newly_created_auto")), "CreatePrompt 后必须立即失效 prompt_meta 负缓存")

	// 2. 冷加载 -> 填充 L2 prompt_meta + L1/L2 prompt_ver + L0 AST。
	rec.reset()
	coldResp, err := srv1.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
		Code:          "newly_created_auto",
		VariablesJson: `{"userName":"张三"}`,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, coldResp.GetVersionNo())
	assert.Contains(t, coldResp.GetUserMessage(), "用户输入 张三")
	promptQueries := rec.snapshotForTablePrefix("blade_ai_prompt")
	require.Len(t, promptQueries, 2, "冷加载应仅查询 prompt 主表与 version 表各 1 次")
	// 验证 RenderPrompt 查询 blade_ai_prompt 时显式排除了大文本列。
	assert.NotContains(t, promptQueries[0].sql, "fixed_instruction")
	assert.NotContains(t, promptQueries[0].sql, "user_template")
	assert.NotContains(t, promptQueries[0].sql, "variable_schema")
	assert.True(t, mr.Exists(promptMetaRedisKey("100001", "newly_created_auto")))
	assert.True(t, mr.Exists(promptVerRedisKey("100001", autoCreated.GetVersionId())))

	// 3. 热命中 RenderPrompt：触发 0 次 AI DB 查询（L2 prompt_meta + L1 prompt_ver + L0 AST）。
	rec.reset()
	for i := 0; i < 3; i++ {
		warmResp, warmErr := srv1.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
			Code:          "newly_created_auto",
			VariablesJson: `{"userName":"李四"}`,
		})
		require.NoError(t, warmErr)
		assert.EqualValues(t, 1, warmResp.GetVersionNo())
		assert.Contains(t, warmResp.GetUserMessage(), "用户输入 李四")
	}
	assert.Empty(t, rec.snapshotForTablePrefix("blade_ai_prompt"), "RenderPrompt 热命中必须触发 0 次 AI DB 查询")

	// 删除 Redis 中的 prompt_ver 键，验证 srv1 的 L1 缓存仍可直接命中且 0 DB 查询。
	mr.Del(promptVerRedisKey("100001", autoCreated.GetVersionId()))
	rec.reset()
	l1Resp, err := srv1.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
		Code:          "newly_created_auto",
		VariablesJson: `{"userName":"王五"}`,
	})
	require.NoError(t, err)
	assert.Contains(t, l1Resp.GetUserMessage(), "用户输入 王五")
	assert.Empty(t, rec.snapshotForTablePrefix("blade_ai_prompt"), "prompt_ver L1 命中不得回源 DB")

	// 4. UpdatePrompt (AUTO 模式) -> 立即失效 L2 prompt_meta，副节点 srv2 零延迟看到 V2。
	updAuto, err := srv1.UpdatePrompt(ctxAdmin, &aiv1.UpdatePromptRequest{
		Id:               autoCreated.GetId(),
		LockVersion:      autoCreated.GetLockVersion(),
		PromptName:       "自动发布缓存测试V2",
		PromptCode:       "newly_created_auto",
		PromptType:       "TEXT",
		PublishMode:      2,
		FixedInstruction: "V2 固定 {{userName}}",
		UserTemplate:     "V2 用户 {{userName}}",
		VariablesJson:    varsJSON,
		ChangeNote:       "auto V2",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, updAuto.GetVersionNo())
	assert.False(t, mr.Exists(promptMetaRedisKey("100001", "newly_created_auto")))

	v2Resp, err := srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
		Code:          "newly_created_auto",
		VariablesJson: `{"userName":"赵六"}`,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, v2Resp.GetVersionNo())
	assert.Equal(t, "V2 用户 赵六", v2Resp.GetUserMessage())

	// 5. DisablePrompt -> 副节点 srv2 立即拒绝（prompt_meta 无 L1，0 延迟生效）。
	disabled, err := srv1.DisablePrompt(ctxAdmin, &aiv1.DisablePromptRequest{
		Id:          autoCreated.GetId(),
		LockVersion: updAuto.GetLockVersion(),
		DisableNote: "临时停用",
	})
	require.NoError(t, err)
	_, err = srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
		Code:          "newly_created_auto",
		VariablesJson: `{"userName":"赵六"}`,
	})
	assertPromptBizCode(t, err, xerr.PromptDisabled)

	// 6. RollbackPrompt -> 恢复至 V1 生成 V3，副节点 srv2 立即渲染 V3。
	rolled, err := srv1.RollbackPrompt(ctxAdmin, &aiv1.RollbackPromptRequest{
		Id:              autoCreated.GetId(),
		TargetVersionId: autoCreated.GetVersionId(),
		LockVersion:     disabled.GetLockVersion(),
		ChangeNote:      "回滚到 V1",
	})
	require.NoError(t, err)
	assert.EqualValues(t, 3, rolled.GetVersionNo())

	v3Resp, err := srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
		Code:          "newly_created_auto",
		VariablesJson: `{"userName":"孙七"}`,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 3, v3Resp.GetVersionNo())
	assert.Contains(t, v3Resp.GetUserMessage(), "用户输入 孙七")

	// 7. 手工模式 PublishPrompt 与未发布草稿 RemovePrompt 均精确失效 prompt_meta。
	manualCreated, err := srv1.CreatePrompt(ctxAdmin, &aiv1.CreatePromptRequest{
		PromptName:       "手工发布与删除测试",
		PromptCode:       "manual_cache_prompt",
		PromptType:       "TEXT",
		PublishMode:      1,
		FixedInstruction: "手工固定 {{userName}}",
		UserTemplate:     "手工模板 {{userName}}",
		VariablesJson:    varsJSON,
	})
	require.NoError(t, err)
	_, err = srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
		Code:          "manual_cache_prompt",
		VariablesJson: `{"userName":"测试"}`,
	})
	assertPromptBizCode(t, err, xerr.PromptNotPublished)

	pubManual, err := srv1.PublishPrompt(ctxAdmin, &aiv1.PublishPromptRequest{
		Id:          manualCreated.GetId(),
		LockVersion: manualCreated.GetLockVersion(),
		ChangeNote:  "手工发布 V1",
	})
	require.NoError(t, err)
	assert.False(t, mr.Exists(promptMetaRedisKey("100001", "manual_cache_prompt")))

	manualResp, err := srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{
		Code:          "manual_cache_prompt",
		VariablesJson: `{"userName":"测试"}`,
	})
	require.NoError(t, err)
	assert.EqualValues(t, pubManual.GetVersionNo(), manualResp.GetVersionNo())

	// 未发布草稿：先触发一次 RenderPrompt 缓存 Draft 状态，再 RemovePrompt，确认 srv2 立即返回 PromptNotFound。
	draftOnly, err := srv1.CreatePrompt(ctxAdmin, &aiv1.CreatePromptRequest{
		PromptName:       "待删除草稿",
		PromptCode:       "draft_remove_cache",
		PromptType:       "GENERAL",
		PublishMode:      1,
		FixedInstruction: "draft body",
		VariablesJson:    "[]",
	})
	require.NoError(t, err)
	_, err = srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{Code: "draft_remove_cache", VariablesJson: `{}`})
	assertPromptBizCode(t, err, xerr.PromptNotPublished)

	_, err = srv1.RemovePrompt(ctxAdmin, &aiv1.RemovePromptRequest{
		Id:          draftOnly.GetId(),
		LockVersion: draftOnly.GetLockVersion(),
	})
	require.NoError(t, err)
	_, err = srv2.RenderPrompt(ctxAdmin, &aiv1.RenderPromptRequest{Code: "draft_remove_cache", VariablesJson: `{}`})
	assertPromptBizCode(t, err, xerr.PromptNotFound)
}

func TestAIPrompt_ListPrompts_OmitsLargeTextColumns(t *testing.T) {
	srv1, _, ctxAdmin, _, _, rec := setupCachedAIServers(t)

	_, err := srv1.CreatePrompt(ctxAdmin, &aiv1.CreatePromptRequest{
		PromptName:       "列表裁剪测试",
		PromptCode:       "list_select_trim",
		PromptType:       "TEXT",
		PublishMode:      1,
		FixedInstruction: strings.Repeat("LARGE_FIXED_", 100),
		UserTemplate:     strings.Repeat("LARGE_USER_", 100),
		VariablesJson:    `[{"name":"x","displayName":"X","type":"TEXT","required":false}]`,
	})
	require.NoError(t, err)

	rec.reset()
	listResp, err := srv1.ListPrompts(ctxAdmin, &aiv1.ListPromptsRequest{
		Current: 1,
		Size:    10,
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, listResp.GetTotal())
	require.Len(t, listResp.GetRecords(), 1)
	assert.Equal(t, "list_select_trim", listResp.GetRecords()[0].GetPromptCode())
	assert.Equal(t, "列表裁剪测试", listResp.GetRecords()[0].GetPromptName())
	require.NotNil(t, listResp.GetRecords()[0].GetActions())
	assert.True(t, listResp.GetRecords()[0].GetActions().GetEditable())
	assert.True(t, listResp.GetRecords()[0].GetActions().GetRemovable())

	queries := rec.snapshotForTablePrefix("blade_ai_prompt")
	require.Len(t, queries, 2, "ListPrompts 应执行 1 次 Count + 1 次列表查询")
	listSQL := queries[1].sql
	assert.NotContains(t, listSQL, "fixed_instruction", "ListPrompts 不得查询大文本列 fixed_instruction")
	assert.NotContains(t, listSQL, "user_template", "ListPrompts 不得查询大文本列 user_template")
	assert.NotContains(t, listSQL, "variable_schema", "ListPrompts 不得查询大文本列 variable_schema")
}
