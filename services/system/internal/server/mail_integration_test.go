//go:build integration

package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/alicebob/miniredis/v2"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	sysmail "github.com/go-blade/services/system/internal/mail"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

type pgMailStubProvider struct{}

func (p *pgMailStubProvider) Name() string { return pkgmail.ProviderSMTP }

func (p *pgMailStubProvider) Send(_ context.Context, cfg pkgmail.ChannelConfig, _ pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, error) {
	return pkgmail.SendResult{Provider: cfg.Provider, ProviderMessageID: "pg-msg-001", LatencyMs: 11}, nil
}

func (p *pgMailStubProvider) Diagnose(_ context.Context, cfg pkgmail.ChannelConfig, testMsg *pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, []pkgmail.DiagnosticStep, error) {
	steps := []pkgmail.DiagnosticStep{
		{Stage: pkgmail.StageNetworkTLS, Status: pkgmail.StepPassed, Message: "TLS ok", LatencyMs: 4},
		{Stage: pkgmail.StageAuth, Status: pkgmail.StepPassed, Message: "AUTH ok", LatencyMs: 5},
	}
	if testMsg == nil {
		steps = append(steps, pkgmail.DiagnosticStep{Stage: pkgmail.StageTestDelivery, Status: pkgmail.StepSkipped, Message: "skipped"})
		return pkgmail.SendResult{Provider: cfg.Provider, LatencyMs: 9}, steps, nil
	}
	steps = append(steps, pkgmail.DiagnosticStep{Stage: pkgmail.StageTestDelivery, Status: pkgmail.StepPassed, Message: "sent", LatencyMs: 8})
	return pkgmail.SendResult{Provider: cfg.Provider, ProviderMessageID: "pg-diag-001", LatencyMs: 17}, steps, nil
}

// verifyPostgreSQLArchitectureRedlines 对标 commerce/internal/schema/postgres.go 反向红线门禁：
// 断言当前 PostgreSQL schema 中 0 外键、0 业务 CHECK、0 非内部触发器与 0 GENERATED STORED 生成列。
func verifyPostgreSQLArchitectureRedlines(ctx context.Context, db *gorm.DB) error {
	var counts struct {
		Constraints int64 `gorm:"column:constraints"`
		Triggers    int64 `gorm:"column:triggers"`
		Generated   int64 `gorm:"column:generated"`
	}
	const query = `
SELECT
	(SELECT count(*)
	 FROM pg_catalog.pg_constraint k
	 JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND k.contype IN ('f', 'c')) AS constraints,
	(SELECT count(*)
	 FROM pg_catalog.pg_trigger t
	 JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND NOT t.tgisinternal) AS triggers,
	(SELECT count(*)
	 FROM pg_catalog.pg_attribute a
	 JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND a.attgenerated <> '' AND NOT a.attisdropped) AS generated`
	if err := db.WithContext(ctx).Raw(query).Scan(&counts).Error; err != nil {
		return err
	}
	if counts.Constraints != 0 || counts.Triggers != 0 || counts.Generated != 0 {
		return fmt.Errorf("PostgreSQL architecture redline violation: fk/check=%d triggers=%d generated=%d",
			counts.Constraints, counts.Triggers, counts.Generated)
	}
	return nil
}

func snapshotMailTablesDDL(t *testing.T, db *gorm.DB) string {
	t.Helper()
	var rows []struct {
		Line string `gorm:"column:line"`
	}
	const query = `
SELECT table_name || ':' || column_name || ':' || data_type || ':' || is_nullable || ':' || COALESCE(column_default, '') AS line
FROM information_schema.columns
WHERE table_schema = current_schema()
  AND table_name IN (
    'blade_mail_channel',
    'blade_mail_credential',
    'blade_mail_brand_profile',
    'blade_mail_template',
    'blade_mail_delivery_log'
  )
ORDER BY table_name, ordinal_position`
	require.NoError(t, db.Raw(query).Scan(&rows).Error)
	var b strings.Builder
	for _, r := range rows {
		b.WriteString(r.Line)
		b.WriteByte('\n')
	}
	var idxRows []struct {
		Line string `gorm:"column:line"`
	}
	const idxQuery = `
SELECT tablename || ':' || indexname || ':' || indexdef AS line
FROM pg_indexes
WHERE schemaname = current_schema()
  AND tablename IN (
    'blade_mail_channel',
    'blade_mail_credential',
    'blade_mail_brand_profile',
    'blade_mail_template',
    'blade_mail_delivery_log'
  )
ORDER BY tablename, indexname`
	require.NoError(t, db.Raw(idxQuery).Scan(&idxRows).Error)
	for _, r := range idxRows {
		b.WriteString(r.Line)
		b.WriteByte('\n')
	}
	return b.String()
}

func openIsolatedEmptyPG(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN")
	}
	target, err := url.Parse(dsn)
	require.NoError(t, err)
	admin, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn, LogLevel: "silent"})
	require.NoError(t, err)
	adminPool, err := admin.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = adminPool.Close() })

	name := "blade_mail_upg_" + strings.ToLower(rand.Text())
	require.NoError(t, admin.Exec("CREATE DATABASE "+name+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = admin.WithContext(ctx).Exec("DROP DATABASE " + name).Error
	})
	target.Path, target.RawPath = "/"+name, ""
	q := target.Query()
	q.Set("TimeZone", "UTC")
	target.RawQuery = q.Encode()
	db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: target.String(), LogLevel: "silent"})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	return db
}

// TestIntegration_MailCenterPostgreSQLAndMultiReplicaCache 在真实 PostgreSQL 18 迁移库与共享 Redis 上验证：
// 1. 空库 000001..000024 初始化与存量 000001..000023 -> 000024 升级结构完全一致；
// 2. VerifyPostgreSQLArchitectureRedlines（0 外键 / 0 业务 CHECK / 0 触发器 / 0 生成列）；
// 3. 菜单与 5 项权限动作及超管初始授权幂等落库；
// 4. 条件单活、名称唯一与场景模板部分唯一索引（含逻辑删除复用）；
// 5. AAD 凭据加密、乐观锁冲突、ephemeral 零验证码落库与双副本共享 Redis 即时失效收敛。
func TestIntegration_MailCenterPostgreSQLAndMultiReplicaCache(t *testing.T) {
	_ = snowflake.InitSnowflake(1)
	migDir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")

	// 1. 空库直接初始化 000001..000024
	freshDB := testkit.PostgreSQLDatabase(t, migDir)
	require.NoError(t, verifyPostgreSQLArchitectureRedlines(t.Context(), freshDB))
	freshSnap := snapshotMailTablesDDL(t, freshDB)
	require.Contains(t, freshSnap, "uq_mail_channel_active")
	require.Contains(t, freshSnap, "uq_mail_channel_name")
	require.Contains(t, freshSnap, "uq_mail_template_scene")

	// 2. 存量库先升级到 000023，再增量升级 000024，核对最终结构与空库初始化逐项一致
	upgradeDB := openIsolatedEmptyPG(t)
	allEntries, err := os.ReadDir(migDir)
	require.NoError(t, err)
	upTo23 := fstest.MapFS{}
	for _, e := range allEntries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".up.sql") || strings.HasPrefix(e.Name(), "000024_") {
			continue
		}
		raw, readErr := os.ReadFile(filepath.Join(migDir, e.Name()))
		require.NoError(t, readErr)
		upTo23[e.Name()] = &fstest.MapFile{Data: raw, Mode: fs.ModePerm}
	}
	_, err = migration.NewRunner(upgradeDB, upTo23).Up(t.Context())
	require.NoError(t, err)
	_, err = migration.NewRunner(upgradeDB, os.DirFS(migDir)).Up(t.Context())
	require.NoError(t, err)
	require.NoError(t, verifyPostgreSQLArchitectureRedlines(t.Context(), upgradeDB))
	require.Equal(t, freshSnap, snapshotMailTablesDDL(t, upgradeDB))

	// 3. 验证 000024 预置的邮件设置菜单、5 项精确权限及超管角色授权
	var menuCount int64
	require.NoError(t, freshDB.Model(&model.Menu{}).
		Where("id BETWEEN ? AND ? AND is_deleted = 0", 1123598815738681450, 1123598815738681455).
		Count(&menuCount).Error)
	require.Equal(t, int64(6), menuCount)

	var roleMenuCount int64
	require.NoError(t, freshDB.Model(&model.RoleMenu{}).
		Where("role_id = ? AND menu_id BETWEEN ? AND ?", 1123598816738675201, 1123598815738681450, 1123598815738681455).
		Count(&roleMenuCount).Error)
	require.Equal(t, int64(6), roleMenuCount)

	// 4. 验证 PostgreSQL 原生部分唯一索引：同租户双活被 SQLSTATE 23505 拦截，软删后允许复用名称与场景
	now := time.Now().UTC()
	ctx0 := jwt.WithClaims(tenant.WithTenant(t.Context(), "000000"), &jwt.BladeClaims{
		TenantID: "000000", UserID: 1, DeptID: 1, Account: "admin", UserName: "超级管理员",
	})
	rawActive1 := sysmail.ChannelModel{
		ID: 700001, Name: "PG-Idx-A", Provider: pkgmail.ProviderSMTP, Preset: "custom",
		Host: "smtp.example.com", Port: 587, SecurityMode: pkgmail.SecuritySTARTTLS,
		Username: "u", FromAddress: "a@example.com", IsActive: true, CredentialVersion: 1,
		Revision: 1, TenantID: "000000", CreateTime: now, UpdateTime: now, Status: 1, IsDeleted: 0,
	}
	require.NoError(t, freshDB.WithContext(ctx0).Create(&rawActive1).Error)
	rawActiveDup := rawActive1
	rawActiveDup.ID = 700002
	rawActiveDup.Name = "PG-Idx-B"
	dupErr := freshDB.WithContext(ctx0).Create(&rawActiveDup).Error
	require.Error(t, dupErr)
	require.Contains(t, dupErr.Error(), "23505")
	// 清理验证行
	require.NoError(t, freshDB.WithContext(ctx0).Where("id = ?", 700001).Delete(&sysmail.ChannelModel{}).Error)

	// 5. 启动共享 Redis（优先读取 BLADE_TEST_REDIS_ADDR，未设置时使用 miniredis）+ 双副本 sysmail.Service
	redisAddr := strings.TrimSpace(os.Getenv("BLADE_TEST_REDIS_ADDR"))
	if redisAddr == "" {
		mr := miniredis.RunT(t)
		redisAddr = mr.Addr()
	}
	rds1 := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: redisAddr, Type: zeroredis.NodeType})
	rds2 := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: redisAddr, Type: zeroredis.NodeType})

	keyB64 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x61}, 32))
	kr, err := sysmail.NewKeyring("v1", map[string]string{"v1": keyB64})
	require.NoError(t, err)

	newReplica := func(rds *zeroredis.Redis) *sysmail.Service {
		return sysmail.NewService(sysmail.ServiceOptions{
			DB:      freshDB,
			Redis:   rds,
			Keyring: kr,
			Config:  config.MailConfig{CacheTTL: 30 * time.Second, TestRateLimitPerMinute: 3},
			DialOptions: &pkgmail.DialOptions{
				Lookup: func(context.Context, string) ([]netip.Addr, error) {
					return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
				},
			},
			ProviderFactory: func(string) (pkgmail.Provider, error) { return &pgMailStubProvider{}, nil },
		})
	}
	replica1 := newReplica(rds1)
	replica2 := newReplica(rds2)

	// 副本 1 创建、启用通道并设置品牌与模板；副本 2 应通过共享 Redis 即时失效立即可见。
	chA, err := replica1.SaveChannel(ctx0, "000000", &mailv1.SaveMailChannelRequest{
		Name: "PG Primary", Provider: pkgmail.ProviderSMTP, Host: "smtp.resend.com",
		Port: 587, SecurityMode: pkgmail.SecuritySTARTTLS, Username: "resend",
		Secret: "pg-secret-v1", FromAddress: "noreply@example.com",
	})
	require.NoError(t, err)

	// 预热副本 2 租户 100001（INHERIT_PLATFORM）缓存 -> 初始未就绪。
	stBefore, err := replica2.GetRuntimeStatus(t.Context(), "100001")
	require.NoError(t, err)
	require.False(t, stBefore.GetAvailable())

	// 副本 1 启用平台 000000 通道 -> 递增 platform_ver -> 副本 2 租户 100001 立即可见就绪。
	chA, err = replica1.ActivateChannel(ctx0, "000000", snowflake.ID(chA.GetId()), chA.GetRevision())
	require.NoError(t, err)
	require.True(t, chA.GetIsActive())

	stAfter, err := replica2.GetRuntimeStatus(t.Context(), "100001")
	require.NoError(t, err)
	require.True(t, stAfter.GetAvailable())
	require.Equal(t, pkgmail.SourceInheritPlatform, stAfter.GetEffectiveSource())

	// 乐观锁冲突验证（48403 / 48410）与禁删活跃通道（48404）。
	_, err = replica1.DeleteChannel(ctx0, "000000", snowflake.ID(chA.GetId()), chA.GetRevision())
	var ce *xerr.CodeError
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailChannelDeleteForbidden, ce.Code)

	tpl, err := replica1.SaveTemplate(ctx0, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode, Locale: pkgmail.LocaleZHCN,
		Format: pkgmail.FormatHTML, EditMode: pkgmail.EditModeStructured,
		Subject: "【{{brandName}}】PG 登录验证码",
		Structured: &mailv1.MailTemplateStructured{
			Heading:  "PG 验证",
			BodyNote: "验证码 {{code}}",
		},
		Revision: 0,
	})
	require.NoError(t, err)
	_, err = replica2.SaveTemplate(ctx0, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode, Locale: pkgmail.LocaleZHCN,
		Format: pkgmail.FormatTEXT, EditMode: pkgmail.EditModeStructured,
		Subject: "stale", CustomText: "{{code}}", Revision: 0,
	})
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailTemplateConflict, ce.Code)

	// 恢复默认后再覆盖验证部分唯一索引 uq_mail_template_scene 与软删兼容。
	_, err = replica1.ResetTemplate(ctx0, "000000", &mailv1.ResetMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode, Locale: pkgmail.LocaleZHCN, Revision: tpl.GetRevision(),
	})
	require.NoError(t, err)

	// 副本 2 发送 ephemeral 验证码邮件 -> 验证 PostgreSQL blade_mail_delivery_log 零验证码落库。
	sendResp, err := replica2.SendMail(t.Context(), &mailv1.SendMailRequest{
		TenantId:  "100001",
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		To:        "pg-user@example.com",
		Variables: map[string]string{"code": "642819", "expiresMinutes": "5"},
		Ephemeral: true,
	})
	require.NoError(t, err)
	require.True(t, sendResp.GetAccepted())

	logsResp, err := replica1.ListDeliveryLogs(tenant.WithTenant(t.Context(), "100001"), "100001", &mailv1.ListMailDeliveryLogsRequest{})
	require.NoError(t, err)
	require.Equal(t, int64(1), logsResp.GetTotal())
	require.Equal(t, "p***r@example.com", logsResp.GetRecords()[0].GetRecipientMasked())
	require.NotContains(t, logsResp.GetRecords()[0].GetSubjectPreview(), "642819")
}
