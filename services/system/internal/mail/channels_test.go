package mail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

type mailTestEnv struct {
	db      *gorm.DB
	mr      *miniredis.Miniredis
	rds     *zeroredis.Redis
	keyring *Keyring
	svc     *Service
	now     time.Time
}

func publicStubLookup(_ context.Context, host string) ([]netip.Addr, error) {
	if addr, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{addr}, nil
	}
	if strings.EqualFold(host, "localhost") {
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
}

func newMailTestEnv(t *testing.T, opts ...func(*ServiceOptions)) *mailTestEnv {
	t.Helper()
	_ = snowflake.InitSnowflake(1)

	dsn := fmt.Sprintf("file:%s_%d?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"), time.Now().UnixNano())
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.AutoMigrate(AutoMigrateModels()...))

	mr := miniredis.RunT(t)
	rds, err := zeroredis.NewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	require.NoError(t, err)

	kr, err := NewKeyring("v1", map[string]string{
		"v1": testKeyBase64(0x7a),
	})
	require.NoError(t, err)

	env := &mailTestEnv{
		db:      db,
		mr:      mr,
		rds:     rds,
		keyring: kr,
		now:     time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC),
	}

	svcOpts := ServiceOptions{
		DB:      db,
		Redis:   rds,
		Keyring: kr,
		Config: config.MailConfig{
			CacheTTL:               30 * time.Second,
			TestRateLimitPerMinute: 3,
		},
		DialOptions: &pkgmail.DialOptions{
			Lookup: publicStubLookup,
		},
		Now: func() time.Time { return env.now },
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&svcOpts)
		}
	}
	env.svc = NewService(svcOpts)
	return env
}

func actorCtx(tenantID string, userID int64, account string) context.Context {
	ctx := tenant.WithTenant(context.Background(), tenantID)
	return jwt.WithClaims(ctx, &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   userID,
		DeptID:   100,
		Account:  account,
		UserName: account,
	})
}

func assertBizCode(t *testing.T, err error, want int) {
	t.Helper()
	require.Error(t, err)
	var ce *xerr.CodeError
	require.True(t, errors.As(err, &ce), "expected *xerr.CodeError, got %T (%v)", err, err)
	require.Equal(t, want, ce.Code, "unexpected biz code: got %d (%s), want %d", ce.Code, ce.Msg, want)
}

func TestChannels_CRUDCredentialEncryptionAndIsolation(t *testing.T) {
	env := newMailTestEnv(t)
	ctx := actorCtx("000000", 10, "admin")

	// 1. 新增缺少凭据或传入掩码占位符必须返回 48405。
	_, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "Primary SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "",
		FromAddress:  "noreply@example.com",
	})
	assertBizCode(t, err, xerr.MailCredentialRequired)

	_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "Primary SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       pkgmail.CredentialMaskPlaceholder,
		FromAddress:  "noreply@example.com",
	})
	assertBizCode(t, err, xerr.MailCredentialRequired)

	// 2. SSRF 内网/元数据主机与头部注入在保存前立即拦截。
	_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "SSRF Local",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "127.0.0.1",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "user",
		Secret:       "secret-1",
		FromAddress:  "noreply@example.com",
	})
	assertBizCode(t, err, xerr.MailSSRFBlocked)

	_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "SSRF Metadata",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "169.254.169.254",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "user",
		Secret:       "secret-1",
		FromAddress:  "noreply@example.com",
	})
	assertBizCode(t, err, xerr.MailSSRFBlocked)

	_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "Header Inject",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "secret-1",
		FromAddress:  "noreply@example.com",
		FromName:     "Blade\r\nBcc: evil@example.com",
	})
	assertBizCode(t, err, xerr.MailHeaderInjection)

	for _, badSecret := range []string{"secret\r\nX-Evil: 1", "secret\nline2", "secret\x00null"} {
		_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
			Name:         "Secret Control Char",
			Provider:     pkgmail.ProviderSMTP,
			Host:         "smtp.resend.com",
			Port:         587,
			SecurityMode: pkgmail.SecuritySTARTTLS,
			Username:     "resend",
			Secret:       badSecret,
			FromAddress:  "noreply@example.com",
		})
		assertBizCode(t, err, xerr.MailHeaderInjection)
		require.NotContains(t, err.Error(), badSecret)
	}

	// 3. 正常新增 SMTP 通道：仅返回脱敏状态，密文落盘且可解密还原。
	created, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "Primary Resend SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Preset:       "resend",
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_live_initial_secret_001",
		FromAddress:  "noreply@example.com",
		FromName:     "Blade System",
	})
	require.NoError(t, err)
	require.NotZero(t, created.GetId())
	require.True(t, created.GetCredentialConfigured())
	require.Equal(t, int64(1), created.GetCredentialVersion())
	require.Equal(t, int64(1), created.GetRevision())
	require.False(t, created.GetIsActive())

	// 序列化响应中严禁出现凭据明文。
	rawResp, err := json.Marshal(created)
	require.NoError(t, err)
	require.NotContains(t, string(rawResp), "re_live_initial_secret_001")

	// 同租户同名冲突 -> 48403。
	_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "Primary Resend SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_live_dup",
		FromAddress:  "noreply@example.com",
	})
	assertBizCode(t, err, xerr.MailChannelConflict)

	// 校验数据库密文版本 1 记录。
	var credV1 CredentialModel
	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).
		Where("channel_id = ? AND version = 1", snowflake.ID(created.GetId())).
		Take(&credV1).Error)
	require.NotContains(t, string(credV1.Ciphertext), "re_live_initial_secret_001")

	// 4. 编辑通道留空或传 "******" 必须完整保留既有凭据密文与版本不变。
	editedKeepEmpty, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Id:           created.GetId(),
		Name:         "Primary Resend SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Preset:       "resend",
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "",
		FromAddress:  "noreply@example.com",
		FromName:     "Blade Updated",
		Revision:     created.GetRevision(),
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), editedKeepEmpty.GetCredentialVersion())
	require.Equal(t, int64(2), editedKeepEmpty.GetRevision())

	editedKeepMask, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Id:           created.GetId(),
		Name:         "Primary Resend SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Preset:       "resend",
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       pkgmail.CredentialMaskPlaceholder,
		FromAddress:  "noreply@example.com",
		FromName:     "Blade Mask Kept",
		Revision:     editedKeepEmpty.GetRevision(),
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), editedKeepMask.GetCredentialVersion())
	require.Equal(t, int64(3), editedKeepMask.GetRevision())

	plainStillV1, err := env.svc.OpenCredential(ctx, "000000", snowflake.ID(created.GetId()), 1)
	require.NoError(t, err)
	require.Equal(t, "re_live_initial_secret_001", string(plainStillV1))
	pkgmail.ClearBytes(plainStillV1)

	// 5. 过期 revision 编辑返回 48403。
	_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Id:           created.GetId(),
		Name:         "Primary Resend SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		FromAddress:  "noreply@example.com",
		Revision:     1,
	})
	assertBizCode(t, err, xerr.MailChannelConflict)

	// 6. 编辑传入新凭据时递增 credential_version 并追加密文版本。
	editedRotate, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Id:           created.GetId(),
		Name:         "Primary Resend SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Preset:       "resend",
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_live_rotated_secret_002",
		FromAddress:  "noreply@example.com",
		Revision:     editedKeepMask.GetRevision(),
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), editedRotate.GetCredentialVersion())
	plainV2, err := env.svc.OpenCredential(ctx, "000000", snowflake.ID(created.GetId()), 2)
	require.NoError(t, err)
	require.Equal(t, "re_live_rotated_secret_002", string(plainV2))
	pkgmail.ClearBytes(plainV2)

	// 7. 切换驱动类型但未提供新凭据必须拒绝（48405）。
	_, err = env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Id:           created.GetId(),
		Name:         "Primary Resend SMTP",
		Provider:     pkgmail.ProviderResendAPI,
		Host:         pkgmail.DefaultResendOrigin,
		Port:         443,
		SecurityMode: pkgmail.SecurityHTTPS,
		FromAddress:  "noreply@example.com",
		Revision:     editedRotate.GetRevision(),
	})
	assertBizCode(t, err, xerr.MailCredentialRequired)

	// 8. 新增第二条 RESEND_API 通道并验证排他单活切换与禁删活跃通道。
	second, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:        "Backup Resend API",
		Provider:    pkgmail.ProviderResendAPI,
		Secret:      "re_api_key_backup_999",
		FromAddress: "noreply@example.com",
	})
	require.NoError(t, err)
	require.Equal(t, pkgmail.DefaultResendOrigin, second.GetHost())
	require.Equal(t, int32(443), second.GetPort())
	require.Equal(t, pkgmail.SecurityHTTPS, second.GetSecurityMode())

	actA, err := env.svc.ActivateChannel(ctx, "000000", snowflake.ID(created.GetId()), editedRotate.GetRevision())
	require.NoError(t, err)
	require.True(t, actA.GetIsActive())

	// 直接删除活跃通道必须被拒绝（48404）。
	_, err = env.svc.DeleteChannel(ctx, "000000", snowflake.ID(created.GetId()), actA.GetRevision())
	assertBizCode(t, err, xerr.MailChannelDeleteForbidden)

	// 启用通道 B 必须在同一事务内自动停用通道 A。
	actB, err := env.svc.ActivateChannel(ctx, "000000", snowflake.ID(second.GetId()), second.GetRevision())
	require.NoError(t, err)
	require.True(t, actB.GetIsActive())

	list, err := env.svc.ListChannels(ctx, "000000", "")
	require.NoError(t, err)
	require.Len(t, list, 2)
	require.Equal(t, second.GetId(), list[0].GetId())
	require.True(t, list[0].GetIsActive())
	require.Equal(t, created.GetId(), list[1].GetId())
	require.False(t, list[1].GetIsActive())

	// 9. 跨租户隔离：租户 100001 看不到且不能修改/启停/删除 000000 的通道。
	tenantCtx := actorCtx("100001", 20, "tenant-admin")
	tenantList, err := env.svc.ListChannels(tenantCtx, "100001", "")
	require.NoError(t, err)
	require.Empty(t, tenantList)

	_, err = env.svc.ActivateChannel(tenantCtx, "100001", snowflake.ID(created.GetId()), list[1].GetRevision())
	assertBizCode(t, err, xerr.MailChannelNotFound)

	_, err = env.svc.DeleteChannel(tenantCtx, "100001", snowflake.ID(created.GetId()), list[1].GetRevision())
	assertBizCode(t, err, xerr.MailChannelNotFound)

	// 10. 删除非活跃通道 A：逻辑删除通道并物理清空全部关联凭据记录。
	delResp, err := env.svc.DeleteChannel(ctx, "000000", snowflake.ID(created.GetId()), list[1].GetRevision())
	require.NoError(t, err)
	require.True(t, delResp.GetDeleted())

	var remainingCreds int64
	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).
		Model(&CredentialModel{}).
		Where("channel_id = ?", snowflake.ID(created.GetId())).
		Count(&remainingCreds).Error)
	require.Zero(t, remainingCreds)

	// 11. 停用通道 B 后可删除。
	deactB, err := env.svc.DeactivateChannel(ctx, "000000", snowflake.ID(second.GetId()), actB.GetRevision())
	require.NoError(t, err)
	require.False(t, deactB.GetIsActive())
	_, err = env.svc.DeleteChannel(ctx, "000000", snowflake.ID(second.GetId()), deactB.GetRevision())
	require.NoError(t, err)
}

func TestChannels_SaveWithoutKeyringReturns48406(t *testing.T) {
	env := newMailTestEnv(t, func(opts *ServiceOptions) {
		opts.Keyring = nil
	})
	ctx := actorCtx("000000", 1, "admin")
	_, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "No Keyring Channel",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_secret",
		FromAddress:  "noreply@example.com",
	})
	assertBizCode(t, err, xerr.MailKeyringUnavailable)
}
