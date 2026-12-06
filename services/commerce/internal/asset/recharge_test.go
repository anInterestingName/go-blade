package asset

import (
	"context"
	"testing"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestCreditDirectPay(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Discard})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))
	// 补齐 uq_c_asset_entry_payment_source 防重约束以便验证同来源防重保护。
	require.NoError(t, db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS uq_c_asset_entry_payment_source ON blade_commerce_asset_entry (tenant_id, source_type, source_id) WHERE source_type IN ('RECHARGE','DIRECT_PAY','REFUND_HOLD','REFUND_RELEASE')`).Error)

	now := domain.Now()
	accID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID:            accID,
		OwnerID:       701,
		OwnerDeptID:   10,
		AssetType:     model.AssetPoints,
		Available:     200,
		LockVersion:   1,
		StateRevision: 1,
		TenantID:      "shop",
		CreateUser:    701,
		CreateDept:    10,
		CreateTime:    now,
		UpdateUser:    701,
		UpdateTime:    now,
		Status:        model.AccountActive,
		IsDeleted:     0,
	}).Error)

	sysCtx := tenant.WithTenant(context.Background(), "shop")
	sysSession := &domain.Session{DB: db.WithContext(sysCtx), Tenant: "shop"}
	rechargeID := snowflake.NextID()

	// 1. 拒绝携带登录态调用系统入账入口。
	userCtx := jwt.WithClaims(sysCtx, &jwt.BladeClaims{TenantID: "shop", UserID: 701})
	_, _, err = CreditDirectPay(userCtx, sysSession, rechargeID, accID, 701, 500, "测试直付商品")
	require.Error(t, err)
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.RequestParamError, ce.Code)

	// 2. 正常写入 DIRECT_PAY +500，返回最新可用余额 700，原因包含商品名与收款单摘要。
	entry, account, err := CreditDirectPay(sysCtx, sysSession, rechargeID, accID, 701, 500, "VIP月卡直付")
	require.NoError(t, err)
	require.Equal(t, model.SourceDirectPay, entry.SourceType)
	require.Equal(t, rechargeID, entry.SourceID)
	require.Equal(t, int64(500), entry.Delta)
	require.Equal(t, int64(200), entry.BeforeValue)
	require.Equal(t, int64(700), entry.AfterValue)
	require.Contains(t, entry.Reason, "VIP月卡直付")
	require.Contains(t, entry.Reason, rechargeID.String())
	require.Equal(t, int64(700), account.Available)

	// 3. 同 rechargeID 重复写入受 uq_c_asset_entry_payment_source 保护拦截。
	_, _, err = CreditDirectPay(sysCtx, sysSession, rechargeID, accID, 701, 500, "VIP月卡直付")
	require.Error(t, err)
}
