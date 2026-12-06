package promo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestSanitizeCSVCell(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"普通活动名", "普通活动名"},
		{"VIP-2026", "VIP-2026"},
		{"=SUM(A1:A2)", "'=SUM(A1:A2)"},
		{"+1+1", "'+1+1"},
		{"-2+3", "'-2+3"},
		{"@cmd|' /C calc'!A0", "'@cmd|' /C calc'!A0"},
		{"  =HYPERLINK(\"http://evil\")", "'  =HYPERLINK(\"http://evil\")"},
		{"\t=1", "'\t=1"},
		{"\r+1", "'\r+1"},
		{"", ""},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, sanitizeCSVCell(tc.in), "input=%q", tc.in)
	}
}

func TestValidateCampaignInput(t *testing.T) {
	base := func() *v1.SavePromoCampaignRequest {
		return &v1.SavePromoCampaignRequest{
			Name:                "春季立减",
			BenefitType:         BenefitCashOff,
			ApplyPricingMode:    PricingScopeAll,
			DiscountFen:         "200",
			MinOrderAmountFen:   "1000",
			MinPayableFen:       "1",
			AllowStackTierBonus: true,
			AllowEpay:           true,
			TotalQuota:          100,
			PerUserLimit:        1,
			ValidFrom:           "2026-01-01T00:00:00Z",
			ValidTo:             "2026-12-31T23:59:59Z",
		}
	}

	_, err := validateCampaignInput(base())
	require.NoError(t, err)

	// 4 种合法玩法边界。
	disc := base()
	disc.BenefitType = BenefitCashDiscount
	disc.DiscountFen = "0"
	disc.DiscountBps = 8500
	disc.MaxDiscountFen = "3000"
	_, err = validateCampaignInput(disc)
	require.NoError(t, err)

	fixedPts := base()
	fixedPts.BenefitType = BenefitBonusPointsFixed
	fixedPts.DiscountFen = ""
	fixedPts.BonusPoints = "500"
	_, err = validateCampaignInput(fixedPts)
	require.NoError(t, err)

	pctPts := base()
	pctPts.BenefitType = BenefitBonusPointsPct
	pctPts.DiscountFen = ""
	pctPts.BonusBps = 2000
	pctPts.MaxBonusPoints = "5000"
	_, err = validateCampaignInput(pctPts)
	require.NoError(t, err)

	// 负向用例：min_payable_fen 越界、互斥参数污染、时间倒挂、负数配额。
	badPayableZero := base()
	badPayableZero.MinPayableFen = "0"
	require.Error(t, mustErr(validateCampaignInput(badPayableZero)))

	badPayableHigh := base()
	badPayableHigh.MinPayableFen = "100000001"
	require.Error(t, mustErr(validateCampaignInput(badPayableHigh)))

	badMix := base()
	badMix.BonusPoints = "100"
	require.Error(t, mustErr(validateCampaignInput(badMix)))

	badDiscountBps := disc
	badDiscountBps.DiscountBps = 10000
	require.Error(t, mustErr(validateCampaignInput(badDiscountBps)))

	badBonusBps := pctPts
	badBonusBps.BonusBps = 100001
	require.Error(t, mustErr(validateCampaignInput(badBonusBps)))

	badWindow := base()
	badWindow.ValidTo = badWindow.ValidFrom
	require.Error(t, mustErr(validateCampaignInput(badWindow)))

	badQuota := base()
	badQuota.TotalQuota = -1
	require.Error(t, mustErr(validateCampaignInput(badQuota)))
}

func TestAllowedCampaignTransition(t *testing.T) {
	require.True(t, allowedCampaignTransition(CampaignDraft, CampaignActive))
	require.True(t, allowedCampaignTransition(CampaignDraft, CampaignEnded))
	require.False(t, allowedCampaignTransition(CampaignDraft, CampaignPaused))

	require.True(t, allowedCampaignTransition(CampaignActive, CampaignPaused))
	require.True(t, allowedCampaignTransition(CampaignActive, CampaignEnded))
	require.False(t, allowedCampaignTransition(CampaignActive, CampaignActive))

	require.True(t, allowedCampaignTransition(CampaignPaused, CampaignActive))
	require.True(t, allowedCampaignTransition(CampaignPaused, CampaignEnded))

	require.False(t, allowedCampaignTransition(CampaignEnded, CampaignActive))
	require.False(t, allowedCampaignTransition(CampaignEnded, CampaignPaused))
	require.False(t, allowedCampaignTransition(CampaignEnded, CampaignEnded))
}

type stubSettingsClient struct {
	val  bool
	err  error
	mode settings.ReadMode
	def  settings.Definition
}

func (s *stubSettingsClient) GetBool(_ context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	s.def = def
	s.mode = mode
	if s.err != nil {
		return settings.BoolResult{}, s.err
	}
	return settings.BoolResult{Value: s.val, Version: 1}, nil
}

func TestPromoEnabledAuthoritativeFailClosed(t *testing.T) {
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 7, DeptID: 1})
	dummyDB := &gorm.DB{Config: &gorm.Config{}, Statement: &gorm.Statement{}}

	// 1. Settings 缺失 -> fail-closed SettingsUnavailable
	err := (Service{DB: dummyDB, Tenant: "shop"}).RequirePromoEnabled(ctx)
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.SettingsUnavailable, ce.Code)

	// 2. Settings 依赖异常 -> fail-closed SettingsUnavailable
	stub := &stubSettingsClient{err: errors.New("rpc timeout")}
	err = (Service{DB: dummyDB, Tenant: "shop", Settings: stub}).RequirePromoEnabled(ctx)
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.SettingsUnavailable, ce.Code)
	require.Equal(t, settings.ReadAuthoritative, stub.mode)
	require.Equal(t, v1.PromoRechargeEnabled.Key, stub.def.Key)

	// 3. 总开关关闭 -> CommercePromoUnavailable (48222)
	stub = &stubSettingsClient{val: false}
	err = (Service{DB: dummyDB, Tenant: "shop", Settings: stub}).RequirePromoEnabled(ctx)
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommercePromoUnavailable, ce.Code)

	// 4. 总开关开启 -> 放行
	stub = &stubSettingsClient{val: true}
	require.NoError(t, (Service{DB: dummyDB, Tenant: "shop", Settings: stub}).RequirePromoEnabled(ctx))
}

func TestListPromoCodesExcludesDeletedBatch(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	require.NoError(t, db.Table("blade_commerce_promo_campaign").AutoMigrate(&CampaignRecord{}))
	require.NoError(t, db.Table("blade_commerce_promo_batch").AutoMigrate(&BatchRecord{}))
	require.NoError(t, db.Table("blade_commerce_promo_code").AutoMigrate(&CodeRecord{}))

	now := time.Now().UTC().Truncate(time.Millisecond)
	campaignID := snowflake.ID(1001)
	activeBatchID := snowflake.ID(2001)
	deletedBatchID := snowflake.ID(2002)

	require.NoError(t, db.Table("blade_commerce_promo_campaign").Create(&CampaignRecord{
		ID: campaignID, Name: "活动", BenefitType: BenefitCashOff, ApplyPricingMode: PricingScopeAll,
		DiscountFen: 100, TotalQuota: 10, PerUserLimit: 1, ValidFrom: now.Add(-time.Hour), ValidTo: now.Add(time.Hour),
		CampaignState: CampaignActive, LockVersion: 1, TenantID: "shop", CreateUser: 7, CreateDept: 1,
		CreateTime: now, UpdateUser: 7, UpdateTime: now, Status: statusNormal, IsDeleted: 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_promo_batch").Create(&BatchRecord{
		ID: activeBatchID, CampaignID: campaignID, SourceName: "有效批次", CreateMode: CreateModeCustom,
		CodeCount: 1, RequestID: "req-active-batch", BatchState: StateActive, TenantID: "shop",
		CreateUser: 7, CreateDept: 1, CreateTime: now, UpdateUser: 7, UpdateTime: now, Status: statusNormal, IsDeleted: 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_promo_batch").Create(&BatchRecord{
		ID: deletedBatchID, CampaignID: campaignID, SourceName: "已删批次", CreateMode: CreateModeCustom,
		CodeCount: 1, RequestID: "req-deleted-batch", BatchState: StateActive, TenantID: "shop",
		CreateUser: 7, CreateDept: 1, CreateTime: now, UpdateUser: 7, UpdateTime: now, Status: statusNormal, IsDeleted: 1,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_promo_code").Create(&CodeRecord{
		ID: snowflake.ID(3001), CampaignID: campaignID, BatchID: activeBatchID, NormalizedCode: "ACTIVE1", DisplayCode: "ACTIVE1",
		MaxUses: 1, CodeState: StateActive, TenantID: "shop", CreateUser: 7, CreateDept: 1, CreateTime: now,
		UpdateUser: 7, UpdateTime: now, Status: statusNormal, IsDeleted: 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_promo_code").Create(&CodeRecord{
		ID: snowflake.ID(3002), CampaignID: campaignID, BatchID: deletedBatchID, NormalizedCode: "DELETED1", DisplayCode: "DELETED1",
		MaxUses: 1, CodeState: StateActive, TenantID: "shop", CreateUser: 7, CreateDept: 1, CreateTime: now,
		UpdateUser: 7, UpdateTime: now, Status: statusNormal, IsDeleted: 0,
	}).Error)

	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 7, DeptID: 1})
	svc := Service{DB: db, Tenant: "shop"}
	resp, err := svc.ListPromoCodes(ctx, &v1.ListPromoCodesRequest{
		CampaignId: campaignID.String(),
		Current:    1,
		Size:       20,
	})
	require.NoError(t, err)
	require.Equal(t, "1", resp.GetTotal())
	require.Len(t, resp.GetRecords(), 1)
	require.Equal(t, "ACTIVE1", resp.GetRecords()[0].GetDisplayCode())
}

func mustErr(_ validatedCampaignInput, err error) error { return err }
