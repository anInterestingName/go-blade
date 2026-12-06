//go:build integration

package promo

import (
	"bytes"
	"context"
	"encoding/csv"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/schema"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestPostgreSQLPromoAdminCRUDAndExport 验证活动规则 CRUD、乐观锁、状态流转、统一发码幂等、作废、安全 CSV 导出与使用记录查询。
func TestPostgreSQLPromoAdminCRUDAndExport(t *testing.T) {
	firstDB, secondDB := promoTestDB(t)
	switchClient := &stubSettingsClient{val: true}
	svc := Service{DB: firstDB, Tenant: "shop", Settings: switchClient}
	svc2 := Service{DB: secondDB, Tenant: "shop", Settings: switchClient}
	ctx := promoContext(t.Context(), "shop", 11)

	// 1. 权威总开关开启/关闭校验。
	require.NoError(t, svc.RequirePromoEnabled(ctx))
	switchClient.val = false
	require.Equal(t, xerr.CommercePromoUnavailable, promoErrCode(t, svc.RequirePromoEnabled(ctx)))
	switchClient.val = true

	// 2. 创建 4 种玩法活动并验证列表筛选、编辑乐观锁及并发冲突 48205。
	camp, err := svc.SavePromoCampaign(ctx, &v1.SavePromoCampaignRequest{
		Name:                "=SUM(1,2)双十一满减",
		BenefitType:         BenefitCashOff,
		ApplyPricingMode:    PricingScopeAll,
		DiscountFen:         "2000",
		MinOrderAmountFen:   "10000",
		MinPayableFen:       "1",
		AllowStackTierBonus: true,
		AllowEpay:           true,
		TotalQuota:          500,
		PerUserLimit:        1,
		ValidFrom:           "2026-01-01T00:00:00Z",
		ValidTo:             "2026-12-31T23:59:59Z",
	})
	require.NoError(t, err)
	require.Equal(t, CampaignDraft, camp.CampaignState)
	require.Equal(t, "1", camp.LockVersion)
	require.Equal(t, "1", camp.MinPayableFen)
	require.False(t, camp.HasCodes)

	// 并发乐观锁编辑：同版本仅允许 1 个成功，另一个返回 48205。
	type editRes struct {
		c   *v1.PromoCampaign
		err error
	}
	start := make(chan struct{})
	results := make(chan editRes, 2)
	for i, s := range []Service{svc, svc2} {
		go func() {
			<-start
			updated, e := s.SavePromoCampaign(ctx, &v1.SavePromoCampaignRequest{
				Id:                  camp.Id,
				Name:                "=SUM(1,2)双十一满减-" + strconv.Itoa(i),
				BenefitType:         BenefitCashOff,
				ApplyPricingMode:    PricingScopeAll,
				DiscountFen:         "2000",
				MinOrderAmountFen:   "10000",
				MinPayableFen:       "100",
				AllowStackTierBonus: true,
				AllowEpay:           true,
				TotalQuota:          500,
				PerUserLimit:        2,
				ValidFrom:           "2026-01-01T00:00:00Z",
				ValidTo:             "2026-12-31T23:59:59Z",
				LockVersion:         camp.LockVersion,
			})
			results <- editRes{updated, e}
		}()
	}
	close(start)
	var winners int
	for range 2 {
		r := <-results
		if r.err == nil {
			winners++
			camp = r.c
			require.Equal(t, "2", camp.LockVersion)
		} else {
			require.Equal(t, xerr.CommerceConflict, promoErrCode(t, r.err))
		}
	}
	require.Equal(t, 1, winners)

	// 状态机流转：DRAFT -> ACTIVE -> PAUSED -> ACTIVE，错误版本拒绝 48205。
	_, err = svc.SetPromoCampaignState(ctx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: CampaignActive, LockVersion: "1",
	})
	require.Equal(t, xerr.CommerceConflict, promoErrCode(t, err))

	camp, err = svc.SetPromoCampaignState(ctx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: CampaignActive, LockVersion: camp.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, CampaignActive, camp.CampaignState)

	camp, err = svc.SetPromoCampaignState(ctx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: CampaignPaused, LockVersion: camp.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, CampaignPaused, camp.CampaignState)

	camp, err = svc.SetPromoCampaignState(ctx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: CampaignActive, LockVersion: camp.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, CampaignActive, camp.CampaignState)

	// 3. 统一属性发码：CUSTOM 口令码 + 幂等重放 + 同键异参 48211 + 重复码 48204。
	customReq := &v1.CreatePromoCodesRequest{
		CampaignId: camp.Id,
		SourceName: "社群口令",
		CreateMode: CreateModeCustom,
		CustomCode: "vip-2026",
		MaxUses:    500,
		RequestId:  "promo_custom_req_0001",
	}
	customBatch, err := svc.CreatePromoCodes(ctx, customReq)
	require.NoError(t, err)
	require.Equal(t, int32(1), customBatch.CodeCount)
	require.Equal(t, int32(1), customBatch.ActiveCodeCount)

	// 同键同参重放返回同一批次摘要。
	replayed, err := svc2.CreatePromoCodes(ctx, customReq)
	require.NoError(t, err)
	require.Equal(t, customBatch.Id, replayed.Id)

	// 同键异参返回 48211。
	conflictReq := &v1.CreatePromoCodesRequest{
		CampaignId: camp.Id,
		SourceName: "篡改来源",
		CreateMode: CreateModeCustom,
		CustomCode: "vip-2026",
		MaxUses:    500,
		RequestId:  "promo_custom_req_0001",
	}
	_, err = svc.CreatePromoCodes(ctx, conflictReq)
	require.Equal(t, xerr.CommerceRequestConflict, promoErrCode(t, err))

	// 不同 request_id 指定同规范化码返回 48204。
	dupCodeReq := &v1.CreatePromoCodesRequest{
		CampaignId: camp.Id,
		SourceName: "重复口令",
		CreateMode: CreateModeCustom,
		CustomCode: "VIP2026",
		MaxUses:    100,
		RequestId:  "promo_custom_req_0002",
	}
	_, err = svc.CreatePromoCodes(ctx, dupCodeReq)
	require.Equal(t, xerr.CommerceCodeDuplicate, promoErrCode(t, err))

	// 已有码后禁止修改活动核心玩法类型。
	_, err = svc.SavePromoCampaign(ctx, &v1.SavePromoCampaignRequest{
		Id:                  camp.Id,
		Name:                camp.Name,
		BenefitType:         BenefitBonusPointsFixed,
		ApplyPricingMode:    PricingScopeAll,
		BonusPoints:         "100",
		MinPayableFen:       "100",
		AllowStackTierBonus: true,
		AllowEpay:           true,
		TotalQuota:          500,
		PerUserLimit:        2,
		ValidFrom:           camp.ValidFrom,
		ValidTo:             camp.ValidTo,
		LockVersion:         camp.LockVersion,
	})
	require.Equal(t, xerr.RequestParamError, promoErrCode(t, err))

	// 4. 批量生成 100 个唯一码（覆盖 per_user_limit=0 与单码提前截止）并验证并发幂等 + 导出 CSV 公式注入防护。
	zeroLimit := int32(0)
	genReq := &v1.CreatePromoCodesRequest{
		CampaignId:   camp.Id,
		SourceName:   "私发补偿批",
		CreateMode:   CreateModeGenerated,
		CodePrefix:   "COMP-",
		CodeCount:    100,
		MaxUses:      1,
		PerUserLimit: &zeroLimit,
		ExpiresAt:    "2026-06-30T12:00:00Z",
		RequestId:    "promo_gen_batch_0001",
	}
	var wg sync.WaitGroup
	genIDs := make(chan string, 2)
	for _, s := range []Service{svc, svc2} {
		wg.Add(1)
		go func(service Service) {
			defer wg.Done()
			b, e := service.CreatePromoCodes(ctx, genReq)
			require.NoError(t, e)
			genIDs <- b.Id
		}(s)
	}
	wg.Wait()
	close(genIDs)
	id1, id2 := <-genIDs, <-genIDs
	require.Equal(t, id1, id2)

	// 查询码明细，确认有效截止取更早的 2026-06-30 且 per_user_limit 覆盖为 0。
	codeList, err := svc.ListPromoCodes(ctx, &v1.ListPromoCodesRequest{
		CampaignId: camp.Id,
		BatchId:    id1,
		Current:    1,
		Size:       10,
	})
	require.NoError(t, err)
	require.Equal(t, "100", codeList.Total)
	require.Len(t, codeList.Records, 10)
	require.NotNil(t, codeList.Records[0].PerUserLimit)
	require.Equal(t, int32(0), codeList.Records[0].GetPerUserLimit())
	require.Equal(t, int32(0), codeList.Records[0].EffectivePerUserLimit)
	require.Equal(t, "2026-06-30T12:00:00Z", codeList.Records[0].EffectiveExpiresAt)

	// 导出 CSV：校验 UTF-8 BOM、7 列头及活动名 "=SUM(1,2)..." 已前置单引号转义。
	exported, err := svc.ExportPromoBatchCodes(ctx, &v1.ExportPromoBatchCodesRequest{BatchId: id1})
	require.NoError(t, err)
	require.Equal(t, "text/csv; charset=utf-8", exported.ContentType)
	require.True(t, bytes.HasPrefix(exported.Content, []byte{0xEF, 0xBB, 0xBF}))
	rows, err := csv.NewReader(bytes.NewReader(exported.Content[3:])).ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 101)
	require.Equal(t, []string{"display_code", "campaign_name", "max_uses", "used_count", "reserved_count", "code_state", "effective_expires_at"}, rows[0])
	require.Equal(t, "'"+camp.Name, rows[1][1])
	require.Equal(t, "2026-06-30T12:00:00Z", rows[1][6])

	// 5. 单码作废与整批作废。
	singleRevoked, err := svc.RevokePromoCode(ctx, &v1.RevokePromoCodeRequest{CodeId: codeList.Records[0].Id})
	require.NoError(t, err)
	require.Equal(t, StateRevoked, singleRevoked.CodeState)

	batchRevoked, err := svc.RevokePromoBatch(ctx, &v1.RevokePromoBatchRequest{BatchId: id1})
	require.NoError(t, err)
	require.Equal(t, StateRevoked, batchRevoked.Batch.BatchState)
	require.Equal(t, int32(99), batchRevoked.RevokedCodes)
	require.Equal(t, int32(0), batchRevoked.Batch.ActiveCodeCount)
	require.Equal(t, int32(100), batchRevoked.Batch.RevokedCodeCount)

	// 6. 写入使用记录（含 LATE_COMMITTED），验证分页与筛选查询，及降低 total_quota 下界校验。
	customCodes, err := svc.ListPromoCodes(ctx, &v1.ListPromoCodesRequest{CampaignId: camp.Id, BatchId: customBatch.Id, Keyword: "vip-2026"})
	require.NoError(t, err)
	require.Len(t, customCodes.Records, 1)
	vipCodeID := customCodes.Records[0].Id

	require.NoError(t, firstDB.Exec(`UPDATE blade_commerce_promo_campaign SET reserved_count = 2, used_count = 3 WHERE id = ? AND tenant_id = 'shop'`, camp.Id).Error)
	_, err = svc.SavePromoCampaign(ctx, &v1.SavePromoCampaignRequest{
		Id:                  camp.Id,
		Name:                camp.Name,
		BenefitType:         BenefitCashOff,
		ApplyPricingMode:    PricingScopeAll,
		DiscountFen:         "2000",
		MinOrderAmountFen:   "10000",
		MinPayableFen:       "100",
		AllowStackTierBonus: true,
		AllowEpay:           true,
		TotalQuota:          4, // < reserved(2) + used(3) = 5 -> 拒绝
		PerUserLimit:        2,
		ValidFrom:           camp.ValidFrom,
		ValidTo:             camp.ValidTo,
		LockVersion:         camp.LockVersion,
	})
	require.Equal(t, xerr.RequestParamError, promoErrCode(t, err))

	require.NoError(t, firstDB.Exec(`INSERT INTO blade_commerce_promo_usage
		(id,scene,campaign_id,batch_id,code_id,user_id,biz_ref_type,biz_ref_id,state,original_amount_fen,discount_amount_fen,payable_amount_fen,promo_bonus_points,benefit_snapshot_json,release_reason,reserved_at,committed_at,released_at,tenant_id,create_time,update_time)
		VALUES
		(9001,'RECHARGE',?,?,?,2001,'RECHARGE_ORDER',8001,'COMMITTED',10000,2000,8000,0,'{"benefit_type":"CASH_OFF"}','',LOCALTIMESTAMP,LOCALTIMESTAMP,NULL,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP),
		(9002,'RECHARGE',?,?,?,2002,'RECHARGE_ORDER',8002,'LATE_COMMITTED',10000,2000,8000,0,'{"benefit_type":"CASH_OFF"}','EPAY_TIMEOUT',LOCALTIMESTAMP,LOCALTIMESTAMP,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`,
		camp.Id, customBatch.Id, vipCodeID, camp.Id, customBatch.Id, vipCodeID).Error)

	usages, err := svc.ListPromoUsages(ctx, &v1.ListPromoUsagesRequest{
		CampaignId: camp.Id,
		State:      UsageLateCommitted,
		UserId:     "2002",
	})
	require.NoError(t, err)
	require.Equal(t, "1", usages.Total)
	require.Len(t, usages.Records, 1)
	require.Equal(t, "VIP-2026", usages.Records[0].DisplayCode)
	require.Equal(t, "8002", usages.Records[0].BizRefId)
	require.Equal(t, "EPAY_TIMEOUT", usages.Records[0].ReleaseReason)

	// 7. 结束活动后不可重新激活也不可编辑。
	camp, err = svc.SetPromoCampaignState(ctx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: CampaignEnded, LockVersion: camp.LockVersion,
	})
	require.NoError(t, err)
	require.Equal(t, CampaignEnded, camp.CampaignState)
	_, err = svc.SetPromoCampaignState(ctx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: CampaignActive, LockVersion: camp.LockVersion,
	})
	require.Equal(t, xerr.RequestParamError, promoErrCode(t, err))

	// 8. 活动列表查询与跨租户隔离。
	list, err := svc.ListPromoCampaigns(ctx, &v1.ListPromoCampaignsRequest{Keyword: "双十一", CampaignState: CampaignEnded, BenefitType: BenefitCashOff})
	require.NoError(t, err)
	require.Equal(t, "1", list.Total)
	require.True(t, list.Records[0].HasCodes)

	otherCtx := promoContext(t.Context(), "other", 12)
	_, err = svc.GetPromoCampaign(otherCtx, &v1.IDRequest{Id: camp.Id})
	require.Equal(t, xerr.Unauthorized, promoErrCode(t, err))
}

// TestPostgreSQLPromoPreviewAndRateLimit 验证 PACKAGE/CUSTOM 三步试算、阶梯加赠叠加、易支付限制、活跃预占 48226 与连错冷却 48227。
func TestPostgreSQLPromoPreviewAndRateLimit(t *testing.T) {
	db, _ := promoTestDB(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	switchClient := &stubSettingsClient{val: true}
	cfgSvc := configuration.Service{DB: db, Tenant: "shop", Supports: channel.Supports}
	guard := NewPreviewGuard(20, 40, time.Minute, 2, 5*time.Minute)
	guard.nowFn = func() time.Time { return now }
	svc := Service{
		DB:           db,
		Tenant:       "shop",
		Settings:     switchClient,
		Config:       cfgSvc,
		PreviewGuard: guard,
		Now:          func() time.Time { return now },
	}
	adminCtx := promoContext(t.Context(), "shop", 11)
	buyerCtx := promoContext(t.Context(), "shop", 201)

	// 准备充值档位（10元=1000分->1000积分；50元=5000分->5500积分即10%满额阶梯加赠）、自定义策略及易支付绑定。
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_recharge_package
		(id,name,amount_fen,points,sort,revision,tenant_id,create_time,update_time,status,is_deleted)
		VALUES
		(601,'10元体验档',1000,1000,1,1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0),
		(602,'50元热销档',5000,5500,2,1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0),
		(603,'1元超小档',100,100,3,1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0)`).Error)
	_, err := cfgSvc.SaveCustomRechargePolicy(adminCtx, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "100", MaxAmountFen: "500000",
		IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"5000"}, Revision: "0",
	})
	require.NoError(t, err)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_payment_merchant
		(id,channel,merchant_ref,app_ref,gateway_url,name,revision,tenant_id,create_time,update_time,status,is_deleted)
		VALUES
		(701,'EPAY','epay-1','','https://epay.example.test','易支付商户',1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0),
		(703,'EPAY_V2','epay-v2-1','','https://epayv2.example.test','易支付V2商户',1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0)`).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_payment_binding
		(id,method,merchant_id,channel,sort,revision,tenant_id,create_time,update_time,status,is_deleted)
		VALUES
		(702,'ALIPAY',701,'EPAY',1,1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0),
		(704,'WECHAT',703,'EPAY_V2',2,1,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP,1,0)`).Error)

	// 创建活动 1：满 0 减 1000 分，最低实付 100 分，允许阶梯加赠，禁止易支付。
	camp, err := svc.SavePromoCampaign(adminCtx, &v1.SavePromoCampaignRequest{
		Name:                "十元立减券",
		BenefitType:         BenefitCashOff,
		ApplyPricingMode:    PricingScopeAll,
		DiscountFen:         "1000",
		MinOrderAmountFen:   "0",
		MinPayableFen:       "100",
		AllowStackTierBonus: true,
		AllowEpay:           false,
		TotalQuota:          10,
		PerUserLimit:        1,
		ValidFrom:           "2026-01-01T00:00:00Z",
		ValidTo:             "2026-12-31T23:59:59Z",
	})
	require.NoError(t, err)
	camp, err = svc.SetPromoCampaignState(adminCtx, &v1.SetPromoCampaignStateRequest{
		Id: camp.Id, TargetState: CampaignActive, LockVersion: camp.LockVersion,
	})
	require.NoError(t, err)
	batch, err := svc.CreatePromoCodes(adminCtx, &v1.CreatePromoCodesRequest{
		CampaignId: camp.Id, SourceName: "试算口令", CreateMode: CreateModeCustom,
		CustomCode: "SAVE-10", MaxUses: 10, RequestId: "preview_batch_req_0001",
	})
	require.NoError(t, err)

	// 1. PACKAGE 1000 分档位：自动托底实付 100 分、实减 900 分、capped_by_min_payable=true、忽略大小写与横杠。
	preview, err := svc.PreviewRechargePromo(buyerCtx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopePackage, PackageId: "601", PromoCode: " save10 ", ClientIp: "198.51.100.10",
	})
	require.NoError(t, err)
	require.Equal(t, "SAVE-10", preview.DisplayCode)
	require.Equal(t, "1000", preview.OriginalAmountFen)
	require.Equal(t, "900", preview.DiscountAmountFen)
	require.Equal(t, "100", preview.PayableAmountFen)
	require.True(t, preview.CappedByMinPayable)
	require.Equal(t, "1000", preview.FinalPoints)
	require.False(t, preview.AllowEpay)

	// 2. PACKAGE 100 分档位：原价 <= min_payable_fen 触发零优惠防呆 48224。
	_, err = svc.PreviewRechargePromo(buyerCtx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopePackage, PackageId: "603", PromoCode: "SAVE-10", ClientIp: "198.51.100.10",
	})
	require.Equal(t, xerr.CommercePromoIneligible, promoErrCode(t, err))

	// 3. CUSTOM 5000 分：复用 CalculateCustomQuote 命中 50 元档 10% 阶梯加赠（5000 基础 + 500 阶梯）自然叠加立减 1000 -> 实付 4000 分、总积分 5500。
	customPreview, err := svc.PreviewRechargePromo(buyerCtx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopeCustom, AmountFen: "5000", PromoCode: "SAVE-10", ClientIp: "198.51.100.10",
	})
	require.NoError(t, err)
	require.Equal(t, "4000", customPreview.PayableAmountFen)
	require.Equal(t, "1000", customPreview.DiscountAmountFen)
	require.Equal(t, "5000", customPreview.BasePoints)
	require.Equal(t, "500", customPreview.TierBonusPoints)
	require.Equal(t, "5500", customPreview.FinalPoints)
	require.True(t, customPreview.TierBonusStacked)

	// 4. allow_epay=false 且 method=ALIPAY（绑定 EPAY）或 WECHAT（绑定 EPAY_V2）-> 均预判拦截 48224。
	_, err = svc.PreviewRechargePromo(buyerCtx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopeCustom, AmountFen: "5000", PromoCode: "SAVE-10", Method: channel.Alipay, ClientIp: "198.51.100.10",
	})
	require.Equal(t, xerr.CommercePromoIneligible, promoErrCode(t, err))
	_, err = svc.PreviewRechargePromo(buyerCtx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopeCustom, AmountFen: "5000", PromoCode: "SAVE-10", Method: channel.WeChat, ClientIp: "198.51.100.10",
	})
	require.Equal(t, xerr.CommercePromoIneligible, promoErrCode(t, err))

	// 5. 总开关关闭 -> 48222。
	switchClient.val = false
	_, err = svc.PreviewRechargePromo(buyerCtx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopePackage, PackageId: "601", PromoCode: "SAVE-10", ClientIp: "198.51.100.10",
	})
	require.Equal(t, xerr.CommercePromoUnavailable, promoErrCode(t, err))
	switchClient.val = true

	// 6. 活跃 RESERVED 预占冲突 -> 48226。
	codes, err := svc.ListPromoCodes(adminCtx, &v1.ListPromoCodesRequest{CampaignId: camp.Id, BatchId: batch.Id})
	require.NoError(t, err)
	require.NoError(t, db.Exec(`INSERT INTO blade_commerce_promo_usage
		(id,scene,campaign_id,batch_id,code_id,user_id,biz_ref_type,biz_ref_id,state,original_amount_fen,discount_amount_fen,payable_amount_fen,promo_bonus_points,reserved_at,tenant_id,create_time,update_time)
		VALUES (9101,'RECHARGE',?,?,?,201,'RECHARGE_ORDER',9201,'RESERVED',1000,900,100,0,LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`,
		camp.Id, batch.Id, codes.Records[0].Id).Error)
	_, err = svc.PreviewRechargePromo(buyerCtx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopePackage, PackageId: "601", PromoCode: "SAVE-10", ClientIp: "198.51.100.10",
	})
	require.Equal(t, xerr.CommercePromoReserveLimit, promoErrCode(t, err))

	// 7. 连续无效试错触发防枚举冷却 -> 前两次 48223，第三次 48227。
	buyer2Ctx := promoContext(t.Context(), "shop", 202)
	_, err = svc.PreviewRechargePromo(buyer2Ctx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopePackage, PackageId: "601", PromoCode: "NO-SUCH-CODE", ClientIp: "198.51.100.22",
	})
	require.Equal(t, xerr.CommercePromoInvalid, promoErrCode(t, err))
	_, err = svc.PreviewRechargePromo(buyer2Ctx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopePackage, PackageId: "601", PromoCode: "BAD!", ClientIp: "198.51.100.22",
	})
	require.Equal(t, xerr.CommercePromoInvalid, promoErrCode(t, err))
	_, err = svc.PreviewRechargePromo(buyer2Ctx, &v1.PreviewRechargePromoRequest{
		PricingMode: PricingScopePackage, PackageId: "601", PromoCode: "SAVE-10", ClientIp: "198.51.100.22",
	})
	require.Equal(t, xerr.CommercePromoRateLimited, promoErrCode(t, err))
}

func promoTestDB(t *testing.T) (*gorm.DB, *gorm.DB) {
	t.Helper()
	raw := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if raw == "" {
		t.Skip("需要可创建隔离数据库的 BLADE_TEST_POSTGRES_DSN")
	}
	dsn, err := url.Parse(raw)
	require.NoError(t, err)
	dbName := "blade_promo_test_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	root := openPromoDB(t, dsn.String())
	require.NoError(t, root.Exec("CREATE DATABASE "+dbName+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() { require.NoError(t, root.Exec("DROP DATABASE "+dbName).Error) })
	dsn.Path, dsn.RawPath = "/"+dbName, ""
	first := openPromoDB(t, dsn.String())
	require.NoError(t, schema.ApplyPostgreSQL(t.Context(), first, filepath.Join("..", "..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")))
	return first, openPromoDB(t, dsn.String())
}

func openPromoDB(t *testing.T, dsn string) *gorm.DB {
	t.Helper()
	db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn, LogLevel: "silent"})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	return db
}

func promoContext(ctx context.Context, tid string, user int64) context.Context {
	return jwt.WithClaims(tenant.WithTenant(ctx, tid), &jwt.BladeClaims{TenantID: tid, UserID: user, DeptID: 8})
}

func promoErrCode(t *testing.T, err error) int {
	t.Helper()
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	return ce.Code
}

var _ settings.ReadMode = settings.ReadAuthoritative
