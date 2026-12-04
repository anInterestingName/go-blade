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
