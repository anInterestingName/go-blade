package promo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/promocode"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"gorm.io/gorm"
)

const (
	defaultPreviewUserRate     = 20
	defaultPreviewIPRate       = 40
	defaultPreviewWindow       = time.Minute
	defaultMaxInvalidStreak    = 5
	defaultInvalidCooldownTime = 5 * time.Minute
)

type cooldownEntry struct {
	failures      int
	windowExpires time.Time
	cooldownUntil time.Time
}

// PreviewGuard 对买家试算接口实施 user_id + client_ip 双维短周期限流（复用 pkg/ratelimit）及连续无效试错冷却。
type PreviewGuard struct {
	userLimiter      *ratelimit.Limiter
	ipLimiter        *ratelimit.Limiter
	maxInvalidStreak int
	failureWindow    time.Duration
	cooldownDuration time.Duration
	nowFn            func() time.Time

	mu       sync.Mutex
	failures map[string]cooldownEntry
}

// NewPreviewGuard 创建可配置的试算防枚举防护器；零值参数自动应用安全默认值。
func NewPreviewGuard(userRate, ipRate int, window time.Duration, maxInvalidStreak int, cooldown time.Duration) *PreviewGuard {
	if userRate <= 0 {
		userRate = defaultPreviewUserRate
	}
	if ipRate <= 0 {
		ipRate = defaultPreviewIPRate
	}
	if window <= 0 {
		window = defaultPreviewWindow
	}
	if maxInvalidStreak <= 0 {
		maxInvalidStreak = defaultMaxInvalidStreak
	}
	if cooldown <= 0 {
		cooldown = defaultInvalidCooldownTime
	}
	return &PreviewGuard{
		userLimiter:      ratelimit.NewLimiter(ratelimit.Config{Rate: userRate, Window: window, KeyPrefix: "blade:promo:preview:u:"}),
		ipLimiter:        ratelimit.NewLimiter(ratelimit.Config{Rate: ipRate, Window: window, KeyPrefix: "blade:promo:preview:ip:"}),
		maxInvalidStreak: maxInvalidStreak,
		failureWindow:    cooldown,
		cooldownDuration: cooldown,
		failures:         make(map[string]cooldownEntry),
	}
}

var defaultPreviewGuard = NewPreviewGuard(
	defaultPreviewUserRate,
	defaultPreviewIPRate,
	defaultPreviewWindow,
	defaultMaxInvalidStreak,
	defaultInvalidCooldownTime,
)

func (g *PreviewGuard) now() time.Time {
	if g != nil && g.nowFn != nil {
		return g.nowFn()
	}
	return time.Now()
}

func (g *PreviewGuard) check(ctx context.Context, tenantID string, userID int64, clientIP string) error {
	if g == nil {
		return nil
	}
	now := g.now()
	userKey := fmt.Sprintf("%s:%d", tenantID, userID)
	ipKey := ""
	if trimmedIP := strings.TrimSpace(clientIP); trimmedIP != "" {
		ipKey = fmt.Sprintf("%s:%s", tenantID, trimmedIP)
	}

	if g.inCooldown(userKey, now) || (ipKey != "" && g.inCooldown(ipKey, now)) {
		return domain.Fail(xerr.CommercePromoRateLimited)
	}

	allowed, err := g.userLimiter.Allow(ctx, userKey)
	if err != nil || !allowed {
		return domain.Fail(xerr.CommercePromoRateLimited)
	}
	if ipKey != "" {
		ipAllowed, ipErr := g.ipLimiter.Allow(ctx, ipKey)
		if ipErr != nil || !ipAllowed {
			return domain.Fail(xerr.CommercePromoRateLimited)
		}
	}
	return nil
}

func (g *PreviewGuard) recordInvalid(tenantID string, userID int64, clientIP string) {
	if g == nil {
		return
	}
	now := g.now()
	g.bumpFailure(fmt.Sprintf("%s:%d", tenantID, userID), now)
	if trimmedIP := strings.TrimSpace(clientIP); trimmedIP != "" {
		g.bumpFailure(fmt.Sprintf("%s:%s", tenantID, trimmedIP), now)
	}
}

func (g *PreviewGuard) clearUserFailures(tenantID string, userID int64) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.failures, fmt.Sprintf("%s:%d", tenantID, userID))
}

func (g *PreviewGuard) inCooldown(key string, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	entry, ok := g.failures[key]
	if !ok {
		return false
	}
	if !entry.cooldownUntil.IsZero() && now.Before(entry.cooldownUntil) {
		return true
	}
	if !entry.cooldownUntil.IsZero() && !now.Before(entry.cooldownUntil) {
		delete(g.failures, key)
	}
	return false
}

func (g *PreviewGuard) bumpFailure(key string, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failures == nil {
		g.failures = make(map[string]cooldownEntry)
	}
	entry := g.failures[key]
	if entry.windowExpires.IsZero() || !now.Before(entry.windowExpires) {
		entry = cooldownEntry{failures: 1, windowExpires: now.Add(g.failureWindow)}
	} else {
		entry.failures++
	}
	if entry.failures >= g.maxInvalidStreak {
		entry.cooldownUntil = now.Add(g.cooldownDuration)
	}
	g.failures[key] = entry
}

func (s Service) guard() *PreviewGuard {
	if s.PreviewGuard != nil {
		return s.PreviewGuard
	}
	return defaultPreviewGuard
}

// PreviewRechargePromo 为买家在收银台执行只读三步优惠试算（不加写锁、不消耗配额，并具备防枚举限流与连续试错冷却）。
func (s Service) PreviewRechargePromo(ctx context.Context, req *v1.PreviewRechargePromoRequest) (*v1.RechargePromoPreview, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, domain.Invalid()
	}

	// 1. 先执行 user_id + client_ip 频控与连续试错冷却，超限直接返回 48227，避免探测穿透数据库。
	guard := s.guard()
	if err := guard.check(ctx, session.Tenant, session.Actor.UserID, req.GetClientIp()); err != nil {
		return nil, err
	}

	// 2. 权威核对充值优惠码总开关（关闭返回 48222，故障 fail-closed 返回 48303）。
	if err := s.RequirePromoEnabled(ctx); err != nil {
		return nil, err
	}

	// 3. 解析并计算原价基础积分与自定义满额阶梯加赠（复用 configuration.CalculateCustomQuote）。
	pricingMode := req.GetPricingMode()
	var originalAmountFen, basePoints, tierBonusPoints int64
	switch pricingMode {
	case PricingScopePackage:
		if req.GetAmountFen() != "" {
			return nil, domain.Invalid()
		}
		pkgID, err := domain.ID(req.GetPackageId())
		if err != nil {
			return nil, err
		}
		var pkg struct {
			AmountFen int64
			Points    int64
			Status    int16
		}
		err = session.Live("recharge_package").
			Select("amount_fen, points, status").
			Where("id = ?", pkgID).
			Take(&pkg).Error
		if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && pkg.Status != 1) {
			return nil, domain.Fail(xerr.CommerceSaleChanged)
		}
		if err != nil {
			return nil, err
		}
		originalAmountFen = pkg.AmountFen
		basePoints = pkg.Points
		tierBonusPoints = 0
	case PricingScopeCustom:
		if req.GetPackageId() != "" {
			return nil, domain.Invalid()
		}
		amountFen, err := parsePositiveDecimal(req.GetAmountFen())
		if err != nil {
			return nil, err
		}
		cfgSvc := s.Config
		if cfgSvc.DB == nil {
			cfgSvc.DB = session.DB
		}
		if cfgSvc.Tenant == "" {
			cfgSvc.Tenant = session.Tenant
		}
		policy, err := cfgSvc.CustomPolicy(ctx, session)
		if err != nil {
			return nil, err
		}
		enabledPkgs, err := cfgSvc.EnabledPackages(ctx, session)
		if err != nil {
			return nil, err
		}
		quote, err := configuration.CalculateCustomQuote(amountFen, policy, enabledPkgs)
		if err != nil {
			return nil, err
		}
		originalAmountFen = amountFen
		basePoints = quote.BasePoints
		tierBonusPoints = quote.BonusPoints
	default:
		return nil, domain.Invalid()
	}

	// 可选辅助预判支付方式对应渠道（用于 allow_epay 检查）。
	channelName := ""
	if method := req.GetMethod(); method != "" {
		cfgSvc := s.Config
		if cfgSvc.DB == nil {
			cfgSvc.DB = session.DB
		}
		if cfgSvc.Tenant == "" {
			cfgSvc.Tenant = session.Tenant
		}
		ch, err := cfgSvc.BoundChannel(ctx, session, method)
		if err != nil {
			return nil, err
		}
		channelName = ch
	}

	// 4. 规范化优惠码并只读查询码、批次与活动；任何不存在或格式不符统一模糊返回 48223 并累计连续试错。
	normCode, err := promocode.Normalize(req.GetPromoCode())
	if err != nil {
		guard.recordInvalid(session.Tenant, session.Actor.UserID, req.GetClientIp())
		return nil, domain.Fail(xerr.CommercePromoInvalid)
	}
	var codeRow CodeRecord
	err = session.Live("promo_code").Where("normalized_code = ?", normCode).Take(&codeRow).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		guard.recordInvalid(session.Tenant, session.Actor.UserID, req.GetClientIp())
		return nil, domain.Fail(xerr.CommercePromoInvalid)
	}
	if err != nil {
		return nil, err
	}
	campaign, err := loadLiveCampaign(session, codeRow.CampaignID, false)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		guard.recordInvalid(session.Tenant, session.Actor.UserID, req.GetClientIp())
		return nil, domain.Fail(xerr.CommercePromoInvalid)
	}
	if err != nil {
		return nil, err
	}
	var batch BatchRecord
	err = session.Live("promo_batch").Where("id = ?", codeRow.BatchID).Take(&batch).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		guard.recordInvalid(session.Tenant, session.Actor.UserID, req.GetClientIp())
		return nil, domain.Fail(xerr.CommercePromoInvalid)
	}
	if err != nil {
		return nil, err
	}

	// 5. 只读统计当前买家在本活动/本码的占用次数及是否存在未支付活跃预占单。
	var userCampaignUsed int64
	if err := session.Table("promo_usage").
		Where("campaign_id = ? AND user_id = ? AND state IN ?", campaign.ID, session.Actor.UserID, []string{UsageReserved, UsageCommitted, UsageLateCommitted}).
		Count(&userCampaignUsed).Error; err != nil {
		return nil, err
	}
	var userCodeUsed int64
	if err := session.Table("promo_usage").
		Where("code_id = ? AND user_id = ? AND state IN ?", codeRow.ID, session.Actor.UserID, []string{UsageReserved, UsageCommitted, UsageLateCommitted}).
		Count(&userCodeUsed).Error; err != nil {
		return nil, err
	}
	var activeReserveCount int64
	if err := session.Table("promo_usage").
		Where("user_id = ? AND scene = ? AND state = ?", session.Actor.UserID, SceneRecharge, UsageReserved).
		Limit(1).
		Count(&activeReserveCount).Error; err != nil {
		return nil, err
	}

	// 6. 执行三步纯整数试算。
	res, err := EvaluatePricing(PricingInput{
		Campaign:             campaign,
		Code:                 codeRow,
		BatchState:           batch.BatchState,
		Now:                  s.now(),
		PricingMode:          pricingMode,
		Channel:              channelName,
		OriginalAmountFen:    originalAmountFen,
		BasePoints:           basePoints,
		TierBonusPoints:      tierBonusPoints,
		UserCampaignUsed:     userCampaignUsed,
		UserCodeUsed:         userCodeUsed,
		HasActiveReservation: activeReserveCount > 0,
	})
	if err != nil {
		var ce *xerr.CodeError
		if errors.As(err, &ce) && ce.Code == xerr.CommercePromoInvalid {
			guard.recordInvalid(session.Tenant, session.Actor.UserID, req.GetClientIp())
		}
		return nil, err
	}

	guard.clearUserFailures(session.Tenant, session.Actor.UserID)

	return &v1.RechargePromoPreview{
		DisplayCode:        codeRow.DisplayCode,
		CampaignName:       campaign.Name,
		BenefitType:        campaign.BenefitType,
		OriginalAmountFen:  decimal(res.OriginalAmountFen),
		DiscountAmountFen:  decimal(res.DiscountAmountFen),
		PayableAmountFen:   decimal(res.PayableAmountFen),
		MinPayableFen:      decimal(res.MinPayableFen),
		CappedByMinPayable: res.CappedByMinPayable,
		BasePoints:         decimal(res.BasePoints),
		TierBonusPoints:    decimal(res.TierBonusPoints),
		PromoBonusPoints:   decimal(res.PromoBonusPoints),
		FinalPoints:        decimal(res.FinalPoints),
		TierBonusStacked:   res.TierBonusStacked,
		AllowEpay:          campaign.AllowEpay,
	}, nil
}
