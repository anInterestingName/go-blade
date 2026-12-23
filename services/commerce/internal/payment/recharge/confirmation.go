// Package recharge 持久化经渠道核验的收款事实。
package recharge

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-blade/api/events"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/promo"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"
)

const (
	notificationBodyLimit = 1 << 20
	// maxNotifyCredentialVersions 限制单次回调验签最多扫描的凭据版本窗口（最新版本 + 最近 2 个历史版本），
	// 防止伪造回调触发全量历史凭据解密与 RSA 验签 DoS。
	maxNotifyCredentialVersions = 3
)

func (s Service) systemSession(ctx context.Context) (context.Context, *domain.Session) {
	ctx = tenant.WithTenant(ctx, s.Configuration.Tenant)
	db := s.Configuration.DB.WithContext(database.WithSensitiveSQL(ctx))
	return ctx, &domain.Session{DB: db, Tenant: s.Configuration.Tenant}
}

// pollSession 构造仅用于后台高频待办探测的只读会话：
// 跳过 OpenTelemetry Tracing Span，且仅在原 GormLogger 级别高于 Warn（如 Info）时降级至 Warn，避免误抬高 Error 级配置。
func (s Service) pollSession(ctx context.Context, session *domain.Session) *domain.Session {
	base := session
	if base == nil {
		_, base = s.systemSession(ctx)
	}
	pollCtx := database.WithSkipTracing(database.WithSensitiveSQL(tenant.WithTenant(ctx, base.Tenant)))
	sessCfg := &gorm.Session{Context: pollCtx}
	if gl, ok := base.DB.Logger.(*database.GormLogger); ok && gl.LogLevel > gormlogger.Warn {
		sessCfg.Logger = gl.LogMode(gormlogger.Warn)
	}
	return &domain.Session{
		DB:     base.DB.Session(sessCfg),
		Actor:  base.Actor,
		Tenant: base.Tenant,
	}
}

func (s Service) adapter(route configuration.Route) (channel.Adapter, error) {
	factory := s.NewAdapter
	if factory == nil {
		factory = channel.New
	}
	defer clear(route.Fields)
	return factory(channel.Merchant{Provider: route.Channel, MerchantRef: route.MerchantRef, AppRef: route.AppRef, Fields: route.Fields, GatewayURL: route.GatewayURL})
}

// Notify 核验原始通知，并在提交收款事实后生成对应渠道的成功应答。
// RPC 层在调用前校验已授权的 Gateway 机器身份和经营租户。
func (s Service) Notify(ctx context.Context, req *v1.PaymentNotificationRequest) (*v1.PaymentNotificationReply, error) {
	merchantID, err := domain.ID(req.GetMerchantId())
	if err != nil || !slices.Contains([]string{channel.Alipay, channel.WeChat, channel.Allinpay, channel.Epay, channel.EpayV2}, req.GetChannel()) {
		return nil, domain.Invalid()
	}
	ctx, session := s.systemSession(ctx)
	// 缺省失败应答仍符合各渠道协议。错误详情及签名材料不返回。
	ack := channel.PaymentAcknowledgement(req.Channel, false)
	notice, ok := notification(req)
	if !ok {
		return notificationReply(ack), nil
	}
	var versions []int64
	if err := session.Table("payment_credential").Where("merchant_id = ? AND channel = ?", merchantID, req.Channel).
		Order("version DESC").Limit(maxNotifyCredentialVersions).Pluck("version", &versions).Error; err != nil {
		return notificationReply(ack), nil
	}
	if len(versions) == 0 {
		return notificationReply(ack), nil
	}
	latest := versions[0]
	for _, version := range versions {
		if ctx.Err() != nil {
			break
		}
		route, err := s.Configuration.ReadMerchantCredential(ctx, session, merchantID, version)
		if err != nil {
			continue
		}
		if route.Channel != req.Channel {
			clear(route.Fields)
			break
		}
		adapter, err := s.adapter(route)
		if err != nil {
			continue
		}
		fact, err := adapter.VerifyPaymentNotice(ctx, notice)
		if err != nil {
			continue
		}
		row, err := paymentByNumber(session, merchantID, fact.OrderNo)
		if err != nil || (version != latest && version != row.CredentialVersion) {
			continue
		}
		// 已验签且商户归属匹配的非实收状态通知（如等待支付或无支付时间的关闭通知）不写入 PAID，直接返回成功 ACK 避免渠道重试风暴。
		if fact.State == channel.PaymentPending || fact.State == channel.PaymentClosed {
			if matchesMerchantIdentity(row, route, fact) {
				ack = adapter.AcknowledgePayment(true)
			}
			break
		}
		if err = s.confirmPaidAndTrigger(ctx, session, row, route, fact); err == nil {
			ack = adapter.AcknowledgePayment(true)
		}
		break
	}
	return notificationReply(ack), nil
}

func notification(req *v1.PaymentNotificationRequest) (channel.Notice, bool) {
	if len(req.Body) == 0 || len(req.Body) > notificationBodyLimit || len(req.ContentType) > 256 || len(req.Headers) > 4 {
		return channel.Notice{}, false
	}
	headers := http.Header{"Content-Type": {req.ContentType}}
	allowed := channel.NotificationHeaders(req.Channel)
	for _, field := range req.Headers {
		name := http.CanonicalHeaderKey(field.GetName())
		if !slices.Contains(allowed, name) || len(headers[name]) != 0 || len(field.GetValues()) != 1 || len(field.Values[0]) > 2048 {
			return channel.Notice{}, false
		}
		headers[name] = field.Values
	}
	return channel.Notice{Header: headers, Body: req.Body}, true
}

func notificationReply(ack channel.Acknowledgement) *v1.PaymentNotificationReply {
	return &v1.PaymentNotificationReply{Status: int32(ack.Status), ContentType: ack.ContentType, Body: ack.Body}
}

func paymentByNumber(session *domain.Session, id snowflake.ID, number string) (orderRow, error) {
	var row orderRow
	if !merchantOrderPattern.MatchString(number) {
		return row, channel.ErrMismatch
	}
	err := orderQuery(session).Where("p.merchant_id = ? AND p.merchant_order_no = ?", id, number).Take(&row).Error
	return row, err
}

func matchesMerchantIdentity(row orderRow, route configuration.Route, fact channel.Payment) bool {
	return fact.OrderNo == row.MerchantOrderNo &&
		route.MerchantID == row.MerchantID &&
		route.Channel == row.Channel &&
		fact.MerchantRef == route.MerchantRef &&
		fact.AppRef == route.AppRef &&
		(fact.Method == "" || fact.Method == row.Method)
}

func (s Service) confirmPaidAndTrigger(ctx context.Context, session *domain.Session, row orderRow, route configuration.Route, fact channel.Payment) error {
	isDirect, err := confirmPaidInternalWithPub(ctx, session, row, route, fact, s.EventPublisher)
	if err != nil {
		return err
	}
	if isDirect && !fact.HasRefund {
		s.triggerDirectPurchaseAsync(ctx, row.ID)
	}
	return nil
}

func confirmPaid(ctx context.Context, session *domain.Session, row orderRow, route configuration.Route, fact channel.Payment) error {
	_, err := confirmPaidInternalWithPub(ctx, session, row, route, fact, nil)
	return err
}

func confirmPaidInternal(ctx context.Context, session *domain.Session, row orderRow, route configuration.Route, fact channel.Payment) (bool, error) {
	return confirmPaidInternalWithPub(ctx, session, row, route, fact, nil)
}

func confirmPaidInternalWithPub(ctx context.Context, session *domain.Session, row orderRow, route configuration.Route, fact channel.Payment, pub *PaymentEventPublisher) (bool, error) {
	if fact.State != channel.PaymentPaid || !matchesMerchantIdentity(row, route, fact) ||
		fact.AmountFen != row.AmountFen || fact.Currency != row.Currency || fact.PaidAt.IsZero() ||
		fact.TradeNo == "" || len(fact.TradeNo) > 128 || !utf8.ValidString(fact.TradeNo) ||
		strings.TrimSpace(fact.TradeNo) != fact.TradeNo || strings.ContainsRune(fact.TradeNo, 0) {
		return false, channel.ErrMismatch
	}
	var (
		isDirect bool
		pending  []paymentUpdatedDispatch
	)
	err := session.Transaction(ctx, func(tx *domain.Session) error {
		pending = nil
		// 严格遵循全局锁序：recharge_order -> direct_purchase -> payment_order -> promo_*。
		var credit orderRow
		if err := domain.Lock(tx.Live("recharge_order").Where("id = ?", row.ID)).Select("id", "buyer_id", "credit_state", "promo_usage_id").Take(&credit).Error; err != nil {
			return err
		}
		var dp struct {
			ID          snowflake.ID `gorm:"column:id"`
			IntentState string       `gorm:"column:intent_state"`
		}
		hasDirect := false
		if isPostgresSession(tx) || tx.DB.Migrator().HasTable(&model.DirectPurchase{}) {
			dpErr := domain.Lock(tx.Live("direct_purchase").Where("recharge_id = ?", row.ID)).
				Select("id, intent_state").Take(&dp).Error
			if dpErr == nil {
				hasDirect = true
				isDirect = true
			} else if !errors.Is(dpErr, gorm.ErrRecordNotFound) {
				return dpErr
			}
		}
		var existing orderRow
		q := tx.Table("payment_order").Where("id = ? AND recharge_id = ? AND merchant_id = ?", row.PaymentID, row.ID, route.MerchantID).
			Select("state AS payment_state, channel_trade_no")
		if err := domain.Lock(q).Take(&existing).Error; err != nil {
			return err
		}
		if existing.PaymentState == "PAID" && existing.ChannelTradeNo != fact.TradeNo {
			return channel.ErrMismatch
		}
		now := domain.Now()
		paymentTransitioned := false
		if existing.PaymentState != "PAID" {
			if err := tx.Table("payment_order").Where("id = ?", row.PaymentID).Updates(map[string]any{
				"state": "PAID", "channel_trade_no": fact.TradeNo, "paid_at": fact.PaidAt.UTC().Truncate(time.Millisecond),
				"checkout_kind": nil, "checkout_value": nil, "next_check_at": nil, "update_time": now,
			}).Error; err != nil {
				return err
			}
			paymentTransitioned = true
		}
		// 严格固定锁序 3→4→5：promo_usage → promo_campaign → promo_code。
		// 若原预占已被释放，无条件推进为 LATE_COMMITTED，绝不阻断实收资金与积分入账。
		if credit.PromoUsageID != nil {
			if err := promo.CommitUsageOnPaid(ctx, tx, *credit.PromoUsageID, now); err != nil {
				return err
			}
		}
		values := map[string]any{}
		nextCreditState := credit.CreditState
		if fact.HasRefund && (credit.CreditState == "PENDING" || credit.CreditState == "UNPAID" || credit.CreditState == "CANCELLED") {
			nextCreditState = "REFUND_HELD"
			values = map[string]any{"credit_state": nextCreditState, "next_credit_at": nil, "credit_failure_code": "CHANNEL_REFUND"}
			// 渠道已退款的事实留给对账处理。暂停未记账积分。
			if err := recordDiscrepancy(tx, row.Channel, row.MerchantID, row.PaymentID, "REFUND_MISMATCH", fact.TradeNo); err != nil {
				return err
			}
		} else if credit.CreditState == "UNPAID" || credit.CreditState == "CANCELLED" {
			nextCreditState = "PENDING"
			values = map[string]any{"credit_state": nextCreditState, "next_credit_at": now, "credit_failure_code": ""}
		}
		if len(values) > 0 {
			if err := tx.Live("recharge_order").Where("id = ?", row.ID).Updates(tx.Updates(values)).Error; err != nil {
				return err
			}
		}
		if hasDirect {
			if fact.HasRefund {
				if dp.IntentState == model.DirectPurchaseStateUnpaid {
					if err := tx.Live("direct_purchase").Where("id = ?", dp.ID).Updates(tx.Updates(map[string]any{
						"intent_state": model.DirectPurchaseStateClosed,
					})).Error; err != nil {
						return err
					}
					if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
						TenantID:    tx.Tenant,
						BuyerID:     events.ID(credit.BuyerID),
						BizType:     PaymentEventBizTypeDirectPurchase,
						BizID:       events.ID(dp.ID),
						State:       model.DirectPurchaseStateClosed,
						CreditState: nextCreditState,
						UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
					}); ok {
						pending = append(pending, dispatch)
					}
				}
			} else if dp.IntentState == model.DirectPurchaseStateUnpaid || dp.IntentState == model.DirectPurchaseStateClosed {
				if err := tx.Live("direct_purchase").Where("id = ?", dp.ID).Updates(tx.Updates(map[string]any{
					"intent_state": model.DirectPurchaseStatePaidPendingFulfill,
				})).Error; err != nil {
					return err
				}
				if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
					TenantID:    tx.Tenant,
					BuyerID:     events.ID(credit.BuyerID),
					BizType:     PaymentEventBizTypeDirectPurchase,
					BizID:       events.ID(dp.ID),
					State:       model.DirectPurchaseStatePaidPendingFulfill,
					CreditState: nextCreditState,
					UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
				}); ok {
					pending = append(pending, dispatch)
				}
			}
		} else if paymentTransitioned || len(values) > 0 {
			if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
				TenantID:    tx.Tenant,
				BuyerID:     events.ID(credit.BuyerID),
				BizType:     PaymentEventBizTypeRecharge,
				BizID:       events.ID(row.ID),
				State:       "PAID",
				CreditState: nextCreditState,
				UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
			}); ok {
				pending = append(pending, dispatch)
			}
		}
		return nil
	})
	if domain.Duplicate(err) {
		return false, channel.ErrMismatch
	}
	if err == nil && len(pending) > 0 {
		pub.flushAfterCommit(ctx, pending...)
	}
	return isDirect, err
}

func recordDiscrepancy(s *domain.Session, provider string, merchantID, paymentID snowflake.ID, kind, reference string) error {
	now := domain.Now()
	var payment *snowflake.ID
	if paymentID > 0 {
		payment = &paymentID
	}
	return s.DB.Table("blade_commerce_payment_discrepancy").Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "merchant_id"}, {Name: "kind"}, {Name: "reference"}},
		DoNothing: true,
	}).Create(map[string]any{"id": snowflake.NextID(), "tenant_id": s.Tenant, "payment_id": payment,
		"merchant_id": merchantID, "channel": provider, "kind": kind, "reference": reference, "state": "OPEN", "create_time": now, "update_time": now}).Error
}
