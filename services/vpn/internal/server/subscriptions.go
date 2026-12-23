package server

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	subscriptionQueued int16 = iota + 1
	subscriptionSending
	subscriptionUncertain
	subscriptionConfirming
	subscriptionDelivered
	subscriptionRejected

	subscriptionOperator       = "operator"
	subscriptionCommerce       = "commerce"
	subscriptionSlotFree int16 = 0
	subscriptionSlotHeld int16 = 1
)

type subscription struct {
	ID                    snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	Source                string
	RequestID             string
	OrderID               snowflake.ID
	OwnerUserID           snowflake.ID
	OwnerDeptID           snowflake.ID
	VPNAccountID          *snowflake.ID
	VersionID             snowflake.ID
	PlanID                snowflake.ID
	VersionNo             int32
	PlanName              string
	DurationDays          int32
	QuotaBytes            int64
	UsageBaseline         int64
	PanelID               snowflake.ID
	PanelKey              string
	Protocol              string
	InboundTags           []string `gorm:"type:jsonb;serializer:json"`
	InboundAdopted        bool
	InboundOrderMapping   *inboundOrderMapping `gorm:"type:jsonb;serializer:json"`
	CreationMarker        string
	RemoteCreatedAt       string
	ProvisionalExpiry     int64
	StartsAt              int64
	ExpiresAt             int64
	ProductID             snowflake.ID
	ServiceExpiresAt      int64
	RequestDigest         string
	RenewalSubscriptionID *snowflake.ID
	RenewalConversion     bool
	TrafficState          int16
	TrafficNextAttempt    *time.Time
	PlanTier              int32
	ChangeType            string
	SourceSubscriptionID  *snowflake.ID
	SupersededByID        *snowflake.ID
	SupersededAt          int64
	CancelState           int16
	CancelledAt           int64
	CancelReason          string
	CancelNextAttempt     *time.Time
	ResetState            int16
	ResetPreOffset        int64
	FailureCode           string
	HoldsSlot             int16
	NextAttempt           *time.Time
	LeaseToken            snowflake.ID
	TenantID              string
	CreateUser            snowflake.ID
	CreateDept            snowflake.ID
	CreateTime            time.Time
	UpdateUser            snowflake.ID
	UpdateTime            time.Time
	Status                int16
	IsDeleted             int16
}

// TableName 返回 VPN 订阅与持久开通任务的表名。
func (subscription) TableName() string { return "blade_vpn_subscription" }

func (sub subscription) username() string { return managedUsername(sub.ID) }

func (sub subscription) legacyUsername() string { return legacyManagedUsername(sub.ID) }

func (sub subscription) serviceExpiry() int64 { return max(sub.ServiceExpiresAt, sub.ExpiresAt) }

func (sub subscription) inboundTarget() map[string][]string {
	if sub.InboundTags == nil {
		return nil
	}
	return map[string][]string{sub.Protocol: sub.InboundTags}
}

func optionalSnowflakeInt64(id *snowflake.ID) int64 {
	if id == nil {
		return 0
	}
	return id.Int64()
}

func (sub subscription) view(now time.Time) *v1.SubscriptionView {
	state := "processing"
	var serviceExpiresAt int64
	switch {
	case sub.CancelState == cancelCancelled:
		state = "cancelled"
	case sub.SupersededByID != nil:
		state = "superseded"
		if sub.SupersededAt > 0 {
			serviceExpiresAt = sub.SupersededAt
		} else {
			serviceExpiresAt = sub.serviceExpiry()
		}
	default:
		switch sub.Status {
		case subscriptionQueued:
			if sub.StartsAt > now.Unix() {
				state = "scheduled"
			}
		case subscriptionUncertain, subscriptionConfirming:
			state = "uncertain"
		case subscriptionDelivered:
			serviceExpiresAt = sub.serviceExpiry()
			state = "active"
			if sub.serviceExpiry() <= now.Unix() {
				state = "expired"
			}
		case subscriptionRejected:
			state = "not_delivered"
		}
	}
	changeType := sub.ChangeType
	if changeType == "" {
		if sub.RenewalSubscriptionID != nil {
			changeType = "renew"
		} else {
			changeType = "activate"
		}
	}
	nodeState := "inactive"
	switch state {
	case "processing", "scheduled", "uncertain", "active":
		nodeState = "pending"
		if sub.InboundTags == nil {
			nodeState = "unmapped"
		}
	case "not_delivered":
		if sub.FailureCode == "inbound_unavailable" || sub.FailureCode == "inbound_target_mismatch" || sub.FailureCode == "account_identity_changed" {
			nodeState = "unavailable"
		}
	}
	return &v1.SubscriptionView{
		Id: sub.ID.Int64(), PlanId: sub.PlanID.Int64(), VersionId: sub.VersionID.Int64(), VersionNo: sub.VersionNo,
		PlanName: sub.PlanName, DurationDays: sub.DurationDays, QuotaBytes: sub.QuotaBytes,
		State: state, StartsAt: sub.StartsAt, ExpiresAt: sub.ExpiresAt, FailureCode: sub.FailureCode, ServiceExpiresAt: serviceExpiresAt,
		PlanTier: sub.PlanTier, ChangeType: changeType,
		SourceSubscriptionId: optionalSnowflakeInt64(sub.SourceSubscriptionID),
		SupersededById:       optionalSnowflakeInt64(sub.SupersededByID),
		SupersededAt:         sub.SupersededAt,
		CancelState:          cancelStateName(sub.CancelState),
		CancelledAt:          sub.CancelledAt,
		CancelReason:         sub.CancelReason,
		OrderId:              sub.OrderID.Int64(),
		NodeState:            nodeState,
	}
}

func (s *Server) subscriptionEnabled() bool {
	return s.subscriptionsEnabled && s.db != nil && s.panels != nil && !s.inventoryOff && s.writesEnabled
}

// EnableSubscriptions 启用迁移已就绪的订阅读写能力。
func (s *Server) EnableSubscriptions() { s.subscriptionsEnabled = true }

func subscriptionRows(ctx context.Context, db *gorm.DB) *gorm.DB {
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	return exactVPNTenant(db.WithContext(ctx).Model(&subscription{}), "tenant_id", tenant.FromTenant(ctx)).
		Where("is_deleted = 0")
}

func subscriptionRequest(ctx context.Context, db *gorm.DB, request subscription) (subscription, error) {
	var row subscription
	err := subscriptionRows(ctx, db).Where("source = ? AND create_user = ? AND request_id = ?",
		request.Source, request.CreateUser, request.RequestID).Take(&row).Error
	if err == nil && (row.VersionID != request.VersionID || row.OwnerUserID != request.OwnerUserID ||
		row.OrderID != request.OrderID || row.RequestDigest != request.RequestDigest ||
		(request.Source == subscriptionOperator && row.PanelID != request.PanelID)) {
		err = status.Error(codes.AlreadyExists, "同一请求标识已用于其他订阅")
	}
	return row, err
}

// GrantSubscription 校验同租户目标及数据范围后，先按原幂等标识回放或报冲突，再针对新运营发放权威校验租户开关并持久受理。
func (s *Server) GrantSubscription(ctx context.Context, req *v1.GrantSubscriptionRequest) (*v1.SubscriptionView, error) {
	if req.GetOwnerUserId() <= 0 || req.GetVersionId() <= 0 || req.GetPanelId() <= 0 || !operationKeyPattern.MatchString(req.GetRequestId()) {
		return nil, status.Error(codes.InvalidArgument, "发放参数无效")
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionSubscriptionGrant, TargetUserId: req.GetOwnerUserId()})
	if err != nil {
		return nil, err
	}
	owner, dept := snowflake.ID(req.GetOwnerUserId()), snowflake.ID(policy.GetTargetDeptId())
	if !policy.GetTargetUserValid() || !matchesAccountScope(policy, owner, dept) {
		return nil, status.Error(codes.PermissionDenied, "目标用户不在当前授权范围")
	}
	if !s.subscriptionEnabled() {
		return nil, status.Error(codes.Unavailable, "VPN 订阅开通未启用")
	}
	request := subscription{
		Source: subscriptionOperator, RequestID: req.GetRequestId(), OwnerUserID: owner, OwnerDeptID: dept,
		VersionID: snowflake.ID(req.GetVersionId()), PanelID: snowflake.ID(req.GetPanelId()),
		CreateUser: snowflake.ID(policy.GetUserId()), CreateDept: snowflake.ID(policy.GetDeptId()),
	}
	existing, err := subscriptionRequest(ctx, s.db, request)
	if err == nil {
		return existing.view(time.Now()), nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, planDBError(err)
	}
	if err := s.requireOperatorGrantEnabled(ctx); err != nil {
		return nil, err
	}
	row, err := s.acceptSubscription(ctx, request, "", nil)
	if err != nil {
		return nil, err
	}
	return row.view(time.Now()), nil
}

func (s *Server) requireOperatorGrantEnabled(ctx context.Context) error {
	if s.settings == nil {
		return status.Error(codes.Unavailable, "运营发放配置未就绪，已暂停新发放，请稍后重试")
	}
	res, err := s.settings.GetBool(ctx, v1.OperatorGrantEnabled, settings.ReadAuthoritative)
	if err != nil {
		vpnSettingsLogger.Error(ctx, "读取 VPN 运营发放受管设置失败",
			logger.Event("vpn.settings.read_failed"),
			logger.String("setting_key", v1.KeyOperatorGrantEnabled),
			logger.String(logger.FieldTenantID, tenant.FromTenant(ctx)),
			logger.Err(err),
		)
		return status.Error(codes.Unavailable, "运营发放配置暂不可读取，已暂停新发放，请稍后重试")
	}
	if !res.Value {
		return xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNOperatorGrantDisabled, xerr.MapErrMsg(xerr.VPNOperatorGrantDisabled)))
	}
	return nil
}

func (s *Server) acceptSubscription(ctx context.Context, request subscription, failure string, terms *fv1.PurchaseTerms) (subscription, error) {
	if !s.subscriptionEnabled() {
		return subscription{}, status.Error(codes.Unavailable, "VPN 订阅开通未启用")
	}
	for range 3 {
		row, err := subscriptionRequest(ctx, s.db, request)
		if err == nil {
			return row, nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return row, planDBError(err)
		}
		row, err = s.insertSubscription(ctx, request, failure, terms)
		if err == nil {
			return row, nil
		}
		switch database.ClassifyError(err) {
		case database.ErrorDuplicateKey, database.ErrorDeadlock, database.ErrorSerialization, database.ErrorLockUnavailable:
			continue
		}
		if code := status.Code(err); code == codes.FailedPrecondition || code == codes.NotFound {
			// 等待路由或占位锁期间，相同请求可能已被另一副本提交。回滚后优先回放。
			existing, readErr := subscriptionRequest(ctx, s.db, request)
			if readErr == nil {
				return existing, nil
			}
			if !errors.Is(readErr, gorm.ErrRecordNotFound) {
				return existing, planDBError(readErr)
			}
		}
		return row, planDBError(err)
	}
	return subscription{}, status.Error(codes.Unavailable, "VPN 订阅正在并发受理，请以原标识重试")
}

func (s *Server) insertSubscription(ctx context.Context, row subscription, failure string, terms *fv1.PurchaseTerms) (subscription, error) {
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	now := time.Now().UTC()
	row.ID, row.TenantID = snowflake.NextID(), tenant.FromTenant(ctx)
	row.CreateTime, row.UpdateTime, row.UpdateUser = now, now, row.CreateUser
	if row.ChangeType == "" {
		row.ChangeType = "activate"
	}
	if direct := terms.GetDirectRenewal(); direct != nil {
		target := snowflake.ID(fulfillment.ParseID(direct.GetSubscriptionId()))
		row.RenewalSubscriptionID = &target
		row.ChangeType = "renew"
		row.StartsAt, row.ExpiresAt = direct.GetPreviousExpiresAt(), direct.GetExpiresAt()
	} else if up := terms.GetUpgrade(); up != nil {
		src := snowflake.ID(fulfillment.ParseID(up.GetSourceSubscriptionId()))
		row.ChangeType = "upgrade"
		row.SourceSubscriptionID = &src
	} else if down := terms.GetDowngrade(); down != nil {
		src := snowflake.ID(fulfillment.ParseID(down.GetSourceSubscriptionId()))
		row.ChangeType = "downgrade"
		row.SourceSubscriptionID = &src
	} else if terms.GetPeriod() != nil {
		row.ChangeType = "renew"
	}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		if existing, err := subscriptionRequest(ctx, tx, row); err == nil {
			row = existing
			return nil
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if failure == "" {
			version, rejected, err := s.prepareSubscription(ctx, tx, &row, true, row.Source == subscriptionOperator)
			if err != nil {
				return err
			}
			row.PlanID, row.PlanTier, row.PlanName, row.VersionNo = version.PlanID, version.Tier, version.Name, version.VersionNo
			row.DurationDays, row.QuotaBytes = version.DurationDays, version.QuotaBytes
			failure = rejected
			now = time.Now().UTC()
			if row.Source == subscriptionOperator {
				if failure == "" {
					failure, err = allocateSubscriptionPeriod(ctx, tx, &row, now)
					if failure == "" && row.StartsAt > 0 {
						row.ChangeType = "renew"
					}
				}
			} else {
				var preview *fv1.PurchasePreview
				candidate := row
				// 已成交的旧预约按原时段语义复核。
				if terms.GetPeriod() != nil {
					candidate.ProductID = 0
				}
				preview, _, err = evaluateCommercePeriod(ctx, tx, candidate, failure, now)
				if err == nil {
					failure = preview.GetReason()
					if failure == "" && (terms != nil || candidate.ProductID != 0) && !samePurchaseTerms(terms, preview.GetTerms()) {
						failure = "purchase_terms_changed"
					}
					if failure == "" {
						switch preview.GetTerms().GetAction() {
						case "upgrade":
							up := preview.GetTerms().GetUpgrade()
							src := snowflake.ID(fulfillment.ParseID(up.GetSourceSubscriptionId()))
							row.ChangeType = "upgrade"
							row.SourceSubscriptionID = &src
							row.StartsAt = now.Unix()
							row.ExpiresAt = row.StartsAt + int64(row.DurationDays)*86400
							if row.ExpiresAt > maxAccountExpiry {
								failure = "schedule_limit"
							}
						case "downgrade":
							down := preview.GetTerms().GetDowngrade()
							src := snowflake.ID(fulfillment.ParseID(down.GetSourceSubscriptionId()))
							row.ChangeType = "downgrade"
							row.SourceSubscriptionID = &src
							row.StartsAt = down.GetStartsAt()
							row.ExpiresAt = down.GetExpiresAt()
						case "renew":
							row.ChangeType = "renew"
							if period := preview.GetTerms().GetPeriod(); period != nil {
								row.StartsAt, row.ExpiresAt = period.GetStartsAt(), period.GetExpiresAt()
							}
						default:
							row.ChangeType = "activate"
						}
						if failure == "" {
							err = releaseExpiredSubscription(ctx, tx, row.OwnerUserID, now)
						}
					}
				}
			}
			if err != nil {
				return err
			}
		}
		if failure != "" {
			if row.Source == subscriptionOperator {
				return subscriptionGrantError(failure)
			}
			row.Status, row.FailureCode = subscriptionRejected, failure
		} else {
			row.Status, row.HoldsSlot, row.NextAttempt = subscriptionQueued, subscriptionSlotHeld, &now
			switch {
			case row.RenewalSubscriptionID != nil:
				row.HoldsSlot = subscriptionSlotFree
			case row.ChangeType == "upgrade":
				// 升档在交付旧主订阅释放前不得占位，避免冲突 uk_vpn_sub_active_owner 索引。
				row.HoldsSlot = subscriptionSlotFree
			case row.ChangeType == "downgrade" || row.StartsAt > 0:
				start := time.Unix(row.StartsAt, 0).UTC()
				row.HoldsSlot, row.NextAttempt = subscriptionSlotFree, &start
			}
			if row.VPNAccountID == nil {
				row.CreationMarker = "blade-sub:" + rand.Text()
			}
		}
		return tx.Create(&row).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return row, err
}

func (s *Server) prepareSubscription(ctx context.Context, tx *gorm.DB, row *subscription, lock, newPurchase bool) (catalogVersion, string, error) {
	var account accountBinding
	err := ownerAccounts(ctx, tx, row.OwnerUserID).Take(&account).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return catalogVersion{}, "", err
	}
	failure := ""
	if account.ID == 0 {
		pending, err := pendingManualCreation(ctx, tx, row.OwnerUserID)
		if err != nil {
			return catalogVersion{}, "", err
		}
		if pending {
			failure = "account_pending"
		}
	} else if account.isFrozen() {
		failure = "account_frozen"
	} else if account.Status != 1 {
		failure = "account_unavailable"
	}
	version, panel, rejected, err := provisioningRoute(ctx, tx, row.VersionID, row.PanelID, account.PanelKey, lock)
	if err != nil {
		return version, "", err
	}
	if failure == "" {
		failure = rejected
		if newPurchase && version.InboundScope == nil && panel.InboundSalesManaged {
			failure = "inbound_unavailable"
		}
	}
	if account.ID != 0 && (failure == "" || failure == "account_panel_mismatch") {
		row.VPNAccountID = &account.ID
		row.RemoteCreatedAt = account.RemoteCreatedAt
		var writing int64
		operations := exactVPNTenant(tx.WithContext(ctx).Model(&accountOperation{}), "tenant_id", tenant.FromTenant(ctx))
		if err := operations.Where("account_id = ? AND status IN (1, 2, 3) AND is_deleted = 0", account.ID).Count(&writing).Error; err != nil {
			return version, "", err
		}
		if writing != 0 {
			failure = "account_pending"
		}
	}
	if failure == "" {
		row.setProvisioningTarget(version, panel)
	}
	return version, failure, nil
}

func (sub *subscription) setProvisioningTarget(version catalogVersion, panel panelRow) {
	sub.PanelID, sub.PanelKey, sub.Protocol = panel.ID, panel.PanelKey, panel.CreateProtocol
	if scope := version.InboundScope; scope != nil {
		sub.InboundTags = make([]string, 0, len(scope.Nodes))
		for _, node := range scope.Nodes {
			sub.InboundTags = append(sub.InboundTags, node.Tag)
		}
	}
}

func releaseExpiredSubscription(ctx context.Context, tx *gorm.DB, owner snowflake.ID, now time.Time) error {
	cutoff := now.Unix()
	return subscriptionRows(ctx, tx).Where("holds_slot = 1 AND is_deleted = 0 AND owner_user_id = ? AND status = ? AND expires_at <= ? AND service_expires_at <= ?",
		owner, subscriptionDelivered, cutoff, cutoff).
		Updates(map[string]any{"holds_slot": subscriptionSlotFree, "update_user": 0, "update_time": now}).Error
}

func allocateSubscriptionPeriod(ctx context.Context, tx *gorm.DB, row *subscription, now time.Time) (string, error) {
	pending, err := accountRenewalPending(ctx, tx, *row, now)
	if err != nil || pending {
		return "account_pending", err
	}
	if err := releaseExpiredSubscription(ctx, tx, row.OwnerUserID, now); err != nil {
		return "", err
	}
	var occupied subscription
	err = subscriptionRows(ctx, tx).Select("status", "expires_at", "service_expires_at").Where("holds_slot = 1 AND is_deleted = 0 AND owner_user_id = ?", row.OwnerUserID).
		Clauses(clause.Locking{Strength: "UPDATE"}).Take(&occupied).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return "", err
	}
	if err == nil && (row.VPNAccountID == nil || occupied.Status != subscriptionDelivered) {
		return "subscription_exists", nil
	}
	if row.VPNAccountID == nil {
		return "", nil
	}
	var tail subscription
	err = subscriptionRows(ctx, tx).Select("expires_at").
		Where("vpn_account_id = ? AND status = ? AND holds_slot = ? AND cancel_state = 0 AND superseded_by_id IS NULL AND expires_at > ? AND renewal_subscription_id IS NULL",
			*row.VPNAccountID, subscriptionQueued, subscriptionSlotFree, now.Unix()).
		Order("expires_at DESC").Take(&tail).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return "", err
	}
	if start := max(occupied.serviceExpiry(), tail.ExpiresAt); start > now.Unix() {
		expiry := start + int64(row.DurationDays)*86400
		if expiry > maxAccountExpiry {
			return "schedule_limit", nil
		}
		row.StartsAt, row.ExpiresAt = start, expiry
	}
	return "", nil
}

func subscriptionGrantError(reason string) error {
	switch reason {
	case "version_not_found":
		return status.Error(codes.NotFound, "套餐版本不存在")
	case "version_unavailable":
		return status.Error(codes.FailedPrecondition, "套餐版本尚未发布或套餐已停售")
	case "subscription_exists":
		return status.Error(codes.FailedPrecondition, "用户已有有效或待开通订阅")
	case "account_frozen":
		return xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountFrozen, xerr.MapErrMsg(xerr.VPNAccountFrozen)))
	case "account_pending":
		return status.Error(codes.FailedPrecondition, "用户的 VPN 账户有待确认的操作")
	case "account_unavailable":
		return status.Error(codes.FailedPrecondition, "用户的 VPN 账户当前不可用")
	case "account_panel_mismatch":
		return status.Error(codes.FailedPrecondition, "用户的现有 VPN 面板不支持所选套餐或面板")
	case "inbound_target_mismatch":
		return status.Error(codes.FailedPrecondition, "套餐版本的入站与所选面板不匹配")
	case "inbound_unavailable":
		return status.Error(codes.FailedPrecondition, "套餐版本的入站缺失、已下架或目录需要刷新")
	case "schedule_limit":
		return status.Error(codes.FailedPrecondition, "续期超过支持的到期时间")
	default:
		return status.Error(codes.FailedPrecondition, "套餐在所选面板无有效开通绑定")
	}
}

func enabledPanelBindings(db *gorm.DB, tid string) *gorm.DB {
	rows := db.Table("blade_vpn_panel_plan AS b").
		Joins("JOIN blade_vpn_panel AS h ON h.id = b.panel_id AND h.status = 1 AND h.is_deleted = 0")
	return exactVPNTenant(rows, "b.tenant_id", tid).Where("b.status = ?", bindingEnabled)
}

func provisionableBindings(db *gorm.DB, tid string) *gorm.DB {
	return enabledPanelBindings(db, tid).Where("h.create_protocol IN ?", []string{"vless", "vmess", "trojan"})
}

// exactVPNTenant 的列名来自固定 SQL。常规等值条件保留索引过滤，精确条件隔离仅大小写不同的租户。
func exactVPNTenant(db *gorm.DB, column, tid string) *gorm.DB {
	db = db.Where(column+" = ?", tid)
	if db.Dialector.Name() == database.DriverPostgres {
		return db.Where(column+` COLLATE "C" = ?`, tid)
	}
	return db
}

func provisioningRoute(ctx context.Context, tx *gorm.DB, versionID, panelID snowflake.ID, accountPanel string, lock bool) (catalogVersion, panelRow, string, error) {
	// 锁定指定版本的套餐行。绑定变更也锁同一套餐行，面板行通过锁定读复核。
	tid := tenant.FromTenant(ctx)
	var version catalogVersion
	err := exactVPNTenant(tx, "tenant_id", tid).Where("id = ?", versionID).Take(&version).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return version, panelRow{}, "version_not_found", nil
	}
	if err != nil {
		return version, panelRow{}, "", err
	}
	var plan catalogPlan
	planQuery := planRows(tx, tid).Where("id = ?", version.PlanID)
	if lock {
		planQuery = planQuery.Clauses(clause.Locking{Strength: "SHARE"})
	}
	err = planQuery.Take(&plan).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && (plan.Status != planPublished || version.PublishedAt == nil)) {
		return version, panelRow{}, "version_unavailable", nil
	}
	if err != nil {
		return version, panelRow{}, "", err
	}
	var candidates []panelRow
	query := provisionableBindings(tx, tid)
	if accountPanel != "" {
		query = enabledPanelBindings(tx, tid).Where("h.panel_key = ?", accountPanel)
	}
	query = query.Where("b.plan_id = ?", plan.ID)
	if scope := version.InboundScope; scope != nil {
		if panelID != 0 && panelID != scope.PanelID {
			return version, panelRow{}, "inbound_target_mismatch", nil
		}
		query = query.Where("b.panel_id = ?", scope.PanelID)
	}
	if panelID != 0 {
		query = query.Where("b.panel_id = ?", panelID)
	}
	if lock {
		query = query.Clauses(clause.Locking{Strength: "SHARE"})
	}
	err = query.Select("h.id,h.panel_key,h.create_protocol,h.inbound_sync_ok,h.inbound_sales_managed").Find(&candidates).Error
	if err != nil {
		return version, panelRow{}, "", err
	}
	panel, reason := selectProvisioningPanel(plan, version.InboundScope, candidates, accountPanel)
	if reason == "" && version.InboundScope != nil {
		reason, err = inboundDeliveryFailure(ctx, tx, panel, version.InboundScope)
	}
	return version, panel, reason, err
}

func inboundDeliveryFailure(ctx context.Context, tx *gorm.DB, panel panelRow, scope *planInboundScope) (string, error) {
	err := validateInboundScope(ctx, tx, panel, scope)
	if status.Code(err) == codes.FailedPrecondition {
		return "inbound_unavailable", nil
	}
	return "", err
}

func selectProvisioningPanel(plan catalogPlan, scope *planInboundScope, candidates []panelRow, accountPanel string) (panelRow, string) {
	if scope != nil {
		for _, panel := range candidates {
			if panel.ID == scope.PanelID {
				return panel, ""
			}
		}
	} else if len(candidates) == 1 {
		return candidates[0], ""
	}
	if accountPanel != "" {
		return panelRow{}, "account_panel_mismatch"
	}
	if scope != nil {
		return panelRow{}, "panel_unavailable"
	}
	for _, panel := range candidates {
		if plan.DefaultPanelID != nil && panel.ID == *plan.DefaultPanelID {
			return panel, ""
		}
	}
	reason := "panel_unavailable"
	if len(candidates) > 1 {
		reason = "default_panel_required"
	}
	return panelRow{}, reason
}
