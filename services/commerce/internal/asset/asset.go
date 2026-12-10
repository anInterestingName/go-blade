// Package asset 通过同事务账户条件写入与不可变账本维护积分。
package asset

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

// Service 提供积分账户、手工调账、整笔冲正与只读账本查询。
type Service struct {
	// DB 是商城连接池。
	DB *gorm.DB
	// Tenant 是经营租户。
	Tenant string
	// Directory 提供商城列表所需的用户摘要。
	Directory UserDirectory
	// Redis 是可选共享 Redis 客户端，用于多副本共享用户目录增量同步水位。
	Redis *zeroredis.Redis
}

// LockAccount 按固定唯一键锁账户，开户只允许由已验证的目标主体触发。
func LockAccount(ctx context.Context, s *domain.Session, owner, dept snowflake.ID, create bool) (*model.AssetAccount, error) {
	var a model.AssetAccount
	q := func() *gorm.DB {
		return domain.Lock(s.Live("asset_account").Where("owner_id = ? AND asset_type = 'POINTS'", owner))
	}
	err := q().Take(&a).Error
	if errors.Is(err, gorm.ErrRecordNotFound) && create {
		a = model.AssetAccount{OwnerID: owner, OwnerDeptID: dept, AssetType: model.AssetPoints}
		if err = s.Insert(ctx, &a); err != nil && !domain.Duplicate(err) {
			return nil, err
		}
		// 竞争插入失败后不能携带本次未提交主键，否则GORM会追加错误的id条件。
		a = model.AssetAccount{}
		err = q().Take(&a).Error
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, domain.Fail(xerr.CommercePointsInsufficient)
	}
	return &a, err
}

// Change 在已锁账户上执行唯一记账入口；更新余额、修订和账本必须由调用者同事务提交。
func Change(ctx context.Context, s *domain.Session, a *model.AssetAccount, id snowflake.ID, delta int64, source string, sourceID snowflake.ID, reason string, reversal *snowflake.ID) (*model.AssetEntry, error) {
	e := model.AssetEntry{ID: id, Delta: delta, SourceType: source, SourceID: sourceID, Reason: reason, ReversalOfID: reversal}
	return change(ctx, s, a, e, func(ctx context.Context, e *model.AssetEntry) error {
		return s.Insert(ctx, e)
	})
}

func change(ctx context.Context, s *domain.Session, a *model.AssetAccount, e model.AssetEntry, record func(context.Context, *model.AssetEntry) error) (*model.AssetEntry, error) {
	delta := e.Delta
	if a.Status != model.AccountActive {
		return nil, domain.Fail(xerr.CommerceAccountFrozen)
	}
	if delta == 0 || delta == math.MinInt64 || a.Available < 0 || a.LockVersion == math.MaxInt64 || (delta > 0 && a.Available > math.MaxInt64-delta) {
		return nil, domain.Fail(xerr.CommerceArithmeticInvalid)
	}
	if delta < 0 && a.Available < -delta {
		return nil, domain.Fail(xerr.CommercePointsInsufficient)
	}
	after := a.Available + delta
	q := s.Live("asset_account").Where("id = ? AND lock_version = ? AND status = 1 AND available = ?", a.ID, a.LockVersion, a.Available).Updates(s.Updates(map[string]any{"available": after, "lock_version": a.LockVersion + 1}))
	if q.Error != nil {
		return nil, q.Error
	}
	if q.RowsAffected != 1 {
		return nil, domain.Fail(xerr.CommerceConflict)
	}
	e.AccountID, e.AccountRevision = a.ID, a.LockVersion+1
	e.BeforeValue, e.AfterValue = a.Available, after
	if err := record(ctx, &e); err != nil {
		return nil, err
	}
	a.Available, a.LockVersion = after, a.LockVersion+1
	return &e, nil
}

func validReason(v string) bool {
	return utf8.ValidString(v) && strings.TrimSpace(v) != "" && utf8.RuneCountInString(v) <= 500
}

func accountVO(a model.AssetAccount) *v1.Account {
	r := &v1.Account{OwnerId: a.OwnerID.String(), AssetType: model.AssetPoints, Available: strconv.FormatInt(a.Available, 10), LockVersion: strconv.FormatInt(a.LockVersion, 10), Status: int32(a.Status), StateRevision: strconv.FormatInt(a.StateRevision, 10)}
	if a.ID > 0 {
		r.Id = a.ID.String()
	}
	return r
}

// EntryVO 返回不可变账本安全字段。
func EntryVO(e model.AssetEntry) *v1.Entry {
	r := &v1.Entry{Id: e.ID.String(), AccountId: e.AccountID.String(), AccountRevision: strconv.FormatInt(e.AccountRevision, 10), Delta: strconv.FormatInt(e.Delta, 10), BeforeValue: strconv.FormatInt(e.BeforeValue, 10), AfterValue: strconv.FormatInt(e.AfterValue, 10), SourceType: e.SourceType, SourceId: e.SourceID.String(), Reason: e.Reason, CreateUser: e.CreateUser.String(), CreateTime: e.CreateTime.UTC().Format(time.RFC3339Nano)}
	if e.ReversalOfID != nil {
		r.ReversalOfId = e.ReversalOfID.String()
	}
	if e.SourceType == "REDEMPTION" && e.SourceID > 0 {
		r.OrderId = e.SourceID.String()
	}
	return r
}

// MyAsset 无账户时只返回零积分，不自动开户或送分。
func (a Service) MyAsset(ctx context.Context) (*v1.Account, error) {
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return nil, err
	}
	row := model.AssetAccount{OwnerID: snowflake.ID(s.Actor.UserID), AssetType: model.AssetPoints, Status: 1, StateRevision: 1}
	err = s.Live("asset_account").Where("owner_id = ? AND asset_type = 'POINTS'", s.Actor.UserID).Take(&row).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	return accountVO(row), nil
}

// Adjust 按已由System验证的目标部门授权；普通调用者不能自行选择目标上下文。
func (a Service) Adjust(ctx context.Context, r *v1.AdjustPointsRequest, targetDept snowflake.ID) (*v1.Entry, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	if r.AssetType != model.AssetPoints {
		return nil, domain.Fail(xerr.CommerceMethodUnsupported)
	}
	owner, err := domain.ID(r.OwnerId)
	if err != nil {
		return nil, err
	}
	delta, err := strconv.ParseInt(r.Delta, 10, 64)
	if err != nil || strconv.FormatInt(delta, 10) != r.Delta || delta == 0 || delta == math.MinInt64 || !validReason(r.Reason) {
		return nil, domain.Invalid()
	}
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return nil, err
	}
	digest := domain.Digest(r.OwnerId, r.AssetType, r.Delta, r.Reason)
	id, err := s.Command(ctx, "ADJUST", r.RequestId, digest, "ENTRY", func(tx *domain.Session, id snowflake.ID) error {
		row, err := LockAccount(ctx, tx, owner, targetDept, true)
		if err != nil {
			return err
		}
		dept := row.OwnerDeptID
		if row.LockVersion == 0 {
			dept = targetDept
		}
		if !domain.AllowsCreate(ctx, dept.Int64(), owner.Int64()) {
			return gorm.ErrRecordNotFound
		}
		if row.OwnerDeptID != dept {
			if err := tx.Live("asset_account").Where("id = ? AND lock_version = 0", row.ID).Update("owner_dept_id", dept).Error; err != nil {
				return err
			}
		}
		_, err = Change(ctx, tx, row, id, delta, "MANUAL", id, r.Reason, nil)
		return err
	})
	if err != nil {
		return nil, err
	}
	return a.entry(ctx, s, id)
}

func (a Service) entry(ctx context.Context, s *domain.Session, id snowflake.ID) (*v1.Entry, error) {
	var e model.AssetEntry
	q := s.Table("asset_entry").Where("id = ? AND account_id IN (?)", id, domain.Scope(ctx, s.Live("asset_account"), "owner_dept_id", "owner_id").Select("id"))
	if err := q.Take(&e).Error; err != nil {
		return nil, err
	}
	return EntryVO(e), nil
}

// Reverse 为原手工条目创建唯一反向条目，禁止冲正兑换扣分。
func (a Service) Reverse(ctx context.Context, r *v1.ReverseEntryRequest) (*v1.Entry, error) {
	if r == nil || !validReason(r.Reason) {
		return nil, domain.Invalid()
	}
	original, err := domain.ID(r.EntryId)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return nil, err
	}
	var pre model.AssetEntry
	if err := s.Table("asset_entry").Where("id = ?", original).Take(&pre).Error; err != nil {
		return nil, err
	}
	id, err := s.Command(ctx, "REVERSE", r.RequestId, domain.Digest(r.EntryId, r.Reason), "ENTRY", func(tx *domain.Session, id snowflake.ID) error {
		var account model.AssetAccount
		if err := domain.Lock(domain.Scope(ctx, tx.Live("asset_account"), "owner_dept_id", "owner_id").Where("id = ?", pre.AccountID)).Take(&account).Error; err != nil {
			return err
		}
		var entry model.AssetEntry
		if err := domain.Lock(tx.Table("asset_entry").Where("id = ? AND account_id = ?", original, account.ID)).Take(&entry).Error; err != nil {
			return err
		}
		if entry.SourceType != "MANUAL" || entry.Delta == math.MinInt64 {
			return domain.Fail(xerr.CommerceReversalForbidden)
		}
		var n int64
		if err := tx.Table("asset_entry").Where("reversal_of_id = ?", entry.ID).Count(&n).Error; err != nil {
			return err
		}
		if n > 0 {
			return domain.Fail(xerr.CommerceReversalForbidden)
		}
		_, err := Change(ctx, tx, &account, id, -entry.Delta, "REVERSAL", entry.ID, r.Reason, &entry.ID)
		return err
	})
	if domain.Duplicate(err) {
		err = domain.Fail(xerr.CommerceReversalForbidden)
	}
	if err != nil {
		return nil, err
	}
	return a.entry(ctx, s, id)
}

// SetStatus 冻结状态修订独立于记账修订，相同目标状态回放不产生修改。
func (a Service) SetStatus(ctx context.Context, r *v1.SetAccountStatusRequest) (*v1.MutationResult, error) {
	if r == nil || (r.Status != 1 && r.Status != 2) {
		return nil, domain.Invalid()
	}
	id, err := domain.ID(r.Id)
	if err != nil {
		return nil, err
	}
	v, err := domain.ParsePositive(r.StateRevision)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return nil, err
	}
	unposted, err := a.CheckUnpostedAccount(ctx, id)
	if err != nil {
		return nil, err
	}
	var row model.AssetAccount
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		if err := domain.Lock(tx.Live("asset_account").Where("id = ?", id)).Take(&row).Error; err != nil {
			return err
		}
		if row.LockVersion == 0 && a.Directory.Client != nil {
			if !unposted {
				return gorm.ErrRecordNotFound
			}
		} else if !domain.AllowsCreate(ctx, row.OwnerDeptID.Int64(), row.OwnerID.Int64()) {
			return gorm.ErrRecordNotFound
		}
		if row.Status == int16(r.Status) {
			return nil
		}
		if row.StateRevision != v || v == math.MaxInt64 {
			return domain.Fail(xerr.CommerceConflict)
		}
		q := tx.Live("asset_account").Where("id = ? AND state_revision = ?", id, v).Updates(tx.Updates(map[string]any{"status": r.Status, "state_revision": v + 1}))
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		row.StateRevision++
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &v1.MutationResult{Id: id.String(), StateRevision: strconv.FormatInt(row.StateRevision, 10)}, nil
}

// ListAccounts 仅返回授权所有者快照范围内的账户。
func (a Service) ListAccounts(ctx context.Context, r *v1.AccountListRequest) (*v1.AccountList, error) {
	if r == nil || r.Status < 0 || r.Status > 2 {
		return nil, domain.Invalid()
	}
	page, size, err := domain.Page(r.Current, r.Size)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return nil, err
	}
	q := domain.Scope(ctx, s.Live("asset_account"), "owner_dept_id", "owner_id")
	if r.OwnerId != "" {
		id, e := domain.ID(r.OwnerId)
		if e != nil {
			return nil, e
		}
		q = q.Where("owner_id = ?", id)
	}
	if r.Status > 0 {
		q = q.Where("status = ?", r.Status)
	}
	out := &v1.AccountList{Current: page, Size: size, Records: []*v1.Account{}}
	if err := q.Count(&out.Total).Error; err != nil {
		return nil, err
	}
	var rows []model.AssetAccount
	if err := q.Order("id DESC").Offset(int(page-1) * int(size)).Limit(int(size)).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, r := range rows {
		out.Records = append(out.Records, accountVO(r))
	}
	return out, nil
}

// ListEntries 本人入口拒绝账户参数，后台通过账户所有者范围过滤。
func (a Service) ListEntries(ctx context.Context, r *v1.EntryListRequest, buyer bool) (*v1.EntryList, error) {
	sources := []string{"", "MANUAL", "REVERSAL", "REDEMPTION", "RECHARGE", model.SourceDirectPay, "REFUND_HOLD", "REFUND_RELEASE"}
	directions := []string{"", "INCOME", "EXPENSE"}
	if r == nil || (buyer && r.AccountId != "") || !slices.Contains(sources, r.SourceType) || !slices.Contains(directions, r.Direction) {
		return nil, domain.Invalid()
	}
	page, size, err := domain.Page(r.Current, r.Size)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return nil, err
	}
	accounts := s.Live("asset_account").Select("id")
	if buyer {
		accounts = accounts.Where("owner_id = ?", s.Actor.UserID)
	} else {
		accounts = domain.Scope(ctx, accounts, "owner_dept_id", "owner_id")
	}
	q := s.Table("asset_entry").Where("account_id IN (?)", accounts)
	if r.AccountId != "" {
		id, e := domain.ID(r.AccountId)
		if e != nil {
			return nil, e
		}
		q = q.Where("account_id = ?", id)
	}
	if r.SourceType != "" {
		q = q.Where("source_type = ?", r.SourceType)
	}
	switch r.Direction {
	case "INCOME":
		q = q.Where("delta > 0")
	case "EXPENSE":
		q = q.Where("delta < 0")
	}
	if buyer && !r.IncludeDirectPassThrough {
		q = q.Where(`NOT (
			(blade_commerce_asset_entry.source_type = ? AND EXISTS (
				SELECT 1 FROM blade_commerce_direct_purchase dp
				WHERE dp.tenant_id = ? AND dp.is_deleted = 0
				  AND dp.recharge_id = blade_commerce_asset_entry.source_id
				  AND dp.intent_state = ?
				  AND dp.expected_balance_points = 0
			))
			OR
			(blade_commerce_asset_entry.source_type = ? AND EXISTS (
				SELECT 1 FROM blade_commerce_order o
				WHERE o.tenant_id = ? AND o.is_deleted = 0
				  AND o.id = blade_commerce_asset_entry.source_id
				  AND o.settlement_method = ?
			))
		)`,
			model.SourceDirectPay, s.Tenant, model.DirectPurchaseStateCompleted,
			"REDEMPTION", s.Tenant, model.SettlementDirectPay,
		)
	}
	out := &v1.EntryList{Current: page, Size: size, Records: []*v1.Entry{}}
	if err := q.Count(&out.Total).Error; err != nil {
		return nil, err
	}
	var rows []model.AssetEntry
	if err := q.Order("account_revision DESC,id DESC").Offset(int(page-1) * int(size)).Limit(int(size)).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, r := range rows {
		out.Records = append(out.Records, EntryVO(r))
	}
	if err := attachEntryOrderIDs(s, rows, out.Records); err != nil {
		return nil, err
	}
	return out, nil
}

func attachEntryOrderIDs(s *domain.Session, rows []model.AssetEntry, views []*v1.Entry) error {
	rechargeIDs := make([]snowflake.ID, 0)
	seen := make(map[snowflake.ID]bool)
	for _, row := range rows {
		if row.SourceType == model.SourceDirectPay && row.SourceID > 0 && !seen[row.SourceID] {
			seen[row.SourceID] = true
			rechargeIDs = append(rechargeIDs, row.SourceID)
		}
	}
	if len(rechargeIDs) == 0 {
		return nil
	}
	var dps []struct {
		RechargeID snowflake.ID  `gorm:"column:recharge_id"`
		OrderID    *snowflake.ID `gorm:"column:order_id"`
	}
	if err := s.Live("direct_purchase").
		Select("recharge_id, order_id").
		Where("recharge_id IN ? AND intent_state = ? AND order_id IS NOT NULL", rechargeIDs, model.DirectPurchaseStateCompleted).
		Find(&dps).Error; err != nil {
		return err
	}
	byRecharge := make(map[snowflake.ID]string, len(dps))
	for _, dp := range dps {
		if dp.OrderID != nil && *dp.OrderID > 0 {
			byRecharge[dp.RechargeID] = dp.OrderID.String()
		}
	}
	for i, row := range rows {
		if i >= len(views) || views[i] == nil || row.SourceType != model.SourceDirectPay {
			continue
		}
		if orderID, ok := byRecharge[row.SourceID]; ok {
			views[i].OrderId = orderID
		}
	}
	return nil
}
