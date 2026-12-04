// Package recharge 查询并记录资金对账差异的人工处理结果。
package recharge

import (
	"context"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type discrepancyRow struct {
	ID, MerchantID                     snowflake.ID
	RechargeID                         *snowflake.ID
	Kind, Reference, State, Resolution string
	UpdateTime                         time.Time
}

func hasAllDataScope(ctx context.Context) bool {
	scope, ok := database.FromDataScope(ctx)
	return ok && scope.Type == database.DataScopeAll
}

func discrepancies(ctx context.Context, s *domain.Session, allowOrphan bool) *gorm.DB {
	scope := domain.Scope(ctx, s.Live("recharge_order"), "buyer_dept_id", "buyer_id").Select("id")
	q := s.DB.Table("blade_commerce_payment_discrepancy AS d").
		Joins("LEFT JOIN blade_commerce_payment_order AS p ON p.tenant_id = d.tenant_id AND p.id = d.payment_id AND p.merchant_id = d.merchant_id")
	if allowOrphan {
		q = q.Where("d.tenant_id = ? AND (d.payment_id IS NULL OR p.recharge_id IN (?))", s.Tenant, scope)
	} else {
		q = q.Where("d.tenant_id = ? AND d.payment_id IS NOT NULL AND p.recharge_id IN (?)", s.Tenant, scope)
	}
	q = q.Select("d.id, d.merchant_id, p.recharge_id, d.kind, d.reference, d.state, d.resolution, d.update_time")
	q.AddError(scope.Error)
	return q
}

// ListDiscrepancies 查询当前租户且在运营数据范围内的资金差异。
func (s Service) ListDiscrepancies(ctx context.Context, req *v1.RechargeDiscrepancyListRequest) (*v1.RechargeDiscrepancyList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	merchantID, err := domain.OptionalID(req.GetMerchantId())
	if err != nil {
		return nil, err
	}
	q := discrepancies(ctx, session, true)
	if merchantID != nil {
		q = q.Where("d.merchant_id = ?", *merchantID)
	}
	if state := req.GetState(); state != "" {
		if state != "OPEN" && state != "RESOLVED" {
			return nil, domain.Invalid()
		}
		q = q.Where("d.state = ?", state)
	}
	var total int64
	if err := q.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, err
	}
	var rows []discrepancyRow
	if err := q.Order("d.update_time DESC, d.id DESC").Offset(int((current - 1) * size)).Limit(int(size)).Find(&rows).Error; err != nil {
		return nil, err
	}
	result := &v1.RechargeDiscrepancyList{Records: make([]*v1.RechargeDiscrepancy, 0, len(rows)),
		Total: strconv.FormatInt(total, 10), Current: current, Size: size}
	for _, row := range rows {
		result.Records = append(result.Records, row.view())
	}
	return result, nil
}

// ResolveDiscrepancy 按当前动作及数据范围登记处理人和处理说明。
func (s Service) ResolveDiscrepancy(ctx context.Context, req *v1.ResolveRechargeDiscrepancyRequest) (*v1.RechargeDiscrepancy, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	id, err := domain.ID(req.GetId())
	resolution := strings.TrimSpace(req.GetResolution())
	if err != nil || !validNote(resolution) {
		return nil, domain.Invalid()
	}
	var row discrepancyRow
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		row = discrepancyRow{}
		lock := clause.Locking{Strength: "UPDATE", Table: clause.Table{Name: "d"}}
		// 未关联本地订单的租户级孤儿差异仅允许全租户范围运营核销，避免受限范围误标已处理。
		if err := discrepancies(ctx, tx, hasAllDataScope(ctx)).Where("d.id = ?", id).Clauses(lock).Take(&row).Error; err != nil {
			return err
		}
		if row.State == "RESOLVED" {
			if row.Resolution != resolution {
				return domain.Fail(xerr.CommerceConflict)
			}
			return nil
		}
		row.State, row.Resolution, row.UpdateTime = "RESOLVED", resolution, domain.Now()
		return tx.Table("payment_discrepancy").Where("id = ?", id).Updates(map[string]any{"state": row.State,
			"resolution": resolution, "update_user": tx.Actor.UserID, "update_time": row.UpdateTime}).Error
	})
	if err != nil {
		return nil, err
	}
	return row.view(), nil
}

func (r discrepancyRow) view() *v1.RechargeDiscrepancy {
	out := &v1.RechargeDiscrepancy{Id: r.ID.String(), MerchantId: r.MerchantID.String(), Kind: r.Kind,
		Reference: r.Reference, State: r.State, Resolution: r.Resolution, UpdatedAt: r.UpdateTime.UTC().Format(time.RFC3339Nano)}
	if r.RechargeID != nil {
		out.RechargeId = r.RechargeID.String()
	}
	return out
}
