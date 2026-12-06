package promo

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type batchSummaryRow struct {
	BatchRecord
	ActiveCodeCount  int32
	RevokedCodeCount int32
}

type codeWithMetaRow struct {
	CodeRecord
	SourceName string
}

type createBatchParams struct {
	campaignID   snowflake.ID
	sourceName   string
	createMode   string
	codePrefix   string
	codeCount    int32
	customNorm   string
	customDisp   string
	maxUses      int32
	perUserLimit *int32
	expiresAt    *time.Time
	requestID    string
}

// CreatePromoCodes 统一处理 CUSTOM（指定单个码）与 GENERATED（批量生成 1~5000 个去混淆码）的幂等发码。
func (s Service) CreatePromoCodes(ctx context.Context, req *v1.CreatePromoCodesRequest) (*v1.PromoBatch, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	params, err := validateCreateCodesInput(req)
	if err != nil {
		return nil, err
	}

	// 快速路径：先检查 (tenant_id, campaign_id, request_id) 是否已存在，满足同键同参重放 / 同键异参 48211。
	if replayed, err := s.tryReplayBatch(session, params); err != nil {
		return nil, err
	} else if replayed != nil {
		return replayed, nil
	}

	var createdBatchID snowflake.ID
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		campaign, err := loadLiveCampaign(tx, params.campaignID, true)
		if err != nil {
			return err
		}
		if campaign.CampaignState == CampaignEnded {
			return domain.Fail(xerr.CommerceConflict)
		}
		if params.expiresAt != nil && !params.expiresAt.After(campaign.ValidFrom) {
			return domain.Invalid()
		}

		// 事务内复核幂等批次，避免并发写入。
		existing, err := findBatchByRequestID(tx, params.campaignID, params.requestID)
		if err != nil {
			return err
		}
		if existing != nil {
			if err := verifyBatchIdempotency(tx, *existing, params); err != nil {
				return err
			}
			createdBatchID = existing.ID
			return nil
		}

		now := s.now()
		batch := BatchRecord{
			ID:         snowflake.NextID(),
			CampaignID: params.campaignID,
			SourceName: params.sourceName,
			CreateMode: params.createMode,
			CodePrefix: params.codePrefix,
			CodeCount:  params.codeCount,
			RequestID:  params.requestID,
			BatchState: StateActive,
			TenantID:   tx.Tenant,
			CreateUser: snowflake.ID(tx.Actor.UserID),
			CreateDept: snowflake.ID(tx.Actor.DeptID),
			CreateTime: now,
			UpdateUser: snowflake.ID(tx.Actor.UserID),
			UpdateTime: now,
			Status:     statusNormal,
			IsDeleted:  0,
		}
		if err := tx.DB.Table("blade_commerce_promo_batch").Create(&batch).Error; err != nil {
			return err
		}
		createdBatchID = batch.ID

		if params.createMode == CreateModeCustom {
			code := CodeRecord{
				ID:             snowflake.NextID(),
				CampaignID:     params.campaignID,
				BatchID:        batch.ID,
				NormalizedCode: params.customNorm,
				DisplayCode:    params.customDisp,
				MaxUses:        params.maxUses,
				PerUserLimit:   params.perUserLimit,
				ExpiresAt:      params.expiresAt,
				CodeState:      StateActive,
				TenantID:       tx.Tenant,
				CreateUser:     snowflake.ID(tx.Actor.UserID),
				CreateDept:     snowflake.ID(tx.Actor.DeptID),
				CreateTime:     now,
				UpdateUser:     snowflake.ID(tx.Actor.UserID),
				UpdateTime:     now,
				Status:         statusNormal,
				IsDeleted:      0,
			}
			if err := tx.DB.Table("blade_commerce_promo_code").Create(&code).Error; err != nil {
				if domain.Duplicate(err) {
					return domain.Fail(xerr.CommerceCodeDuplicate)
				}
				return err
			}
			return nil
		}

		return insertGeneratedCodes(tx, batch, params, now)
	})
	if err != nil {
		// 并发触发 (tenant_id, campaign_id, request_id) 唯一约束时执行幂等重放或异参 48211 拒绝。
		if domain.Duplicate(err) {
			if replayed, replayErr := s.tryReplayBatch(session, params); replayErr != nil {
				return nil, replayErr
			} else if replayed != nil {
				return replayed, nil
			}
		}
		return nil, err
	}

	return loadBatchSummary(session, createdBatchID)
}

func validateCreateCodesInput(req *v1.CreatePromoCodesRequest) (createBatchParams, error) {
	if req == nil || !validText(req.SourceName, 100, false) || req.MaxUses < 0 {
		return createBatchParams{}, domain.Invalid()
	}
	campaignID, err := domain.ID(req.GetCampaignId())
	if err != nil {
		return createBatchParams{}, err
	}
	if !batchRequestIDPattern.MatchString(req.GetRequestId()) {
		return createBatchParams{}, domain.Invalid()
	}
	var perUserLimit *int32
	if req.PerUserLimit != nil {
		v := req.GetPerUserLimit()
		if v < 0 {
			return createBatchParams{}, domain.Invalid()
		}
		perUserLimit = &v
	}
	var expiresAt *time.Time
	if req.GetExpiresAt() != "" {
		t, err := parseUTCTimestamp(req.GetExpiresAt())
		if err != nil {
			return createBatchParams{}, err
		}
		expiresAt = &t
	}

	out := createBatchParams{
		campaignID:   campaignID,
		sourceName:   req.SourceName,
		createMode:   req.CreateMode,
		maxUses:      req.MaxUses,
		perUserLimit: perUserLimit,
		expiresAt:    expiresAt,
		requestID:    req.RequestId,
	}

	switch req.CreateMode {
	case CreateModeCustom:
		if req.GetCodePrefix() != "" || (req.GetCodeCount() != 0 && req.GetCodeCount() != 1) {
			return createBatchParams{}, domain.Invalid()
		}
		norm, disp, err := NormalizeCustomCodeDisplay(req.GetCustomCode())
		if err != nil {
			return createBatchParams{}, domain.Invalid()
		}
		out.codeCount = 1
		out.customNorm = norm
		out.customDisp = disp
	case CreateModeGenerated:
		if req.GetCustomCode() != "" || req.GetCodeCount() < 1 || req.GetCodeCount() > MaxBatchCodeCount {
			return createBatchParams{}, domain.Invalid()
		}
		prefix, err := ValidateCodePrefix(req.GetCodePrefix())
		if err != nil {
			return createBatchParams{}, domain.Invalid()
		}
		out.codePrefix = prefix
		out.codeCount = req.GetCodeCount()
	default:
		return createBatchParams{}, domain.Invalid()
	}
	return out, nil
}

func insertGeneratedCodes(tx *domain.Session, batch BatchRecord, params createBatchParams, now time.Time) error {
	const maxCollisionRounds = 8
	remaining := int(params.codeCount)
	seenLocal := make(map[string]struct{}, remaining)

	for round := 0; round < maxCollisionRounds && remaining > 0; round++ {
		chunk := make([]CodeRecord, 0, remaining)
		for len(chunk) < remaining {
			norm, disp, err := GenerateCode(params.codePrefix, DefaultCodeBodyLen)
			if err != nil {
				return err
			}
			if _, dup := seenLocal[norm]; dup {
				continue
			}
			seenLocal[norm] = struct{}{}
			chunk = append(chunk, CodeRecord{
				ID:             snowflake.NextID(),
				CampaignID:     params.campaignID,
				BatchID:        batch.ID,
				NormalizedCode: norm,
				DisplayCode:    disp,
				MaxUses:        params.maxUses,
				PerUserLimit:   params.perUserLimit,
				ExpiresAt:      params.expiresAt,
				CodeState:      StateActive,
				TenantID:       tx.Tenant,
				CreateUser:     snowflake.ID(tx.Actor.UserID),
				CreateDept:     snowflake.ID(tx.Actor.DeptID),
				CreateTime:     now,
				UpdateUser:     snowflake.ID(tx.Actor.UserID),
				UpdateTime:     now,
				Status:         statusNormal,
				IsDeleted:      0,
			})
		}

		res := tx.DB.Table("blade_commerce_promo_code").
			Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "normalized_code"}},
				DoNothing: true,
			}).
			CreateInBatches(chunk, 500)
		if res.Error != nil {
			return res.Error
		}
		remaining -= int(res.RowsAffected)
	}
	if remaining > 0 {
		return domain.Fail(xerr.CommerceConflict)
	}
	return nil
}

func (s Service) tryReplayBatch(session *domain.Session, params createBatchParams) (*v1.PromoBatch, error) {
	existing, err := findBatchByRequestID(session, params.campaignID, params.requestID)
	if err != nil || existing == nil {
		return nil, err
	}
	if err := verifyBatchIdempotency(session, *existing, params); err != nil {
		return nil, err
	}
	return loadBatchSummary(session, existing.ID)
}

func findBatchByRequestID(session *domain.Session, campaignID snowflake.ID, requestID string) (*BatchRecord, error) {
	var row BatchRecord
	err := session.Live("promo_batch").
		Where("campaign_id = ? AND request_id = ?", campaignID, requestID).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func verifyBatchIdempotency(session *domain.Session, existing BatchRecord, params createBatchParams) error {
	if existing.SourceName != params.sourceName ||
		existing.CreateMode != params.createMode ||
		existing.CodePrefix != params.codePrefix ||
		existing.CodeCount != params.codeCount {
		return domain.Fail(xerr.CommerceRequestConflict)
	}
	var sample CodeRecord
	if err := session.Live("promo_code").Where("batch_id = ?", existing.ID).Order("id ASC").Take(&sample).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.Fail(xerr.CommerceRequestConflict)
		}
		return err
	}
	if sample.MaxUses != params.maxUses ||
		!equalInt32Ptr(sample.PerUserLimit, params.perUserLimit) ||
		!equalTimePtr(sample.ExpiresAt, params.expiresAt) {
		return domain.Fail(xerr.CommerceRequestConflict)
	}
	if params.createMode == CreateModeCustom && sample.NormalizedCode != params.customNorm {
		return domain.Fail(xerr.CommerceRequestConflict)
	}
	return nil
}

func equalInt32Ptr(a, b *int32) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func equalTimePtr(a, b *time.Time) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.UTC().Truncate(time.Millisecond).Equal(b.UTC().Truncate(time.Millisecond))
}

func loadBatchSummary(session *domain.Session, batchID snowflake.ID) (*v1.PromoBatch, error) {
	var row batchSummaryRow
	err := session.DB.Table("blade_commerce_promo_batch AS b").
		Select(`b.*,
			(SELECT COUNT(*) FROM blade_commerce_promo_code AS c WHERE c.tenant_id = b.tenant_id AND c.batch_id = b.id AND c.is_deleted = 0 AND c.code_state = 'ACTIVE') AS active_code_count,
			(SELECT COUNT(*) FROM blade_commerce_promo_code AS c WHERE c.tenant_id = b.tenant_id AND c.batch_id = b.id AND c.is_deleted = 0 AND c.code_state = 'REVOKED') AS revoked_code_count`).
		Where("b.tenant_id = ? AND b.id = ? AND b.is_deleted = 0", session.Tenant, batchID).
		Take(&row).Error
	if err != nil {
		return nil, err
	}
	return batchView(row), nil
}

// ListPromoBatches 分页查询指定活动下的发码批次。
func (s Service) ListPromoBatches(ctx context.Context, req *v1.ListPromoBatchesRequest) (*v1.PromoBatchList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	campaignID, err := domain.ID(req.GetCampaignId())
	if err != nil {
		return nil, err
	}
	stateFilter := req.GetBatchState()
	if stateFilter != "" && !validCodeOrBatchState(stateFilter) {
		return nil, domain.Invalid()
	}

	base := session.DB.Table("blade_commerce_promo_batch AS b").
		Where("b.tenant_id = ? AND b.campaign_id = ? AND b.is_deleted = 0", session.Tenant, campaignID)
	if stateFilter != "" {
		base = base.Where("b.batch_state = ?", stateFilter)
	}
	var total int64
	if err := base.Count(&total).Error; err != nil {
		return nil, err
	}
	var rows []batchSummaryRow
	if err := base.Select(`b.*,
			(SELECT COUNT(*) FROM blade_commerce_promo_code AS c WHERE c.tenant_id = b.tenant_id AND c.batch_id = b.id AND c.is_deleted = 0 AND c.code_state = 'ACTIVE') AS active_code_count,
			(SELECT COUNT(*) FROM blade_commerce_promo_code AS c WHERE c.tenant_id = b.tenant_id AND c.batch_id = b.id AND c.is_deleted = 0 AND c.code_state = 'REVOKED') AS revoked_code_count`).
		Order("b.create_time DESC, b.id DESC").
		Offset(int((current - 1) * size)).
		Limit(int(size)).
		Find(&rows).Error; err != nil {
		return nil, err
	}

	records := make([]*v1.PromoBatch, 0, len(rows))
	for _, row := range rows {
		records = append(records, batchView(row))
	}
	return &v1.PromoBatchList{
		Records: records,
		Total:   decimal(total),
		Current: current,
		Size:    size,
	}, nil
}

// RevokePromoBatch 将指定批次置为 REVOKED 并作废该批次下全部尚处于 ACTIVE 状态的优惠码（已核销历史不受影响）。
func (s Service) RevokePromoBatch(ctx context.Context, req *v1.RevokePromoBatchRequest) (*v1.RevokePromoBatchReply, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	batchID, err := domain.ID(req.GetBatchId())
	if err != nil {
		return nil, err
	}

	var revokedCodes int32
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		var batch BatchRecord
		if err := domain.Lock(tx.Live("promo_batch").Where("id = ?", batchID)).Take(&batch).Error; err != nil {
			return err
		}
		now := s.now()
		if batch.BatchState != StateRevoked {
			if err := tx.Live("promo_batch").Where("id = ?", batch.ID).Updates(map[string]any{
				"batch_state": StateRevoked,
				"update_user": tx.Actor.UserID,
				"update_time": now,
			}).Error; err != nil {
				return err
			}
		}
		res := tx.Live("promo_code").
			Where("batch_id = ? AND code_state = ?", batch.ID, StateActive).
			Updates(map[string]any{
				"code_state":  StateRevoked,
				"update_user": tx.Actor.UserID,
				"update_time": now,
			})
		if res.Error != nil {
			return res.Error
		}
		revokedCodes = int32(res.RowsAffected)
		return nil
	})
	if err != nil {
		return nil, err
	}
	summary, err := loadBatchSummary(session, batchID)
	if err != nil {
		return nil, err
	}
	return &v1.RevokePromoBatchReply{
		Batch:        summary,
		RevokedCodes: revokedCodes,
	}, nil
}

// ListPromoCodes 分页查询指定活动下的优惠码明细，支持按批次、码关键词与状态筛选。
func (s Service) ListPromoCodes(ctx context.Context, req *v1.ListPromoCodesRequest) (*v1.PromoCodeList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	campaignID, err := domain.ID(req.GetCampaignId())
	if err != nil {
		return nil, err
	}
	batchID, err := domain.OptionalID(req.GetBatchId())
	if err != nil {
		return nil, err
	}
	stateFilter := req.GetCodeState()
	if stateFilter != "" && !validCodeOrBatchState(stateFilter) {
		return nil, domain.Invalid()
	}
	keyword := strings.TrimSpace(req.GetKeyword())
	if !validText(keyword, 40, true) {
		return nil, domain.Invalid()
	}

	campaign, err := loadLiveCampaign(session, campaignID, false)
	if err != nil {
		return nil, err
	}

	base := session.DB.Table("blade_commerce_promo_code AS c").
		Joins("JOIN blade_commerce_promo_batch AS b ON b.tenant_id = c.tenant_id AND b.id = c.batch_id AND b.is_deleted = 0").
		Where("c.tenant_id = ? AND c.campaign_id = ? AND c.is_deleted = 0", session.Tenant, campaignID)
	if batchID != nil {
		base = base.Where("c.batch_id = ?", *batchID)
	}
	if stateFilter != "" {
		base = base.Where("c.code_state = ?", stateFilter)
	}
	if keyword != "" {
		upper := strings.ToUpper(keyword)
		compact := strings.NewReplacer(" ", "", "-", "").Replace(upper)
		if compact != "" {
			base = base.Where(
				"(c.normalized_code LIKE ? ESCAPE '\\' OR c.display_code LIKE ? ESCAPE '\\' OR LOWER(b.source_name) LIKE LOWER(?) ESCAPE '\\')",
				"%"+escapeLike(compact)+"%",
				"%"+escapeLike(upper)+"%",
				"%"+escapeLike(keyword)+"%",
			)
		} else {
			base = base.Where(
				"(c.display_code LIKE ? ESCAPE '\\' OR LOWER(b.source_name) LIKE LOWER(?) ESCAPE '\\')",
				"%"+escapeLike(upper)+"%",
				"%"+escapeLike(keyword)+"%",
			)
		}
	}

	var total int64
	if err := base.Count(&total).Error; err != nil {
		return nil, err
	}
	var rows []codeWithMetaRow
	if err := base.Select("c.*, b.source_name").
		Order("c.id DESC").
		Offset(int((current - 1) * size)).
		Limit(int(size)).
		Find(&rows).Error; err != nil {
		return nil, err
	}

	records := make([]*v1.PromoCode, 0, len(rows))
	for _, row := range rows {
		records = append(records, codeView(row.CodeRecord, row.SourceName, campaign))
	}
	return &v1.PromoCodeList{
		Records: records,
		Total:   decimal(total),
		Current: current,
		Size:    size,
	}, nil
}

// RevokePromoCode 将单个优惠码置为 REVOKED（幂等）。
func (s Service) RevokePromoCode(ctx context.Context, req *v1.RevokePromoCodeRequest) (*v1.PromoCode, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	codeID, err := domain.ID(req.GetCodeId())
	if err != nil {
		return nil, err
	}

	var updated CodeRecord
	var campaign CampaignRecord
	var sourceName string
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		var row CodeRecord
		if err := domain.Lock(tx.Live("promo_code").Where("id = ?", codeID)).Take(&row).Error; err != nil {
			return err
		}
		camp, err := loadLiveCampaign(tx, row.CampaignID, false)
		if err != nil {
			return err
		}
		var batch BatchRecord
		if err := tx.Live("promo_batch").Where("id = ?", row.BatchID).Take(&batch).Error; err != nil {
			return err
		}
		if row.CodeState != StateRevoked {
			now := s.now()
			if err := tx.Live("promo_code").Where("id = ?", row.ID).Updates(map[string]any{
				"code_state":  StateRevoked,
				"update_user": tx.Actor.UserID,
				"update_time": now,
			}).Error; err != nil {
				return err
			}
			row.CodeState = StateRevoked
			row.UpdateUser = snowflake.ID(tx.Actor.UserID)
			row.UpdateTime = now
		}
		updated = row
		campaign = camp
		sourceName = batch.SourceName
		return nil
	})
	if err != nil {
		return nil, err
	}
	return codeView(updated, sourceName, campaign), nil
}

// ExportPromoBatchCodes 导出指定批次的全部优惠码为带 UTF-8 BOM 与 CSV 公式注入转义的安全字节流。
func (s Service) ExportPromoBatchCodes(ctx context.Context, req *v1.ExportPromoBatchCodesRequest) (*v1.ExportPromoBatchCodesReply, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	batchID, err := domain.ID(req.GetBatchId())
	if err != nil {
		return nil, err
	}
	var batch BatchRecord
	if err := session.Live("promo_batch").Where("id = ?", batchID).Take(&batch).Error; err != nil {
		return nil, err
	}
	campaign, err := loadLiveCampaign(session, batch.CampaignID, false)
	if err != nil {
		return nil, err
	}
	var codes []CodeRecord
	if err := session.Live("promo_code").Where("batch_id = ?", batch.ID).Order("id ASC").Find(&codes).Error; err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	// 写入 UTF-8 BOM 保证 Excel 正确识别中文活动名。
	buf.Write([]byte{0xEF, 0xBB, 0xBF})
	w := csv.NewWriter(&buf)
	if err := w.Write([]string{
		"display_code",
		"campaign_name",
		"max_uses",
		"used_count",
		"reserved_count",
		"code_state",
		"effective_expires_at",
	}); err != nil {
		return nil, err
	}
	safeCampaignName := sanitizeCSVCell(campaign.Name)
	for _, c := range codes {
		effExpiry := effectiveExpiry(campaign.ValidTo, c.ExpiresAt)
		if err := w.Write([]string{
			sanitizeCSVCell(c.DisplayCode),
			safeCampaignName,
			strconv.FormatInt(int64(c.MaxUses), 10),
			strconv.FormatInt(int64(c.UsedCount), 10),
			strconv.FormatInt(int64(c.ReservedCount), 10),
			sanitizeCSVCell(c.CodeState),
			formatUTCTimestamp(effExpiry),
		}); err != nil {
			return nil, err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, err
	}

	return &v1.ExportPromoBatchCodesReply{
		Filename:    fmt.Sprintf("promo-batch-%s.csv", batch.ID.String()),
		ContentType: "text/csv; charset=utf-8",
		Content:     buf.Bytes(),
	}, nil
}

// sanitizeCSVCell 对以 =, +, -, @ 或控制前导符开头的值加单引号，防止表格软件公式注入。
func sanitizeCSVCell(v string) string {
	if v == "" {
		return ""
	}
	if v[0] == '\t' || v[0] == '\r' || v[0] == '\n' {
		return "'" + v
	}
	trimmed := strings.TrimLeft(v, " \t\r\n")
	if trimmed != "" {
		switch trimmed[0] {
		case '=', '+', '-', '@':
			return "'" + v
		}
	}
	return v
}

func batchView(row batchSummaryRow) *v1.PromoBatch {
	return &v1.PromoBatch{
		Id:               row.ID.String(),
		CampaignId:       row.CampaignID.String(),
		SourceName:       row.SourceName,
		CreateMode:       row.CreateMode,
		CodePrefix:       row.CodePrefix,
		CodeCount:        row.CodeCount,
		RequestId:        row.RequestID,
		BatchState:       row.BatchState,
		ActiveCodeCount:  row.ActiveCodeCount,
		RevokedCodeCount: row.RevokedCodeCount,
		CreatedAt:        formatUTCTimestamp(row.CreateTime),
		UpdatedAt:        formatUTCTimestamp(row.UpdateTime),
	}
}

func codeView(row CodeRecord, sourceName string, campaign CampaignRecord) *v1.PromoCode {
	out := &v1.PromoCode{
		Id:                    row.ID.String(),
		CampaignId:            row.CampaignID.String(),
		BatchId:               row.BatchID.String(),
		SourceName:            sourceName,
		DisplayCode:           row.DisplayCode,
		NormalizedCode:        row.NormalizedCode,
		MaxUses:               row.MaxUses,
		EffectivePerUserLimit: effectivePerUserLimit(campaign.PerUserLimit, row.PerUserLimit),
		ReservedCount:         row.ReservedCount,
		UsedCount:             row.UsedCount,
		LateCommittedCount:    row.LateCommittedCount,
		ExpiresAt:             formatOptionalTimestamp(row.ExpiresAt),
		EffectiveExpiresAt:    formatUTCTimestamp(effectiveExpiry(campaign.ValidTo, row.ExpiresAt)),
		CodeState:             row.CodeState,
		CreatedAt:             formatUTCTimestamp(row.CreateTime),
		UpdatedAt:             formatUTCTimestamp(row.UpdateTime),
	}
	if row.PerUserLimit != nil {
		v := *row.PerUserLimit
		out.PerUserLimit = &v
	}
	return out
}
