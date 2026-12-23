package notification

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	maxIdempotencyKeyRunes = 128
	maxSourceServiceRunes  = 64
	maxGroupKeyRunes       = 128
)

// StoredAudience 描述持久化于 blade_notif_event_record.audience_json 的受众载荷。
type StoredAudience struct {
	UserIDs      []int64 `json:"user_ids,omitempty"`
	RoleIDs      []int64 `json:"role_ids,omitempty"`
	Permission   string  `json:"permission,omitempty"`
	DeptIDs      []int64 `json:"dept_ids,omitempty"`
	TenantAll    bool    `json:"tenant_all,omitempty"`
	ActionURL    string  `json:"action_url,omitempty"`
	ActionStatus string  `json:"action_status,omitempty"`
	GroupKey     string  `json:"group_key,omitempty"`
}

func resolveMachineTenant(ctx context.Context, reqTenantID string) (string, error) {
	ctxTenant, hasCtxTenant := tenant.ExplicitFromTenant(ctx)
	cleanReq := strings.TrimSpace(reqTenantID)
	if hasCtxTenant && cleanReq != "" && ctxTenant != cleanReq {
		return "", status.Error(codes.PermissionDenied, i18n.Text(ctx, "租户标识不匹配", "Tenant mismatch"))
	}
	if cleanReq != "" {
		return cleanReq, nil
	}
	if hasCtxTenant {
		return ctxTenant, nil
	}
	return "", status.Error(codes.InvalidArgument, "tenant_id is required")
}

func validateAudience(aud *notificationv1.NotificationAudience) (StoredAudience, bool) {
	if aud == nil {
		return StoredAudience{}, false
	}
	userIDs := dedupSortPositive(aud.UserIds)
	roleIDs := dedupSortPositive(aud.RoleIds)
	deptIDs := dedupSortPositive(aud.DeptIds)
	perm := strings.TrimSpace(aud.Permission)
	if len(userIDs) == 0 && len(roleIDs) == 0 && len(deptIDs) == 0 && perm == "" && !aud.TenantAll {
		return StoredAudience{}, false
	}
	return StoredAudience{
		UserIDs:    userIDs,
		RoleIDs:    roleIDs,
		Permission: perm,
		DeptIDs:    deptIDs,
		TenantAll:  aud.TenantAll,
	}, true
}

func dedupSortPositive(in []int64) []int64 {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[int64]struct{}, len(in))
	out := make([]int64, 0, len(in))
	for _, v := range in {
		if v <= 0 {
			continue
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	slices.Sort(out)
	return out
}

func computePayloadDigest(
	tenantID, eventCode, bizType string,
	bizID int64,
	priority string,
	aud StoredAudience,
	vars map[string]string,
	localeHint string,
) string {
	canon := struct {
		TenantID   string            `json:"tenant_id"`
		EventCode  string            `json:"event_code"`
		BizType    string            `json:"biz_type"`
		BizID      int64             `json:"biz_id"`
		Priority   string            `json:"priority"`
		Audience   StoredAudience    `json:"audience"`
		Vars       map[string]string `json:"vars"`
		LocaleHint string            `json:"locale_hint"`
	}{
		TenantID:   tenantID,
		EventCode:  eventCode,
		BizType:    bizType,
		BizID:      bizID,
		Priority:   priority,
		Audience:   aud,
		Vars:       vars,
		LocaleHint: localeHint,
	}
	raw, _ := json.Marshal(canon)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// DispatchEvent 内部机器接口：强幂等接入统一通知事件，事务内落库并通过 River 入队异步投递。
func (s *NotificationServer) DispatchEvent(
	ctx context.Context,
	req *notificationv1.DispatchEventRequest,
) (*notificationv1.DispatchEventResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifEventUnsupported))
	}

	tenantID, err := resolveMachineTenant(ctx, req.TenantId)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	idempotencyKey := strings.TrimSpace(req.IdempotencyKey)
	if idempotencyKey == "" || utf8.RuneCountInString(idempotencyKey) > maxIdempotencyKeyRunes {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is invalid")
	}

	eventCode := strings.TrimSpace(req.EventCode)
	def, ok := LookupEvent(eventCode)
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifEventUnsupported))
	}

	storedAud, audOK := validateAudience(req.Audience)
	if !audOK {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifAudienceEmpty))
	}

	vars := make(map[string]string, len(req.Vars))
	for k, v := range req.Vars {
		if !def.AllowsVar(k) {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.NotifTemplateInvalid, "存在未授权事件变量: "+k))
		}
		vars[k] = v
	}

	priority := strings.ToUpper(strings.TrimSpace(req.Priority))
	if priority == "" {
		priority = def.DefaultPriority
	} else if priority != PriorityP0 && priority != PriorityP1 && priority != PriorityP2 {
		return nil, status.Error(codes.InvalidArgument, "priority must be P0, P1 or P2")
	}
	localeHint := strings.TrimSpace(req.LocaleHint)
	if localeHint != "" && !IsValidLocale(localeHint) {
		localeHint = LocaleZhCN
	}

	actionStatus := strings.ToUpper(strings.TrimSpace(req.ActionStatus))
	if actionStatus != "" && actionStatus != model.InboxActionStatusOpen && actionStatus != model.InboxActionStatusInfo {
		return nil, status.Error(codes.InvalidArgument, "action_status must be OPEN or INFO")
	}
	storedAud.ActionURL = SanitizeActionURL(req.ActionUrl)
	storedAud.ActionStatus = actionStatus
	storedAud.GroupKey = truncateStr(strings.TrimSpace(req.GroupKey), maxGroupKeyRunes)

	bizType := strings.TrimSpace(req.BizType)
	sourceService := truncateStr(strings.TrimSpace(req.SourceService), maxSourceServiceRunes)
	digest := computePayloadDigest(tenantID, eventCode, bizType, req.BizId, priority, storedAud, vars, localeHint)

	audBytes, _ := json.Marshal(storedAud)
	varsBytes, _ := json.Marshal(vars)
	now := time.Now().UTC().Truncate(time.Millisecond)
	traceID := trace.TraceIDFromContext(ctx)

	var record model.NotifEventRecord
	var duplicate bool
	errRaceDuplicateKey := errors.New("notif event idempotency race duplicate")

	txErr := s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		var existing model.NotifEventRecord
		findErr := tx.Where("tenant_id = ? AND idempotency_key = ? AND is_deleted = 0", tenantID, idempotencyKey).First(&existing).Error
		if findErr == nil {
			if existing.PayloadDigest != digest {
				return xerr.NewCode(xerr.NotifIdempotencyConflict)
			}
			record = existing
			duplicate = true
			return nil
		}
		if !errors.Is(findErr, gorm.ErrRecordNotFound) {
			return findErr
		}

		record = model.NotifEventRecord{
			ID:             snowflake.NextID(),
			IdempotencyKey: idempotencyKey,
			EventCode:      eventCode,
			SourceService:  sourceService,
			BizType:        bizType,
			BizID:          snowflake.ID(req.BizId),
			Priority:       priority,
			AudienceJSON:   string(audBytes),
			VarsJSON:       string(varsBytes),
			LocaleHint:     localeHint,
			DispatchState:  model.NotifDispatchAccepted,
			TraceID:        traceID,
			PayloadDigest:  digest,
			TenantID:       tenantID,
			CreateUser:     0,
			CreateDept:     0,
			CreateTime:     now,
			UpdateUser:     0,
			UpdateTime:     now,
			Status:         1,
			IsDeleted:      0,
		}
		if err := tx.Create(&record).Error; err != nil {
			if database.ClassifyError(err) == database.ErrorDuplicateKey {
				// 必须让外层事务回滚后再用主库连接回查，避免 PostgreSQL 在已中止事务内触发 SQLSTATE 25P02。
				return errRaceDuplicateKey
			}
			return err
		}

		if s.EnqueueRealtime != nil && def.HasChannel(ChannelInbox) {
			if err := s.EnqueueRealtime(dbCtx, tx, record.ID.Int64(), tenantID); err != nil {
				return err
			}
		}
		if s.EnqueueEmail != nil && def.HasChannel(ChannelEmail) {
			if err := s.EnqueueEmail(dbCtx, tx, record.ID.Int64(), tenantID); err != nil {
				return err
			}
		}
		if s.EnqueueWebhook != nil && def.HasChannel(ChannelWebhook) {
			if err := s.EnqueueWebhook(dbCtx, tx, record.ID.Int64(), tenantID); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(txErr, errRaceDuplicateKey) {
		var raceExisting model.NotifEventRecord
		reErr := s.svcCtx.DB.WithContext(dbCtx).
			Where("tenant_id = ? AND idempotency_key = ? AND is_deleted = 0", tenantID, idempotencyKey).
			First(&raceExisting).Error
		if reErr == nil {
			if raceExisting.PayloadDigest != digest {
				return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifIdempotencyConflict))
			}
			record = raceExisting
			duplicate = true
			txErr = nil
		} else {
			txErr = reErr
		}
	}
	if txErr != nil {
		metrics.RecordNotifEvent(eventCode, metrics.NotifEventResultFailed)
		if _, ok := txErr.(*xerr.CodeError); ok {
			return nil, xerr.ToGrpcError(txErr)
		}
		logger.Component("desk.notif").Error(dbCtx, "dispatch notification event failed",
			logger.Event("desk.notif.dispatch.failed"),
			logger.String("event_code", eventCode),
			logger.Err(txErr),
		)
		return nil, status.Error(codes.Internal, "dispatch notification event failed")
	}
	if duplicate {
		metrics.RecordNotifEvent(eventCode, metrics.NotifEventResultDuplicate)
	} else {
		metrics.RecordNotifEvent(eventCode, metrics.NotifEventResultAccepted)
	}

	// 非 PG 或未装配 River 入队器时的轻量同步回退执行（确保单测与离线环境立即可观测）。
	if !duplicate && s.EnqueueRealtime == nil && def.HasChannel(ChannelInbox) {
		if err := s.ProcessRealtimeEvent(dbCtx, record.ID.Int64(), tenantID); err != nil {
			logger.Component("desk.notif").Error(dbCtx, "inline realtime dispatch failed",
				logger.Event("desk.notif.realtime.inline_failed"),
				logger.Int64("event_record_id", record.ID.Int64()),
				logger.Err(err),
			)
		} else {
			_ = s.svcCtx.DB.WithContext(dbCtx).
				Model(&model.NotifEventRecord{}).
				Select("dispatch_state").
				Where("id = ? AND tenant_id = ?", record.ID, tenantID).
				Scan(&record.DispatchState).Error
		}
	}

	return &notificationv1.DispatchEventResponse{
		EventRecordId: record.ID.Int64(),
		Duplicate:     duplicate,
		DispatchState: record.DispatchState,
	}, nil
}

func truncateStr(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}
