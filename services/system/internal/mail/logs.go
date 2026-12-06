package mail

import (
	"context"
	"strings"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/database"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
)

const (
	defaultDeliveryLogPageSize = 20
	maxDeliveryLogPageSize     = 200
)

// ListDeliveryLogs 按当前租户严格隔离分页查询脱敏邮件投递日志，支持场景、发送状态、脱敏收件人关键字与时间范围过滤。
func (s *Service) ListDeliveryLogs(ctx context.Context, tenantID string, req *mailv1.ListMailDeliveryLogsRequest) (*mailv1.ListMailDeliveryLogsResponse, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}
	if req == nil {
		req = &mailv1.ListMailDeliveryLogsRequest{}
	}

	pageCurrent, pageSize := database.NormalizePage(
		int64(req.GetCurrent()),
		int64(req.GetSize()),
		defaultDeliveryLogPageSize,
		maxDeliveryLogPageSize,
	)

	sendStatus := strings.TrimSpace(req.GetSendStatus())
	if sendStatus != "" && sendStatus != pkgmail.SendStatusSent && sendStatus != pkgmail.SendStatusFailed {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "无效的发送状态过滤条件，仅支持 SENT 或 FAILED")
	}

	var startAt, endAt *time.Time
	if raw := strings.TrimSpace(req.GetStartTime()); raw != "" {
		parsed, err := parseMailLogFilterTime(raw, false)
		if err != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "开始时间格式无效，请使用 RFC3339 或 YYYY-MM-DD HH:mm:ss")
		}
		startAt = &parsed
	}
	if raw := strings.TrimSpace(req.GetEndTime()); raw != "" {
		parsed, err := parseMailLogFilterTime(raw, true)
		if err != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "结束时间格式无效，请使用 RFC3339 或 YYYY-MM-DD HH:mm:ss")
		}
		endAt = &parsed
	}

	q := s.db.WithContext(mailDBCtx(ctx, tid)).
		Model(&DeliveryLogModel{}).
		Where("tenant_id = ?", tid)

	if sceneCode := strings.TrimSpace(req.GetSceneCode()); sceneCode != "" {
		q = q.Where("scene_code = ?", sceneCode)
	}
	if sendStatus != "" {
		q = q.Where("send_status = ?", sendStatus)
	}
	if kw := strings.TrimSpace(req.GetRecipientKeyword()); kw != "" {
		pattern := "%" + escapeLikePattern(strings.ToLower(kw)) + "%"
		q = q.Where(`LOWER(recipient_masked) LIKE ? ESCAPE '\'`, pattern)
	}
	if startAt != nil {
		q = q.Where("create_time >= ?", *startAt)
	}
	if endAt != nil {
		q = q.Where("create_time <= ?", *endAt)
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, xerr.NewCode(xerr.MailUnavailable)
	}

	var rows []DeliveryLogModel
	if total > 0 {
		offset := int((pageCurrent - 1) * pageSize)
		if err := q.Order("create_time DESC, id DESC").
			Limit(int(pageSize)).
			Offset(offset).
			Find(&rows).Error; err != nil {
			return nil, xerr.NewCode(xerr.MailUnavailable)
		}
	}

	records := make([]*mailv1.MailDeliveryLog, 0, len(rows))
	for _, row := range rows {
		records = append(records, deliveryLogModelToProto(row))
	}

	return &mailv1.ListMailDeliveryLogsResponse{
		Records: records,
		Total:   total,
		Current: int32(pageCurrent),
		Size:    int32(pageSize),
	}, nil
}

func deliveryLogModelToProto(row DeliveryLogModel) *mailv1.MailDeliveryLog {
	return &mailv1.MailDeliveryLog{
		Id:                row.ID.Int64(),
		ChannelId:         row.ChannelID.Int64(),
		ChannelName:       row.ChannelName,
		Provider:          row.Provider,
		SceneCode:         row.SceneCode,
		Locale:            row.Locale,
		Format:            row.Format,
		RecipientMasked:   row.RecipientMasked,
		SubjectPreview:    row.SubjectPreview,
		SendStatus:        row.SendStatus,
		ErrorStage:        row.ErrorStage,
		ErrorCode:         row.ErrorCode,
		ErrorMessage:      row.ErrorMessage,
		ProviderMessageId: row.ProviderMessageID,
		LatencyMs:         row.LatencyMs,
		TraceId:           row.TraceID,
		TenantId:          row.TenantID,
		CreateTime:        formatRFC3339(row.CreateTime),
	}
}

func parseMailLogFilterTime(raw string, endOfDay bool) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC(), nil
		}
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05"} {
		if t, err := time.ParseInLocation(layout, raw, time.UTC); err == nil {
			return t.UTC(), nil
		}
	}
	if t, err := time.ParseInLocation("2006-01-02", raw, time.UTC); err == nil {
		if endOfDay {
			return t.Add(24*time.Hour - time.Millisecond).UTC(), nil
		}
		return t.UTC(), nil
	}
	return time.Time{}, xerr.NewCodeError(xerr.RequestParamError, "时间格式无效")
}

func escapeLikePattern(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}
