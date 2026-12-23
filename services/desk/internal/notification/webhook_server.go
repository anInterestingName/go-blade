package notification

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification/webhook"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	webhookMaskedPlaceholder = "******"
	maxWebhookNameRunes      = 128
	maxWebhookSummaryRunes   = 500
)

func isKeepExistingSecret(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	return trimmed == "" || trimmed == webhookMaskedPlaceholder
}

func (s *NotificationServer) webhookSSRFOpts() httputil.RemoteEndpointOptions {
	opts := s.WebhookSSRFOption
	if opts.EndpointName == "" {
		opts.EndpointName = "Webhook 地址"
	}
	return opts
}

func normalizeWebhookEventCodes(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, code := range raw {
		trimmed := strings.TrimSpace(code)
		if trimmed == "" {
			continue
		}
		if _, ok := LookupEvent(trimmed); !ok {
			return nil, xerr.NewCode(xerr.NotifEventUnsupported)
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	slices.Sort(out)
	return out, nil
}

// ListWebhookChannels 查询当前租户脱敏后的 Webhook / IM 机器人通道列表。
func (s *NotificationServer) ListWebhookChannels(
	ctx context.Context,
	req *notificationv1.ListWebhookChannelsRequest,
) (*notificationv1.ListWebhookChannelsResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, claims.TenantID)

	query := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.NotifWebhookChannel{}).
		Where("tenant_id = ? AND is_deleted = 0", claims.TenantID)
	if req != nil {
		if drv := strings.ToUpper(strings.TrimSpace(req.Driver)); drv != "" {
			query = query.Where("driver = ?", drv)
		}
		if req.Status > 0 {
			query = query.Where("status = ?", req.Status)
		}
	}

	var rows []model.NotifWebhookChannel
	if err := query.Order("id desc").Find(&rows).Error; err != nil {
		logger.Component("desk.webhook").Error(dbCtx, "list webhook channels failed",
			logger.Event("desk.webhook.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list webhook channels failed")
	}

	records := make([]*notificationv1.WebhookChannel, 0, len(rows))
	for _, row := range rows {
		records = append(records, toProtoWebhookChannel(row))
	}
	return &notificationv1.ListWebhookChannelsResponse{Records: records}, nil
}

// SaveWebhookChannel 新增或更新租户 Webhook 通道（敏感字段只写不回显、AES-256-GCM 加密、保存即做 SSRF 校验）。
func (s *NotificationServer) SaveWebhookChannel(
	ctx context.Context,
	req *notificationv1.SaveWebhookChannelRequest,
) (*notificationv1.WebhookChannel, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
	}
	name := strings.TrimSpace(req.Name)
	if name == "" || utf8.RuneCountInString(name) > maxWebhookNameRunes {
		return nil, status.Error(codes.InvalidArgument, "name is invalid")
	}
	driver := strings.ToUpper(strings.TrimSpace(req.Driver))
	if !model.IsValidWebhookDriver(driver) {
		return nil, status.Error(codes.InvalidArgument, "unsupported webhook driver")
	}
	eventCodes, evErr := normalizeWebhookEventCodes(req.EventCodes)
	if evErr != nil {
		return nil, xerr.ToGrpcError(evErr)
	}
	eventCodesBytes, _ := json.Marshal(eventCodes)

	chStatus := int16(req.Status)
	if chStatus == 0 {
		chStatus = 1
	}
	if chStatus != 1 && chStatus != 2 {
		return nil, status.Error(codes.InvalidArgument, "status must be 1 or 2")
	}

	dbCtx := tenant.WithTenant(ctx, claims.TenantID)
	now := time.Now().UTC().Truncate(time.Millisecond)
	ssrfOpts := s.webhookSSRFOpts()

	// 新增路径
	if req.Id <= 0 {
		if !s.WebhookKeyring.Ready() {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookKeyringUnavailable))
		}
		endpointURL := strings.TrimSpace(req.EndpointUrl)
		if err := webhook.ValidateEndpointURL(dbCtx, endpointURL, ssrfOpts); err != nil {
			return nil, xerr.ToGrpcError(err)
		}
		customHeadersRaw := strings.TrimSpace(req.CustomHeaders)
		if customHeadersRaw != "" {
			if _, err := webhook.ParseCustomHeaders(customHeadersRaw); err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
		}

		channelID := snowflake.NextID()
		keyID, urlEnc, sealErr := s.WebhookKeyring.Seal(claims.TenantID, channelID, "endpoint_url", endpointURL)
		if sealErr != nil {
			return nil, xerr.ToGrpcError(sealErr)
		}
		var secretEnc, headersEnc []byte
		if !isKeepExistingSecret(req.SigningSecret) {
			if _, secretEnc, sealErr = s.WebhookKeyring.Seal(claims.TenantID, channelID, "signing_secret", strings.TrimSpace(req.SigningSecret)); sealErr != nil {
				return nil, xerr.ToGrpcError(sealErr)
			}
		}
		if !isKeepExistingSecret(req.CustomHeaders) {
			if _, headersEnc, sealErr = s.WebhookKeyring.Seal(claims.TenantID, channelID, "custom_headers", customHeadersRaw); sealErr != nil {
				return nil, xerr.ToGrpcError(sealErr)
			}
		}

		row := model.NotifWebhookChannel{
			ID:                 channelID,
			Name:               name,
			Driver:             driver,
			EndpointURLEnc:     urlEnc,
			EndpointHostMasked: webhook.MaskEndpointHost(endpointURL),
			SigningSecretEnc:   secretEnc,
			CustomHeadersEnc:   headersEnc,
			KeyID:              keyID,
			EventCodesJSON:     string(eventCodesBytes),
			LockVersion:        1,
			TenantID:           claims.TenantID,
			CreateUser:         snowflake.ID(claims.UserID),
			CreateDept:         snowflake.ID(claims.DeptID),
			CreateTime:         now,
			UpdateUser:         snowflake.ID(claims.UserID),
			UpdateTime:         now,
			Status:             chStatus,
			IsDeleted:          0,
		}
		if err := s.svcCtx.DB.WithContext(dbCtx).Create(&row).Error; err != nil {
			if database.ClassifyError(err) == database.ErrorDuplicateKey {
				return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookConflict))
			}
			logger.Component("desk.webhook").Error(dbCtx, "create webhook channel failed",
				logger.Event("desk.webhook.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create webhook channel failed")
		}
		return toProtoWebhookChannel(row), nil
	}

	// 编辑路径
	var existing model.NotifWebhookChannel
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", req.Id, claims.TenantID).
		First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookNotFound))
		}
		return nil, status.Error(codes.Internal, "query webhook channel failed")
	}
	if req.LockVersion != existing.LockVersion {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookConflict))
	}

	updateURL := !isKeepExistingSecret(req.EndpointUrl)
	updateSecret := !isKeepExistingSecret(req.SigningSecret)
	updateHeaders := !isKeepExistingSecret(req.CustomHeaders)
	if (updateURL || updateSecret || updateHeaders) && !s.WebhookKeyring.Ready() {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookKeyringUnavailable))
	}

	updates := map[string]any{
		"name":             name,
		"driver":           driver,
		"event_codes_json": string(eventCodesBytes),
		"status":           chStatus,
		"lock_version":     existing.LockVersion + 1,
		"update_user":      snowflake.ID(claims.UserID),
		"update_time":      now,
	}

	// 若主密钥轮换且有任一敏感字段更新，统一用新密钥重加密保持单行 key_id 一致。
	activeKey := existing.KeyID
	if (updateURL || updateSecret || updateHeaders) && s.WebhookKeyring.Ready() {
		activeKey = s.WebhookKeyring.ActiveKeyID()
	}
	if activeKey != existing.KeyID {
		updates["key_id"] = activeKey
		if !updateURL && len(existing.EndpointURLEnc) > 0 {
			plain, openErr := s.WebhookKeyring.Open(claims.TenantID, existing.ID, "endpoint_url", existing.KeyID, existing.EndpointURLEnc)
			if openErr != nil {
				return nil, xerr.ToGrpcError(openErr)
			}
			_, reEnc, sealErr := s.WebhookKeyring.Seal(claims.TenantID, existing.ID, "endpoint_url", string(plain))
			webhook.ClearBytes(plain)
			if sealErr != nil {
				return nil, xerr.ToGrpcError(sealErr)
			}
			updates["endpoint_url_enc"] = reEnc
			existing.EndpointURLEnc = reEnc
		}
		if !updateSecret && len(existing.SigningSecretEnc) > 0 {
			plain, openErr := s.WebhookKeyring.Open(claims.TenantID, existing.ID, "signing_secret", existing.KeyID, existing.SigningSecretEnc)
			if openErr != nil {
				return nil, xerr.ToGrpcError(openErr)
			}
			_, reEnc, sealErr := s.WebhookKeyring.Seal(claims.TenantID, existing.ID, "signing_secret", string(plain))
			webhook.ClearBytes(plain)
			if sealErr != nil {
				return nil, xerr.ToGrpcError(sealErr)
			}
			updates["signing_secret_enc"] = reEnc
			existing.SigningSecretEnc = reEnc
		}
		if !updateHeaders && len(existing.CustomHeadersEnc) > 0 {
			plain, openErr := s.WebhookKeyring.Open(claims.TenantID, existing.ID, "custom_headers", existing.KeyID, existing.CustomHeadersEnc)
			if openErr != nil {
				return nil, xerr.ToGrpcError(openErr)
			}
			_, reEnc, sealErr := s.WebhookKeyring.Seal(claims.TenantID, existing.ID, "custom_headers", string(plain))
			webhook.ClearBytes(plain)
			if sealErr != nil {
				return nil, xerr.ToGrpcError(sealErr)
			}
			updates["custom_headers_enc"] = reEnc
			existing.CustomHeadersEnc = reEnc
		}
	}

	if updateURL {
		endpointURL := strings.TrimSpace(req.EndpointUrl)
		if err := webhook.ValidateEndpointURL(dbCtx, endpointURL, ssrfOpts); err != nil {
			return nil, xerr.ToGrpcError(err)
		}
		_, urlEnc, sealErr := s.WebhookKeyring.Seal(claims.TenantID, existing.ID, "endpoint_url", endpointURL)
		if sealErr != nil {
			return nil, xerr.ToGrpcError(sealErr)
		}
		updates["endpoint_url_enc"] = urlEnc
		updates["endpoint_host_masked"] = webhook.MaskEndpointHost(endpointURL)
		existing.EndpointURLEnc = urlEnc
		existing.EndpointHostMasked = webhook.MaskEndpointHost(endpointURL)
	}
	if updateSecret {
		_, secretEnc, sealErr := s.WebhookKeyring.Seal(claims.TenantID, existing.ID, "signing_secret", strings.TrimSpace(req.SigningSecret))
		if sealErr != nil {
			return nil, xerr.ToGrpcError(sealErr)
		}
		updates["signing_secret_enc"] = secretEnc
		existing.SigningSecretEnc = secretEnc
	}
	if updateHeaders {
		customHeadersRaw := strings.TrimSpace(req.CustomHeaders)
		if _, err := webhook.ParseCustomHeaders(customHeadersRaw); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		_, headersEnc, sealErr := s.WebhookKeyring.Seal(claims.TenantID, existing.ID, "custom_headers", customHeadersRaw)
		if sealErr != nil {
			return nil, xerr.ToGrpcError(sealErr)
		}
		updates["custom_headers_enc"] = headersEnc
		existing.CustomHeadersEnc = headersEnc
	}

	res := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.NotifWebhookChannel{}).
		Where("id = ? AND tenant_id = ? AND lock_version = ? AND is_deleted = 0",
			existing.ID, claims.TenantID, existing.LockVersion).
		Updates(updates)
	if res.Error != nil {
		if database.ClassifyError(res.Error) == database.ErrorDuplicateKey {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookConflict))
		}
		return nil, status.Error(codes.Internal, "update webhook channel failed")
	}
	if res.RowsAffected == 0 {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookConflict))
	}

	existing.Name = name
	existing.Driver = driver
	existing.KeyID = activeKey
	existing.EventCodesJSON = string(eventCodesBytes)
	existing.Status = chStatus
	existing.LockVersion++
	existing.UpdateTime = now
	return toProtoWebhookChannel(existing), nil
}

// DeleteWebhookChannel 逻辑删除指定 Webhook 通道。
func (s *NotificationServer) DeleteWebhookChannel(
	ctx context.Context,
	req *notificationv1.DeleteWebhookChannelRequest,
) (*notificationv1.DeleteWebhookChannelResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.Id <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id must be greater than 0")
	}
	dbCtx := tenant.WithTenant(ctx, claims.TenantID)

	var existing model.NotifWebhookChannel
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", req.Id, claims.TenantID).
		First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookNotFound))
		}
		return nil, status.Error(codes.Internal, "query webhook channel failed")
	}
	if req.LockVersion > 0 && req.LockVersion != existing.LockVersion {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookConflict))
	}
	expectedVer := existing.LockVersion
	if req.LockVersion > 0 {
		expectedVer = req.LockVersion
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	res := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.NotifWebhookChannel{}).
		Where("id = ? AND tenant_id = ? AND lock_version = ? AND is_deleted = 0", existing.ID, claims.TenantID, expectedVer).
		Updates(map[string]any{
			"is_deleted":  1,
			"update_user": snowflake.ID(claims.UserID),
			"update_time": now,
		})
	if res.Error != nil {
		return nil, status.Error(codes.Internal, "delete webhook channel failed")
	}
	if res.RowsAffected == 0 {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookConflict))
	}
	return &notificationv1.DeleteWebhookChannelResponse{
		Id:      existing.ID.Int64(),
		Deleted: true,
	}, nil
}

// TestWebhookChannel 在事务外执行 Webhook 连通性诊断并回写脱敏测试状态。
func (s *NotificationServer) TestWebhookChannel(
	ctx context.Context,
	req *notificationv1.TestWebhookChannelRequest,
) (*notificationv1.TestWebhookChannelResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.Id <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id must be greater than 0")
	}
	dbCtx := tenant.WithTenant(ctx, claims.TenantID)

	var ch model.NotifWebhookChannel
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", req.Id, claims.TenantID).
		First(&ch).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifWebhookNotFound))
		}
		return nil, status.Error(codes.Internal, "query webhook channel failed")
	}

	endpointURL, secret, headers, decErr := s.decryptWebhookChannel(ch)
	if decErr != nil {
		return nil, xerr.ToGrpcError(decErr)
	}
	defer webhook.ClearBytes(endpointURL)
	defer webhook.ClearBytes(secret)

	now := time.Now().UTC().Truncate(time.Millisecond)
	receipt, sendErr := webhook.Send(
		dbCtx,
		s.WebhookHTTPClient,
		s.webhookSSRFOpts(),
		ch.Driver,
		string(endpointURL),
		secret,
		headers,
		webhook.Message{
			EventCode: "system.webhook.test",
			Title:     "Webhook 连通性测试",
			Body:      "这是一条来自 go-blade 统一通知中台的连通性测试消息。",
			Timestamp: now,
		},
	)

	ok := sendErr == nil
	summary := truncateStr(receipt.Summary, maxWebhookSummaryRunes)
	if sendErr != nil {
		var ce *xerr.CodeError
		if errors.As(sendErr, &ce) {
			summary = truncateStr(ce.GetMsg(), maxWebhookSummaryRunes)
		}
	}

	_ = s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.NotifWebhookChannel{}).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", ch.ID, claims.TenantID).
		Updates(map[string]any{
			"last_tested_at":    now,
			"last_test_ok":      ok,
			"last_test_summary": summary,
			"update_user":       snowflake.ID(claims.UserID),
			"update_time":       now,
		}).Error

	if sendErr != nil {
		return nil, xerr.ToGrpcError(sendErr)
	}

	return &notificationv1.TestWebhookChannelResponse{
		Ok:        true,
		LatencyMs: receipt.LatencyMs,
		Summary:   summary,
		TestedAt:  now.Format(time.RFC3339),
	}, nil
}

func (s *NotificationServer) decryptWebhookChannel(ch model.NotifWebhookChannel) (endpointURL []byte, secret []byte, headers map[string]string, err error) {
	if s.WebhookKeyring == nil {
		return nil, nil, nil, xerr.NewCode(xerr.NotifWebhookKeyringUnavailable)
	}
	endpointURL, err = s.WebhookKeyring.Open(ch.TenantID, ch.ID, "endpoint_url", ch.KeyID, ch.EndpointURLEnc)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(ch.SigningSecretEnc) > 0 {
		secret, err = s.WebhookKeyring.Open(ch.TenantID, ch.ID, "signing_secret", ch.KeyID, ch.SigningSecretEnc)
		if err != nil {
			webhook.ClearBytes(endpointURL)
			return nil, nil, nil, err
		}
	}
	if len(ch.CustomHeadersEnc) > 0 {
		rawHeaders, hErr := s.WebhookKeyring.Open(ch.TenantID, ch.ID, "custom_headers", ch.KeyID, ch.CustomHeadersEnc)
		if hErr != nil {
			webhook.ClearBytes(endpointURL)
			webhook.ClearBytes(secret)
			return nil, nil, nil, hErr
		}
		parsed, pErr := webhook.ParseCustomHeaders(string(rawHeaders))
		webhook.ClearBytes(rawHeaders)
		if pErr != nil {
			webhook.ClearBytes(endpointURL)
			webhook.ClearBytes(secret)
			return nil, nil, nil, xerr.NewCode(xerr.NotifWebhookKeyringUnavailable)
		}
		headers = parsed
	}
	return endpointURL, secret, headers, nil
}

func toProtoWebhookChannel(row model.NotifWebhookChannel) *notificationv1.WebhookChannel {
	var eventCodes []string
	if row.EventCodesJSON != "" {
		_ = json.Unmarshal([]byte(row.EventCodesJSON), &eventCodes)
	}
	out := &notificationv1.WebhookChannel{
		Id:                      row.ID.Int64(),
		Name:                    row.Name,
		Driver:                  row.Driver,
		EndpointHostMasked:      row.EndpointHostMasked,
		SecretConfigured:        len(row.SigningSecretEnc) > 0,
		CustomHeadersConfigured: len(row.CustomHeadersEnc) > 0,
		EventCodes:              eventCodes,
		Status:                  int32(row.Status),
		LastTestOk:              row.LastTestOK,
		LastTestSummary:         row.LastTestSummary,
		LockVersion:             row.LockVersion,
	}
	if row.LastTestedAt != nil && !row.LastTestedAt.IsZero() {
		out.LastTestedAt = row.LastTestedAt.UTC().Format(time.RFC3339)
	}
	if !row.UpdateTime.IsZero() {
		out.UpdateTime = row.UpdateTime.UTC().Format(time.RFC3339)
	}
	return out
}
