package mail

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"gorm.io/gorm"
)

// ListChannels 返回当前租户下全部未删除发信通道的脱敏视图（绝不查询或回显凭据密文/明文）。
func (s *Service) ListChannels(ctx context.Context, tenantID, providerFilter string) ([]*mailv1.MailChannel, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	provider := strings.TrimSpace(providerFilter)
	if provider != "" && provider != pkgmail.ProviderSMTP && provider != pkgmail.ProviderResendAPI {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "不支持的邮件驱动过滤条件")
	}

	var rows []ChannelModel
	q := s.db.WithContext(mailDBCtx(ctx, tid)).
		Where("tenant_id = ? AND is_deleted = 0", tid)
	if provider != "" {
		q = q.Where("provider = ?", provider)
	}
	if err := q.Order("is_active DESC, id DESC").Find(&rows).Error; err != nil {
		return nil, xerr.NewCode(xerr.MailUnavailable)
	}

	records := make([]*mailv1.MailChannel, 0, len(rows))
	for _, row := range rows {
		records = append(records, channelModelToProto(row))
	}
	return records, nil
}

// SaveChannel 新增或编辑当前租户的发信通道并在同一事务内以版本化 AAD 加密写入凭据。
// 新增必须提供有效凭据（48405）；编辑留空或传 "******" 保留既有密文与版本不变；始终执行 SSRF 与头部注入校验。
func (s *Service) SaveChannel(ctx context.Context, tenantID string, req *mailv1.SaveMailChannelRequest) (*mailv1.MailChannel, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "通道保存请求不能为空")
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	norm, replaceSecret, err := normalizeAndValidateChannelRequest(ctx, req, s.DialOptions())
	if err != nil {
		return nil, err
	}
	isCreate := req.GetId() == 0
	if (isCreate || replaceSecret) && !s.KeyringReady() {
		return nil, xerr.NewCode(xerr.MailKeyringUnavailable)
	}

	userID, deptID, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	var saved ChannelModel
	err = s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		if isCreate {
			var dupCount int64
			if err := tx.Model(&ChannelModel{}).
				Where("tenant_id = ? AND name = ? AND is_deleted = 0", tid, norm.name).
				Count(&dupCount).Error; err != nil {
				return xerr.NewCode(xerr.MailUnavailable)
			}
			if dupCount > 0 {
				return xerr.NewCodeError(xerr.MailChannelConflict, "同租户下已存在同名邮件通道")
			}

			channelID := snowflake.NextID()
			const initialCredVersion int64 = 1
			keyID, ciphertext, sealErr := s.keyring.Seal(tid, channelID, norm.provider, initialCredVersion, req.GetSecret())
			if sealErr != nil {
				return sealErr
			}

			row := ChannelModel{
				ID:                channelID,
				Name:              norm.name,
				Provider:          norm.provider,
				Preset:            norm.preset,
				Host:              norm.host,
				Port:              norm.port,
				SecurityMode:      norm.securityMode,
				Username:          norm.username,
				FromAddress:       norm.fromAddress,
				FromName:          norm.fromName,
				ReplyTo:           norm.replyTo,
				Remark:            norm.remark,
				IsActive:          false,
				CredentialVersion: initialCredVersion,
				Revision:          1,
				TenantID:          tid,
				CreateUser:        userID,
				CreateDept:        deptID,
				CreateTime:        now,
				UpdateUser:        userID,
				UpdateTime:        now,
				Status:            1,
				IsDeleted:         0,
			}
			if err := tx.Create(&row).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.NewCodeError(xerr.MailChannelConflict, "同租户下已存在同名邮件通道")
				}
				return xerr.NewCode(xerr.MailUnavailable)
			}

			cred := CredentialModel{
				ID:         snowflake.NextID(),
				ChannelID:  channelID,
				Provider:   norm.provider,
				Version:    initialCredVersion,
				KeyID:      keyID,
				Ciphertext: ciphertext,
				TenantID:   tid,
				CreateUser: userID,
				CreateTime: now,
			}
			if err := tx.Create(&cred).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.NewCode(xerr.MailChannelConflict)
				}
				return xerr.NewCode(xerr.MailUnavailable)
			}
			saved = row
			return nil
		}

		// 编辑已有通道：行锁 + revision 乐观锁
		var existing ChannelModel
		err := withForUpdate(tx.Model(&ChannelModel{})).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", snowflake.ID(req.GetId()), tid).
			Take(&existing).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return xerr.NewCode(xerr.MailChannelNotFound)
		}
		if err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if existing.Revision != req.GetRevision() {
			return xerr.NewCode(xerr.MailChannelConflict)
		}
		if existing.Provider != norm.provider && !replaceSecret {
			return xerr.NewCodeError(xerr.MailCredentialRequired, "切换邮件驱动类型时必须重新提供认证凭据")
		}

		var dupCount int64
		if err := tx.Model(&ChannelModel{}).
			Where("tenant_id = ? AND name = ? AND id <> ? AND is_deleted = 0", tid, norm.name, existing.ID).
			Count(&dupCount).Error; err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if dupCount > 0 {
			return xerr.NewCodeError(xerr.MailChannelConflict, "同租户下已存在同名邮件通道")
		}

		nextCredVersion := existing.CredentialVersion
		if replaceSecret {
			nextCredVersion = existing.CredentialVersion + 1
			keyID, ciphertext, sealErr := s.keyring.Seal(tid, existing.ID, norm.provider, nextCredVersion, req.GetSecret())
			if sealErr != nil {
				return sealErr
			}
			cred := CredentialModel{
				ID:         snowflake.NextID(),
				ChannelID:  existing.ID,
				Provider:   norm.provider,
				Version:    nextCredVersion,
				KeyID:      keyID,
				Ciphertext: ciphertext,
				TenantID:   tid,
				CreateUser: userID,
				CreateTime: now,
			}
			if err := tx.Create(&cred).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.NewCode(xerr.MailChannelConflict)
				}
				return xerr.NewCode(xerr.MailUnavailable)
			}
		}

		nextRevision := existing.Revision + 1
		res := tx.Model(&ChannelModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", existing.ID, tid, existing.Revision).
			Updates(map[string]any{
				"name":               norm.name,
				"provider":           norm.provider,
				"preset":             norm.preset,
				"host":               norm.host,
				"port":               norm.port,
				"security_mode":      norm.securityMode,
				"username":           norm.username,
				"from_address":       norm.fromAddress,
				"from_name":          norm.fromName,
				"reply_to":           norm.replyTo,
				"remark":             norm.remark,
				"credential_version": nextCredVersion,
				"revision":           nextRevision,
				"update_user":        userID,
				"update_time":        now,
			})
		if res.Error != nil {
			if isUniqueConstraintErr(res.Error) {
				return xerr.NewCodeError(xerr.MailChannelConflict, "同租户下已存在同名邮件通道")
			}
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailChannelConflict)
		}

		existing.Name = norm.name
		existing.Provider = norm.provider
		existing.Preset = norm.preset
		existing.Host = norm.host
		existing.Port = norm.port
		existing.SecurityMode = norm.securityMode
		existing.Username = norm.username
		existing.FromAddress = norm.fromAddress
		existing.FromName = norm.fromName
		existing.ReplyTo = norm.replyTo
		existing.Remark = norm.remark
		existing.CredentialVersion = nextCredVersion
		existing.Revision = nextRevision
		existing.UpdateUser = userID
		existing.UpdateTime = now
		saved = existing
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.InvalidateTenantCache(ctx, tid)
	return channelModelToProto(saved), nil
}

// ActivateChannel 在同一事务内排他启用目标通道并自动停用同租户其他活跃通道，提交后立即失效缓存。
func (s *Service) ActivateChannel(ctx context.Context, tenantID string, id snowflake.ID, expectedRevision int64) (*mailv1.MailChannel, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) || id <= 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "通道参数无效")
	}

	userID, _, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	var updated ChannelModel
	err := s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var rows []ChannelModel
		if err := withForUpdate(tx.Model(&ChannelModel{})).
			Where("tenant_id = ? AND is_deleted = 0", tid).
			Order("id ASC").
			Find(&rows).Error; err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}

		var target *ChannelModel
		var activeOthers []ChannelModel
		for i := range rows {
			if rows[i].ID == id {
				target = &rows[i]
			} else if rows[i].IsActive {
				activeOthers = append(activeOthers, rows[i])
			}
		}
		if target == nil {
			return xerr.NewCode(xerr.MailChannelNotFound)
		}
		if target.Revision != expectedRevision {
			return xerr.NewCode(xerr.MailChannelConflict)
		}
		if target.CredentialVersion <= 0 {
			return xerr.NewCode(xerr.MailCredentialRequired)
		}

		// 先停用同租户其他活跃通道，保证满足部分唯一索引 uq_mail_channel_active。
		for _, other := range activeOthers {
			res := tx.Model(&ChannelModel{}).
				Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", other.ID, tid, other.Revision).
				Updates(map[string]any{
					"is_active":   false,
					"revision":    other.Revision + 1,
					"update_user": userID,
					"update_time": now,
				})
			if res.Error != nil {
				return xerr.NewCode(xerr.MailUnavailable)
			}
			if res.RowsAffected != 1 {
				return xerr.NewCode(xerr.MailChannelConflict)
			}
		}

		if target.IsActive {
			updated = *target
			return nil
		}

		nextRev := target.Revision + 1
		res := tx.Model(&ChannelModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", target.ID, tid, target.Revision).
			Updates(map[string]any{
				"is_active":   true,
				"revision":    nextRev,
				"update_user": userID,
				"update_time": now,
			})
		if res.Error != nil {
			if isUniqueConstraintErr(res.Error) {
				return xerr.NewCode(xerr.MailChannelConflict)
			}
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailChannelConflict)
		}

		target.IsActive = true
		target.Revision = nextRev
		target.UpdateUser = userID
		target.UpdateTime = now
		updated = *target
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.InvalidateTenantCache(ctx, tid)
	return channelModelToProto(updated), nil
}

// DeactivateChannel 停用当前活跃通道并立即失效缓存。
func (s *Service) DeactivateChannel(ctx context.Context, tenantID string, id snowflake.ID, expectedRevision int64) (*mailv1.MailChannel, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) || id <= 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "通道参数无效")
	}

	userID, _, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	var updated ChannelModel
	err := s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var target ChannelModel
		err := withForUpdate(tx.Model(&ChannelModel{})).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", id, tid).
			Take(&target).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return xerr.NewCode(xerr.MailChannelNotFound)
		}
		if err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if target.Revision != expectedRevision {
			return xerr.NewCode(xerr.MailChannelConflict)
		}
		if !target.IsActive {
			updated = target
			return nil
		}

		nextRev := target.Revision + 1
		res := tx.Model(&ChannelModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", target.ID, tid, target.Revision).
			Updates(map[string]any{
				"is_active":   false,
				"revision":    nextRev,
				"update_user": userID,
				"update_time": now,
			})
		if res.Error != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailChannelConflict)
		}

		target.IsActive = false
		target.Revision = nextRev
		target.UpdateUser = userID
		target.UpdateTime = now
		updated = target
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.InvalidateTenantCache(ctx, tid)
	return channelModelToProto(updated), nil
}

// DeleteChannel 逻辑删除未启用通道并在同一事务内物理清理关联的加密凭据记录；活跃通道拒绝删除（48404）。
func (s *Service) DeleteChannel(ctx context.Context, tenantID string, id snowflake.ID, expectedRevision int64) (*mailv1.DeleteMailChannelResponse, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) || id <= 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "通道参数无效")
	}

	userID, _, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	err := s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var target ChannelModel
		err := withForUpdate(tx.Model(&ChannelModel{})).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", id, tid).
			Take(&target).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return xerr.NewCode(xerr.MailChannelNotFound)
		}
		if err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if target.Revision != expectedRevision {
			return xerr.NewCode(xerr.MailChannelConflict)
		}
		if target.IsActive {
			return xerr.NewCode(xerr.MailChannelDeleteForbidden)
		}

		res := tx.Model(&ChannelModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", target.ID, tid, target.Revision).
			Updates(map[string]any{
				"is_deleted":  int16(1),
				"is_active":   false,
				"revision":    target.Revision + 1,
				"update_user": userID,
				"update_time": now,
			})
		if res.Error != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailChannelConflict)
		}

		if err := tx.Where("tenant_id = ? AND channel_id = ?", tid, target.ID).
			Delete(&CredentialModel{}).Error; err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.InvalidateTenantCache(ctx, tid)
	return &mailv1.DeleteMailChannelResponse{
		Id:      id.Int64(),
		Deleted: true,
	}, nil
}

type normalizedChannelInput struct {
	name         string
	provider     string
	preset       string
	host         string
	port         int
	securityMode string
	username     string
	fromAddress  string
	fromName     string
	replyTo      string
	remark       string
}

func normalizeAndValidateChannelRequest(
	ctx context.Context,
	req *mailv1.SaveMailChannelRequest,
	dialOpts pkgmail.DialOptions,
) (normalizedChannelInput, bool, error) {
	name := strings.TrimSpace(req.GetName())
	if err := pkgmail.ValidateHeaderValue("name", name); err != nil {
		return normalizedChannelInput{}, false, err
	}
	if name == "" || utf8.RuneCountInString(name) > 80 {
		return normalizedChannelInput{}, false, xerr.NewCodeError(xerr.RequestParamError, "通道名称不能为空且不超过 80 字符")
	}

	provider := strings.TrimSpace(req.GetProvider())
	preset := strings.TrimSpace(req.GetPreset())
	host := strings.TrimSpace(req.GetHost())
	port := int(req.GetPort())
	securityMode := strings.TrimSpace(req.GetSecurityMode())
	username := strings.TrimSpace(req.GetUsername())
	fromAddress := strings.TrimSpace(req.GetFromAddress())
	fromName := strings.TrimSpace(req.GetFromName())
	replyTo := strings.TrimSpace(req.GetReplyTo())
	remark := strings.TrimSpace(req.GetRemark())

	if err := pkgmail.ValidateHeaderValue("preset", preset); err != nil {
		return normalizedChannelInput{}, false, err
	}
	if utf8.RuneCountInString(preset) > 32 {
		return normalizedChannelInput{}, false, xerr.NewCodeError(xerr.RequestParamError, "服务商预设标识不能超过 32 字符")
	}
	if len(host) > 255 {
		return normalizedChannelInput{}, false, xerr.NewCodeError(xerr.RequestParamError, "发信主机地址不能超过 255 字符")
	}
	if utf8.RuneCountInString(username) > 255 {
		return normalizedChannelInput{}, false, xerr.NewCodeError(xerr.RequestParamError, "登录账号不能超过 255 字符")
	}
	if utf8.RuneCountInString(fromName) > 100 {
		return normalizedChannelInput{}, false, xerr.NewCodeError(xerr.RequestParamError, "发件人显示名不能超过 100 字符")
	}
	if utf8.RuneCountInString(remark) > 500 {
		return normalizedChannelInput{}, false, xerr.NewCodeError(xerr.RequestParamError, "备注说明不能超过 500 字符")
	}

	switch provider {
	case pkgmail.ProviderSMTP:
		if preset == "" {
			preset = "custom"
		}
		if securityMode == "" {
			if port == 465 || port == 2465 {
				securityMode = pkgmail.SecurityImplicitTLS
			} else {
				securityMode = pkgmail.SecuritySTARTTLS
			}
		}
		if port == 0 {
			if securityMode == pkgmail.SecurityImplicitTLS {
				port = 465
			} else {
				port = 587
			}
		}
	case pkgmail.ProviderResendAPI:
		if preset == "" {
			preset = "resend_api"
		}
		if host == "" {
			host = pkgmail.DefaultResendOrigin
		}
		if securityMode == "" {
			securityMode = pkgmail.SecurityHTTPS
		}
		if port == 0 {
			port = 443
		}
	}

	rawSecret := req.GetSecret()
	isCreate := req.GetId() == 0
	replaceSecret := strings.TrimSpace(rawSecret) != "" && rawSecret != pkgmail.CredentialMaskPlaceholder

	validateSecret := ""
	if isCreate || replaceSecret {
		if err := pkgmail.ValidateHeaderValue("secret", rawSecret); err != nil {
			return normalizedChannelInput{}, false, err
		}
		validateSecret = rawSecret
	}

	cfg := pkgmail.ChannelConfig{
		Provider:     provider,
		Preset:       preset,
		Host:         host,
		Port:         port,
		SecurityMode: securityMode,
		Username:     username,
		Secret:       validateSecret,
		FromAddress:  fromAddress,
		FromName:     fromName,
		ReplyTo:      replyTo,
	}
	if err := pkgmail.ValidateChannel(ctx, cfg, isCreate, dialOpts); err != nil {
		return normalizedChannelInput{}, false, err
	}

	return normalizedChannelInput{
		name:         name,
		provider:     provider,
		preset:       preset,
		host:         host,
		port:         port,
		securityMode: securityMode,
		username:     username,
		fromAddress:  fromAddress,
		fromName:     fromName,
		replyTo:      replyTo,
		remark:       remark,
	}, replaceSecret, nil
}

func channelModelToProto(row ChannelModel) *mailv1.MailChannel {
	out := &mailv1.MailChannel{
		Id:                   row.ID.Int64(),
		Name:                 row.Name,
		Provider:             row.Provider,
		Preset:               row.Preset,
		Host:                 row.Host,
		Port:                 int32(row.Port),
		SecurityMode:         row.SecurityMode,
		Username:             row.Username,
		FromAddress:          row.FromAddress,
		FromName:             row.FromName,
		ReplyTo:              row.ReplyTo,
		Remark:               row.Remark,
		IsActive:             row.IsActive,
		CredentialConfigured: row.CredentialVersion > 0,
		CredentialVersion:    row.CredentialVersion,
		LastTestedAt:         formatRFC3339Ptr(row.LastTestedAt),
		LastTestSummary:      row.LastTestSummary,
		Revision:             row.Revision,
		TenantId:             row.TenantID,
		CreateTime:           formatRFC3339(row.CreateTime),
		UpdateTime:           formatRFC3339(row.UpdateTime),
	}
	if row.LastTestOK != nil {
		okVal := *row.LastTestOK
		out.LastTestOk = &okVal
	}
	return out
}
