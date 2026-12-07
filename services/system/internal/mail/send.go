package mail

import (
	"context"
	"errors"
	"strings"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/logger"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
)

// GetRuntimeStatus 内部机器探测指定租户的邮件发信就绪态（命中 ≤30s 非敏感缓存，不解密凭据、不建连远端邮局）。
func (s *Service) GetRuntimeStatus(ctx context.Context, tenantID string) (*mailv1.GetRuntimeStatusResponse, error) {
	resolved, err := s.ResolveEffectiveChannel(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	provider := ""
	if resolved.Available {
		provider = resolved.Provider
	}
	return &mailv1.GetRuntimeStatusResponse{
		Available:       resolved.Available,
		ChannelMode:     resolved.ChannelMode,
		EffectiveSource: resolved.EffectiveSource,
		Provider:        provider,
	}, nil
}

// SendMail 内部机器直发事务性邮件（不经网关暴露）。
// 按两级租户策略解析生效通道（CUSTOM 未启用或 DISABLED 严格返回 48401）、按租户/平台回退加载品牌外观与模板、
// 解密凭据并在退出前擦除明文字节切片、执行防 SSRF 投递，并在成功与失败路径均追加脱敏投递日志；
// 当 ephemeral=true 或场景本身为敏感短效场景（auth.*_code）时严禁将验证码明文或敏感正文写入日志。
func (s *Service) SendMail(ctx context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "发信请求不能为空")
	}

	tid := strings.TrimSpace(req.GetTenantId())
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	sceneCode := strings.TrimSpace(req.GetSceneCode())
	sceneSpec, ok := pkgmail.LookupScene(sceneCode)
	if !ok {
		return nil, xerr.NewCode(xerr.MailTemplateNotFound)
	}

	recipient, err := pkgmail.ValidateEmailAddress(req.GetTo())
	if err != nil {
		return nil, err
	}

	locale := pkgmail.NormalizeLocale(req.GetLocale())
	ephemeral := req.GetEphemeral() || sceneSpec.Ephemeral

	vars := make(map[string]string, len(req.GetVariables()))
	for k, v := range req.GetVariables() {
		if err := pkgmail.ValidateHeaderValue(k, v); err != nil {
			return nil, err
		}
		vars[k] = v
	}
	for _, vSpec := range sceneSpec.Variables {
		if vSpec.Required && strings.TrimSpace(vars[vSpec.Name]) == "" {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "缺少场景必选变量: "+vSpec.Name)
		}
	}

	resolved, err := s.ResolveEffectiveChannel(ctx, tid)
	if err != nil {
		return nil, err
	}
	if !resolved.Available {
		return nil, xerr.NewCode(xerr.MailUnavailable)
	}

	brand := s.loadEffectiveBrandProfileForSend(ctx, tid, resolved.EffectiveSource)
	tplSpec, err := s.loadEffectiveTemplateForSend(ctx, tid, resolved.EffectiveSource, sceneCode, locale)
	if err != nil {
		return nil, err
	}

	rendered, err := pkgmail.RenderTemplate(tplSpec, brand, vars)
	if err != nil {
		return nil, err
	}

	logChannelID, logChannelName := logChannelIdentity(resolved, locale)
	recipientMasked := pkgmail.MaskEmail(recipient)
	subjectPreview := pkgmail.SafeSubjectPreview(sceneCode, locale, rendered.Subject, ephemeral)
	traceID := truncateRunes(trace.TraceIDFromContext(ctx), 64)

	start := time.Now()
	cfg, secretBytes, openErr := s.OpenResolvedChannelConfig(ctx, resolved)
	defer pkgmail.ClearBytes(secretBytes)
	if openErr != nil {
		errCode := "KEYRING_UNAVAILABLE"
		errMsg := "邮件通道凭据不可用"
		var ce *xerr.CodeError
		if errors.As(openErr, &ce) {
			if ce.Code == xerr.MailCredentialRequired {
				errCode = "CREDENTIAL_MISSING"
			} else if ce.Code == xerr.MailUnavailable {
				errCode = "CHANNEL_UNAVAILABLE"
			}
			if strings.TrimSpace(ce.Msg) != "" {
				errMsg = ce.Msg
			}
		}
		errMsg = truncateRunes(scrubEphemeralAndPlatform(errMsg, resolved, "", ephemeral, vars), 300)
		_, _ = s.AppendDeliveryLog(ctx, tid, DeliveryLogModel{
			ChannelID:       logChannelID,
			ChannelName:     logChannelName,
			Provider:        resolved.Provider,
			SceneCode:       sceneCode,
			Locale:          locale,
			Format:          rendered.Format,
			RecipientMasked: recipientMasked,
			SubjectPreview:  subjectPreview,
			SendStatus:      pkgmail.SendStatusFailed,
			ErrorStage:      pkgmail.StageCredential,
			ErrorCode:       errCode,
			ErrorMessage:    errMsg,
			LatencyMs:       elapsedMs(start),
			TraceID:         traceID,
			TenantID:        tid,
			CreateTime:      s.now(),
		})
		return nil, openErr
	}

	if strings.TrimSpace(cfg.FromName) == "" && strings.TrimSpace(brand.DefaultFromName) != "" {
		cfg.FromName = strings.TrimSpace(brand.DefaultFromName)
	}

	provider, provErr := s.providerFactory(cfg.Provider)
	if provErr != nil {
		return nil, provErr
	}

	msg := pkgmail.Message{
		To:       recipient,
		Subject:  rendered.Subject,
		Format:   rendered.Format,
		HTMLBody: rendered.HTMLBody,
		TextBody: rendered.TextBody,
	}
	sendRes, sendErr := provider.Send(ctx, cfg, msg, s.DialOptions())
	latencyMs := sendRes.LatencyMs
	if latencyMs <= 0 {
		latencyMs = elapsedMs(start)
	}

	if sendErr != nil {
		errStage := pkgmail.ErrStageData
		errCode := "DELIVERY_FAILED"
		errMsg := xerr.MapErrMsg(xerr.MailDeliveryFailed)
		bizErr := xerr.NewCode(xerr.MailDeliveryFailed)

		if de, hasDE := pkgmail.AsDeliveryError(sendErr); hasDE {
			if de.Stage != "" {
				errStage = de.Stage
			}
			if de.ErrorCode != "" {
				errCode = de.ErrorCode
			}
			if strings.TrimSpace(de.Message) != "" {
				errMsg = de.Message
			}
			bizErr = de.ToCodeError()
		} else {
			var ce *xerr.CodeError
			if errors.As(sendErr, &ce) {
				bizErr = ce
				if strings.TrimSpace(ce.Msg) != "" {
					errMsg = ce.Msg
				}
			}
		}

		safeErrMsg := truncateRunes(scrubEphemeralAndPlatform(errMsg, resolved, cfg.Secret, ephemeral, vars), 300)
		safeBizMsg := truncateRunes(scrubEphemeralAndPlatform(bizErr.Msg, resolved, cfg.Secret, ephemeral, vars), 300)
		bizErr = xerr.NewCodeError(bizErr.Code, safeBizMsg)

		if _, logErr := s.AppendDeliveryLog(ctx, tid, DeliveryLogModel{
			ChannelID:       logChannelID,
			ChannelName:     logChannelName,
			Provider:        cfg.Provider,
			SceneCode:       sceneCode,
			Locale:          locale,
			Format:          rendered.Format,
			RecipientMasked: recipientMasked,
			SubjectPreview:  subjectPreview,
			SendStatus:      pkgmail.SendStatusFailed,
			ErrorStage:      truncateRunes(errStage, 32),
			ErrorCode:       truncateRunes(errCode, 32),
			ErrorMessage:    safeErrMsg,
			LatencyMs:       latencyMs,
			TraceID:         traceID,
			TenantID:        tid,
			CreateTime:      s.now(),
		}); logErr != nil {
			logger.Component("system.mail").Error(ctx, "append failed delivery log error",
				logger.Event("system.mail.delivery_log.append_failed"),
				logger.String("target_tenant_id", tid),
				logger.String("scene_code", sceneCode),
				logger.Err(logErr),
			)
		}
		return nil, bizErr
	}

	usedProvider := strings.TrimSpace(sendRes.Provider)
	if usedProvider == "" {
		usedProvider = cfg.Provider
	}

	logID, logErr := s.AppendDeliveryLog(ctx, tid, DeliveryLogModel{
		ChannelID:         logChannelID,
		ChannelName:       logChannelName,
		Provider:          usedProvider,
		SceneCode:         sceneCode,
		Locale:            locale,
		Format:            rendered.Format,
		RecipientMasked:   recipientMasked,
		SubjectPreview:    subjectPreview,
		SendStatus:        pkgmail.SendStatusSent,
		ProviderMessageID: truncateRunes(sendRes.ProviderMessageID, 128),
		LatencyMs:         latencyMs,
		TraceID:           traceID,
		TenantID:          tid,
		CreateTime:        s.now(),
	})
	if logErr != nil {
		logger.Component("system.mail").Error(ctx, "append sent delivery log error",
			logger.Event("system.mail.delivery_log.append_failed"),
			logger.String("target_tenant_id", tid),
			logger.String("scene_code", sceneCode),
			logger.Err(logErr),
		)
	}

	return &mailv1.SendMailResponse{
		Accepted:          true,
		Provider:          usedProvider,
		ProviderMessageId: sendRes.ProviderMessageID,
		LatencyMs:         latencyMs,
		DeliveryLogId:     logID.Int64(),
	}, nil
}

func logChannelIdentity(resolved ResolvedChannel, locale string) (snowflake.ID, string) {
	if resolved.EffectiveSource == pkgmail.SourceInheritPlatform {
		if locale == pkgmail.LocaleENUS {
			return 0, "Platform default mail channel"
		}
		return 0, "平台默认发信通道"
	}
	return resolved.ChannelID, truncateRunes(resolved.ChannelName, 80)
}

func scrubEphemeralAndPlatform(text string, resolved ResolvedChannel, secret string, ephemeral bool, vars map[string]string) string {
	out := sanitizeDiagnosticText(text, resolved, secret)
	if ephemeral && len(vars) > 0 {
		if code := strings.TrimSpace(vars["code"]); code != "" {
			out = replaceCaseInsensitive(out, code, "[redacted]")
		}
	}
	return out
}
