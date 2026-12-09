package mail

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

const mailTestRateLimitLua = `
local current = redis.call("INCR", KEYS[1])
if current == 1 then
	redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
else
	local ttl = redis.call("PTTL", KEYS[1])
	if ttl < 0 then
		redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
	end
end
if current > tonumber(ARGV[1]) then
	return 0
end
return 1
`

var mailTestRateLimitScript = zeroredis.NewScript(mailTestRateLimitLua)

// DiagnoseChannel 按 CREDENTIAL -> NETWORK_TLS -> AUTH -> TEST_DELIVERY 顺序执行四段连通性诊断与可选测试发信。
// 当 test_recipient 非空时执行单租户每分钟频控（48412）、发送测试邮件并追加脱敏投递日志；
// 当目标为本租户数据库通道时同步刷新 last_tested_at / last_test_ok / last_test_summary。
func (s *Service) DiagnoseChannel(ctx context.Context, tenantID string, req *mailv1.DiagnoseMailChannelRequest) (*mailv1.DiagnoseMailChannelResponse, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "诊断请求不能为空")
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	locale := pkgmail.NormalizeLocale(req.GetLocale())
	target, err := s.resolveDiagnosticTarget(ctx, tid, snowflake.ID(req.GetChannelId()), locale)
	if err != nil {
		return nil, err
	}

	rawRecipient := strings.TrimSpace(req.GetTestRecipient())
	sendTest := rawRecipient != ""
	sceneCode := strings.TrimSpace(req.GetSceneCode())
	if sceneCode == "" {
		sceneCode = pkgmail.SceneSystemTestMail
	}

	var recipient string
	var sceneSpec pkgmail.SceneSpec
	var rendered pkgmail.RenderedMail
	var testMsg *pkgmail.Message
	brand := s.loadEffectiveBrandProfileForSend(ctx, tid, target.resolved.EffectiveSource)

	if sendTest {
		validatedRecipient, emailErr := pkgmail.ValidateEmailAddress(rawRecipient)
		if emailErr != nil {
			return nil, emailErr
		}
		recipient = validatedRecipient

		var ok bool
		sceneSpec, ok = pkgmail.LookupScene(sceneCode)
		if !ok {
			return nil, xerr.NewCode(xerr.MailTemplateNotFound)
		}

		if !s.allowTestSend(ctx, tid) {
			return nil, xerr.NewCode(xerr.MailTestRateLimited)
		}

		tplSpec, tplErr := s.loadEffectiveTemplateForSend(ctx, tid, target.resolved.EffectiveSource, sceneCode, locale)
		if tplErr != nil {
			return nil, tplErr
		}

		_, _, operatorName := extractActor(ctx)
		if operatorName == "" {
			if locale == pkgmail.LocaleENUS {
				operatorName = "Administrator"
			} else {
				operatorName = "管理员"
			}
		}
		vars := pkgmail.SampleVariables(sceneCode, locale, brand)
		vars["brandName"] = brand.BrandName
		vars["channelName"] = target.displayName
		vars["sentAt"] = s.now().Format("2006-01-02 15:04:05 UTC")
		vars["operatorName"] = operatorName
		if _, hasEmail := vars["email"]; hasEmail {
			vars["email"] = recipient
		}

		var renderErr error
		rendered, renderErr = pkgmail.RenderTemplate(tplSpec, brand, vars)
		if renderErr != nil {
			return nil, renderErr
		}
		testMsg = &pkgmail.Message{
			To:       recipient,
			Subject:  rendered.Subject,
			Format:   rendered.Format,
			HTMLBody: rendered.HTMLBody,
			TextBody: rendered.TextBody,
		}
	}

	totalStart := time.Now()
	credStart := time.Now()
	cfg, secretBytes, openErr := s.OpenResolvedChannelConfig(ctx, target.resolved)
	defer pkgmail.ClearBytes(secretBytes)
	credLatency := elapsedMs(credStart)

	if openErr != nil {
		steps := buildCredentialFailedSteps(openErr, credLatency, locale)
		testedAt := s.now()
		totalLatency := elapsedMs(totalStart)
		summary := truncateRunes(steps[0].GetMessage(), 300)

		s.recordDiagnosticSideEffects(ctx, tid, target, testedAt, false, summary, sendTest, recipient, sceneSpec, locale, rendered, "", pkgmail.StageCredential, steps[0].GetErrorCode(), summary, totalLatency)
		return &mailv1.DiagnoseMailChannelResponse{
			ChannelId:      target.displayChannelID.Int64(),
			ChannelName:    target.displayName,
			Provider:       target.resolved.Provider,
			Ok:             false,
			FailedStage:    pkgmail.StageCredential,
			Summary:        summary,
			TotalLatencyMs: totalLatency,
			TestedAt:       formatRFC3339(testedAt),
			Steps:          steps,
		}, nil
	}

	// 若通道未单独配置发件人显示名，沿用租户品牌默认发件人显示名。
	if strings.TrimSpace(cfg.FromName) == "" && strings.TrimSpace(brand.DefaultFromName) != "" {
		cfg.FromName = strings.TrimSpace(brand.DefaultFromName)
	}

	credPassMsg := "通道凭据解密就绪"
	if locale == pkgmail.LocaleENUS {
		credPassMsg = "Channel credentials decrypted and ready"
	}
	credStep := &mailv1.MailDiagnosticStep{
		Stage:     pkgmail.StageCredential,
		Status:    pkgmail.StepPassed,
		Message:   credPassMsg,
		LatencyMs: credLatency,
	}

	provider, provErr := s.providerFactory(cfg.Provider)
	if provErr != nil {
		return nil, provErr
	}

	sendRes, providerSteps, diagErr := provider.Diagnose(ctx, cfg, testMsg, s.DialOptions())
	steps := assembleDiagnosticSteps(credStep, providerSteps, sendTest)
	sanitizeDiagnosticSteps(steps, target.resolved, cfg.Secret, locale)

	ok := diagErr == nil
	failedStage := ""
	errCode := ""
	errMsg := ""
	errStage := ""

	for _, step := range steps {
		if step.GetStatus() == pkgmail.StepFailed {
			ok = false
			failedStage = step.GetStage()
			errCode = step.GetErrorCode()
			errMsg = step.GetMessage()
			errStage = step.GetStage()
			break
		}
	}
	if de, hasDE := pkgmail.AsDeliveryError(diagErr); hasDE {
		if de.Stage != "" {
			errStage = de.Stage
		}
		if errCode == "" {
			errCode = de.ErrorCode
		}
		if errMsg == "" {
			errMsg = sanitizeDiagnosticText(de.Message, target.resolved, cfg.Secret)
		}
		if failedStage == "" {
			failedStage = mapDeliveryStageToDiagnosticStage(de.Stage)
		}
		ok = false
	}

	var summary string
	if ok {
		if sendTest {
			summary = "四段连通性诊断与测试发信全部通过"
			if locale == pkgmail.LocaleENUS {
				summary = "All 4 diagnostic stages and test delivery succeeded"
			}
		} else {
			summary = "凭据、网络 TLS 与邮局认证诊断通过（未发送测试邮件）"
			if locale == pkgmail.LocaleENUS {
				summary = "Credential, network/TLS, and authentication checks passed (test delivery skipped)"
			}
		}
	} else {
		summary = strings.TrimSpace(sanitizeDiagnosticText(errMsg, target.resolved, cfg.Secret))
		if summary == "" {
			summary = "邮件通道诊断失败，请查看分步排查建议"
			if locale == pkgmail.LocaleENUS {
				summary = "Mail channel diagnostic failed"
			}
		}
	}
	summary = truncateRunes(summary, 300)
	errMsg = truncateRunes(sanitizeDiagnosticText(errMsg, target.resolved, cfg.Secret), 300)

	testedAt := s.now()
	totalLatency := elapsedMs(totalStart)
	s.recordDiagnosticSideEffects(ctx, tid, target, testedAt, ok, summary, sendTest, recipient, sceneSpec, locale, rendered, sendRes.ProviderMessageID, errStage, errCode, errMsg, totalLatency)

	return &mailv1.DiagnoseMailChannelResponse{
		ChannelId:         target.displayChannelID.Int64(),
		ChannelName:       target.displayName,
		Provider:          cfg.Provider,
		Ok:                ok,
		FailedStage:       failedStage,
		Summary:           summary,
		ProviderMessageId: sendRes.ProviderMessageID,
		TotalLatencyMs:    totalLatency,
		TestedAt:          formatRFC3339(testedAt),
		Steps:             steps,
	}, nil
}

type diagnosticTarget struct {
	resolved            ResolvedChannel
	displayChannelID    snowflake.ID
	displayName         string
	canUpdateLastTested bool
	ownedChannelID      snowflake.ID
}

func (s *Service) resolveDiagnosticTarget(ctx context.Context, tenantID string, channelID snowflake.ID, locale string) (diagnosticTarget, error) {
	if channelID > 0 {
		var row ChannelModel
		err := s.db.WithContext(mailDBCtx(ctx, tenantID)).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", channelID, tenantID).
			Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return diagnosticTarget{}, xerr.NewCode(xerr.MailChannelNotFound)
		}
		if err != nil {
			return diagnosticTarget{}, xerr.NewCode(xerr.MailUnavailable)
		}
		resolved := ResolvedChannel{
			TenantID: tenantID,
		}
		applyDBChannelToResolved(&resolved, row, pkgmail.SourceCustom, tenantID, false)
		return diagnosticTarget{
			resolved:            resolved,
			displayChannelID:    row.ID,
			displayName:         row.Name,
			canUpdateLastTested: true,
			ownedChannelID:      row.ID,
		}, nil
	}

	resolved, err := s.ResolveEffectiveChannel(ctx, tenantID)
	if err != nil {
		return diagnosticTarget{}, err
	}
	if !resolved.Available {
		return diagnosticTarget{}, xerr.NewCode(xerr.MailUnavailable)
	}

	if resolved.EffectiveSource == pkgmail.SourceInheritPlatform {
		label := "平台默认发信通道"
		if locale == pkgmail.LocaleENUS {
			label = "Platform default mail channel"
		}
		return diagnosticTarget{
			resolved:            resolved,
			displayChannelID:    0,
			displayName:         label,
			canUpdateLastTested: false,
		}, nil
	}

	canUpdate := resolved.ChannelID > 0 && resolved.OwnerTenantID == tenantID
	return diagnosticTarget{
		resolved:            resolved,
		displayChannelID:    resolved.ChannelID,
		displayName:         resolved.ChannelName,
		canUpdateLastTested: canUpdate,
		ownedChannelID:      resolved.ChannelID,
	}, nil
}

func (s *Service) recordDiagnosticSideEffects(
	ctx context.Context,
	tenantID string,
	target diagnosticTarget,
	testedAt time.Time,
	ok bool,
	summary string,
	sendTest bool,
	recipient string,
	sceneSpec pkgmail.SceneSpec,
	locale string,
	rendered pkgmail.RenderedMail,
	providerMessageID string,
	errStage string,
	errCode string,
	errMsg string,
	latencyMs int32,
) {
	if target.canUpdateLastTested && target.ownedChannelID > 0 {
		// 使用 UpdateColumns + WithSkipAudit 仅刷新诊断快照三列，既不递增配置乐观锁 revision，
		// 也不触发 GORM autoUpdateTime 或审计插件改写配置原 update_user / update_time。
		if err := s.db.WithContext(database.WithSkipAudit(mailDBCtx(ctx, tenantID))).
			Model(&ChannelModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", target.ownedChannelID, tenantID).
			UpdateColumns(map[string]any{
				"last_tested_at":    testedAt,
				"last_test_ok":      ok,
				"last_test_summary": truncateRunes(summary, 300),
			}).Error; err != nil {
			logger.Component("system.mail").Error(ctx, "update channel last test snapshot failed",
				logger.Event("system.mail.channel.last_test_update_failed"),
				logger.String("target_tenant_id", tenantID),
				logger.Int64("channel_id", target.ownedChannelID.Int64()),
				logger.Err(err),
			)
		}
	}

	if !sendTest {
		return
	}

	sendStatus := pkgmail.SendStatusFailed
	logErrStage := truncateRunes(errStage, 32)
	logErrCode := truncateRunes(errCode, 32)
	logErrMsg := truncateRunes(errMsg, 300)
	if ok {
		sendStatus = pkgmail.SendStatusSent
		logErrStage = ""
		logErrCode = ""
		logErrMsg = ""
	}
	userID, _, _ := extractActor(ctx)
	logEntry := DeliveryLogModel{
		ID:                snowflake.NextID(),
		ChannelID:         target.displayChannelID,
		ChannelName:       truncateRunes(target.displayName, 80),
		Provider:          target.resolved.Provider,
		SceneCode:         sceneSpec.Code,
		Locale:            locale,
		Format:            rendered.Format,
		RecipientMasked:   pkgmail.MaskEmail(recipient),
		SubjectPreview:    pkgmail.SafeSubjectPreview(sceneSpec.Code, locale, rendered.Subject, sceneSpec.Ephemeral),
		SendStatus:        sendStatus,
		ErrorStage:        logErrStage,
		ErrorCode:         logErrCode,
		ErrorMessage:      logErrMsg,
		ProviderMessageID: truncateRunes(providerMessageID, 128),
		LatencyMs:         latencyMs,
		TraceID:           truncateRunes(trace.TraceIDFromContext(ctx), 64),
		TenantID:          tenantID,
		CreateUser:        userID,
		CreateTime:        testedAt,
	}
	if _, err := s.AppendDeliveryLog(ctx, tenantID, logEntry); err != nil {
		logger.Component("system.mail").Error(ctx, "append diagnostic delivery log failed",
			logger.Event("system.mail.diagnostic_log.append_failed"),
			logger.String("target_tenant_id", tenantID),
			logger.Err(err),
		)
	}
}

// AppendDeliveryLog 追加一条脱敏邮件投递记录并返回日志主键 ID（供诊断试发与 BE-04 SendMail 复用）。
func (s *Service) AppendDeliveryLog(ctx context.Context, tenantID string, entry DeliveryLogModel) (snowflake.ID, error) {
	if err := s.requireDB(); err != nil {
		return 0, err
	}
	if entry.ID == 0 {
		entry.ID = snowflake.NextID()
	}
	entry.TenantID = strings.TrimSpace(tenantID)
	if entry.CreateTime.IsZero() {
		entry.CreateTime = s.now()
	}
	if err := s.db.WithContext(mailDBCtx(ctx, entry.TenantID)).Create(&entry).Error; err != nil {
		return 0, err
	}
	return entry.ID, nil
}

// allowTestSend 对指定租户执行每分钟固定窗口限流（优先 Redis Lua 原子计数，未启用或异常时回退进程内并发安全计数器）。
func (s *Service) allowTestSend(ctx context.Context, tenantID string) bool {
	limit := s.testRateLimit
	if limit <= 0 {
		return true
	}
	key := mailTestRateLimitKeyPrefix + tenantID
	const window = time.Minute

	if s.redis != nil {
		res, err := s.redis.ScriptRunCtx(
			ctx,
			mailTestRateLimitScript,
			[]string{key},
			strconv.Itoa(limit),
			strconv.FormatInt(window.Milliseconds(), 10),
		)
		if err == nil {
			switch v := res.(type) {
			case int64:
				return v == 1
			case int:
				return v == 1
			case string:
				return v == "1"
			}
			return false
		}
		logger.Component("system.mail").Warn(ctx, "redis test rate limit failed, falling back to memory",
			logger.Event("system.mail.test_rate_limit.fallback"),
			logger.String("target_tenant_id", tenantID),
			logger.Err(err),
		)
	}

	now := s.now()
	s.rlMu.Lock()
	defer s.rlMu.Unlock()
	if s.rlWindows == nil {
		s.rlWindows = make(map[string]rateLimitWindow)
	}
	win, exists := s.rlWindows[key]
	if !exists || !now.Before(win.expireAt) {
		s.rlWindows[key] = rateLimitWindow{
			count:    1,
			expireAt: now.Add(window),
		}
		return true
	}
	win.count++
	s.rlWindows[key] = win
	return win.count <= limit
}

func buildCredentialFailedSteps(err error, credLatency int32, locale string) []*mailv1.MailDiagnosticStep {
	errCode := "KEYRING_UNAVAILABLE"
	msg := "邮件凭据密钥环未就绪或解密失败"
	suggestion := "请检查系统服务的 Mail.KeyringFile / Mail.Keyring 配置是否包含当前凭据版本对应的密钥，或重新保存通道凭据。"
	if locale == pkgmail.LocaleENUS {
		msg = "Mail credential keyring is unavailable or decryption failed"
		suggestion = "Verify Mail.KeyringFile / Mail.Keyring contains the active key for this credential or re-save the channel secret."
	}
	var ce *xerr.CodeError
	if errors.As(err, &ce) {
		switch ce.Code {
		case xerr.MailCredentialRequired:
			errCode = "CREDENTIAL_MISSING"
			msg = "当前通道缺少已保存的加密凭据"
			if locale == pkgmail.LocaleENUS {
				msg = "Channel credential record is missing"
			}
		case xerr.MailUnavailable:
			errCode = "CHANNEL_UNAVAILABLE"
			msg = ce.Msg
		default:
			if strings.TrimSpace(ce.Msg) != "" {
				msg = ce.Msg
			}
		}
	}

	skippedMsg := "前置凭据阶段失败，已跳过"
	if locale == pkgmail.LocaleENUS {
		skippedMsg = "Skipped due to credential stage failure"
	}
	return []*mailv1.MailDiagnosticStep{
		{
			Stage:      pkgmail.StageCredential,
			Status:     pkgmail.StepFailed,
			ErrorCode:  errCode,
			Message:    msg,
			Suggestion: suggestion,
			LatencyMs:  credLatency,
		},
		{
			Stage:   pkgmail.StageNetworkTLS,
			Status:  pkgmail.StepSkipped,
			Message: skippedMsg,
		},
		{
			Stage:   pkgmail.StageAuth,
			Status:  pkgmail.StepSkipped,
			Message: skippedMsg,
		},
		{
			Stage:   pkgmail.StageTestDelivery,
			Status:  pkgmail.StepSkipped,
			Message: skippedMsg,
		},
	}
}

func assembleDiagnosticSteps(credStep *mailv1.MailDiagnosticStep, providerSteps []pkgmail.DiagnosticStep, sendTest bool) []*mailv1.MailDiagnosticStep {
	byStage := make(map[string]*mailv1.MailDiagnosticStep, len(providerSteps)+1)
	byStage[pkgmail.StageCredential] = credStep
	for _, st := range providerSteps {
		byStage[st.Stage] = &mailv1.MailDiagnosticStep{
			Stage:      st.Stage,
			Status:     st.Status,
			ErrorCode:  st.ErrorCode,
			Message:    st.Message,
			Suggestion: st.Suggestion,
			LatencyMs:  st.LatencyMs,
		}
	}

	order := []string{
		pkgmail.StageCredential,
		pkgmail.StageNetworkTLS,
		pkgmail.StageAuth,
		pkgmail.StageTestDelivery,
	}
	out := make([]*mailv1.MailDiagnosticStep, 0, len(order))
	for _, stage := range order {
		if st, ok := byStage[stage]; ok && st != nil {
			out = append(out, st)
			continue
		}
		msg := "已跳过"
		if stage == pkgmail.StageTestDelivery && !sendTest {
			msg = "未提供测试收件人，已跳过测试发信"
		}
		out = append(out, &mailv1.MailDiagnosticStep{
			Stage:   stage,
			Status:  pkgmail.StepSkipped,
			Message: msg,
		})
	}
	return out
}

func mapDeliveryStageToDiagnosticStage(deliveryStage string) string {
	switch deliveryStage {
	case pkgmail.ErrStageSSRF, pkgmail.ErrStageTCPConnect, pkgmail.ErrStageTLS, pkgmail.ErrStageConfig:
		return pkgmail.StageNetworkTLS
	case pkgmail.ErrStageAuth:
		return pkgmail.StageAuth
	case pkgmail.ErrStageData, pkgmail.ErrStageHTTPAPI:
		return pkgmail.StageTestDelivery
	default:
		return pkgmail.StageTestDelivery
	}
}

func elapsedMs(start time.Time) int32 {
	ms := time.Since(start).Milliseconds()
	if ms < 0 {
		return 0
	}
	return int32(ms)
}

// sanitizeDiagnosticSteps 对四段诊断输出执行脱敏：始终擦除凭据明文，并在非管理租户继承平台通道时
// 遮蔽平台 000000 的主机、通道名称、发件地址与登录账号，防止经由诊断文案泄露平台通道配置细节。
func sanitizeDiagnosticSteps(steps []*mailv1.MailDiagnosticStep, resolved ResolvedChannel, secret, locale string) {
	isInherited := resolved.EffectiveSource == pkgmail.SourceInheritPlatform
	for _, st := range steps {
		if st == nil {
			continue
		}
		if isInherited && st.GetStage() == pkgmail.StageNetworkTLS && st.GetStatus() == pkgmail.StepPassed {
			if locale == pkgmail.LocaleENUS {
				st.Message = "Connected to platform default mail server over TLS 1.2+"
			} else {
				st.Message = "已通过安全加密连接平台默认邮局"
			}
		} else {
			st.Message = sanitizeDiagnosticText(st.GetMessage(), resolved, secret)
		}
		st.Suggestion = sanitizeDiagnosticText(st.GetSuggestion(), resolved, secret)
	}
}

func sanitizeDiagnosticText(text string, resolved ResolvedChannel, secret string) string {
	if strings.TrimSpace(text) == "" {
		return text
	}
	out := text
	if s := strings.TrimSpace(secret); s != "" {
		out = replaceCaseInsensitive(out, s, "[redacted]")
	}
	if resolved.EffectiveSource != pkgmail.SourceInheritPlatform {
		return out
	}

	candidates := make([]string, 0, 6)
	addCandidate := func(v string) {
		trimmed := strings.TrimSpace(v)
		if trimmed != "" {
			candidates = append(candidates, trimmed)
		}
	}
	addCandidate(resolved.Host)
	if u, err := url.Parse(strings.TrimSpace(resolved.Host)); err == nil && u != nil && u.Hostname() != "" {
		addCandidate(u.Hostname())
	}
	addCandidate(resolved.ChannelName)
	addCandidate(resolved.FromAddress)
	addCandidate(resolved.Username)

	// 按长度降序替换，确保完整 URL 先于其主机名子串被替换。
	slices.SortFunc(candidates, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(a, b)
	})
	seen := make(map[string]struct{}, len(candidates))
	for _, item := range candidates {
		lower := strings.ToLower(item)
		if _, dup := seen[lower]; dup {
			continue
		}
		seen[lower] = struct{}{}
		out = replaceCaseInsensitive(out, item, "[platform]")
	}
	return out
}

func replaceCaseInsensitive(s, target, replacement string) string {
	if target == "" || len(target) > len(s) {
		return s
	}
	lowerS := strings.ToLower(s)
	lowerTarget := strings.ToLower(target)
	if !strings.Contains(lowerS, lowerTarget) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	start := 0
	for {
		idx := strings.Index(lowerS[start:], lowerTarget)
		if idx < 0 {
			b.WriteString(s[start:])
			break
		}
		b.WriteString(s[start : start+idx])
		b.WriteString(replacement)
		start += idx + len(lowerTarget)
	}
	return b.String()
}
