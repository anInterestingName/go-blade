// Package server 实现 Batch 4A 系统管理扩展能力：自助个人资料与头像更新、解锁目标校验、通用业务日志与前端错误上报、顶部导航菜单分组与分组授权。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

var batch4aLogger = logger.Component("system.server.batch4a")

const (
	maxClientLogBatchSize = 50
	maxClientLogMsgLen    = 500
	maxClientLogStackLen  = 2000
	maxClientLogInfoLen   = 500
	maxClientLogURLLen    = 500
)

var (
	profileEmailPattern = regexp.MustCompile(`^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$`)
	profilePhonePattern = regexp.MustCompile(`^1[3-9]\d{9}$`)
	bearerTokenPattern  = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9\-._~+/]+=*`)
	jwtCompactPattern   = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`)
	urlQuerySecretRegex = regexp.MustCompile(`(?i)([?&](?:access_token|refresh_token|token|password|secret|signature)=)[^&#\s]*`)
	kvSecretRegex       = regexp.MustCompile(`(?i)\b(password|old_password|new_password|confirm_password|access_token|refresh_token|blade-auth|authorization|secret)\s*([:=])\s*([^\s,;]+)`)
)

// UpdateUserInfo 已登录用户自助更新个人白名单资料与头像（严禁修改账号、角色、部门、岗位、状态或密码）。
func (s *SystemServer) UpdateUserInfo(ctx context.Context, req *systemv1.UpdateUserInfoRequest) (*systemv1.UpdateUserInfoResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "请求参数不能为空", "Request parameters are required"))
	}

	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, i18n.Text(ctx, "缺少有效用户身份", "Sign in to continue"))
	}
	if req.GetUserId() > 0 && req.GetUserId() != claims.UserID {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "仅允许修改本人个人资料", "You can edit only your own profile"))
	}
	userID := claims.UserID

	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "用户昵称不能为空", "Display name is required"))
	}
	if len([]rune(name)) > 20 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "用户昵称长度不能超过20个字符", "Display name must be at most 20 characters long"))
	}

	realName := strings.TrimSpace(req.GetRealName())
	if len([]rune(realName)) > 20 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "真实姓名长度不能超过20个字符", "Full name must be at most 20 characters long"))
	}

	email, err := normalizeUserEmail(req.GetEmail())
	if err != nil {
		return nil, err
	}

	phone := strings.TrimSpace(req.GetPhone())
	if phone != "" && !profilePhonePattern.MatchString(phone) {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "手机号码格式无效", "Enter a valid phone number"))
	}

	avatar, err := s.normalizeAndValidateAvatar(ctx, req.GetAvatar())
	if err != nil {
		return nil, err
	}

	var existing model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", userID).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "用户不存在", "User not found"))
		}
		return nil, status.Error(codes.Internal, "查询当前用户失败")
	}
	if existing.Status != 1 {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "账号已被冻结", "This account has been frozen"))
	}
	if s.svcCtx.Config.LegacyUserIdentity {
		if err := s.validateUserUniqueness(ctx, userID, "", email); err != nil {
			return nil, err
		}
	} else {
		if email != "" && email != existing.Email {
			return nil, status.Error(codes.FailedPrecondition, i18n.Text(ctx, "请通过验证流程修改登录邮箱", "Verify your new email address to change your sign-in email"))
		}
		email = existing.Email
	}

	updates := map[string]any{
		"name":      name,
		"real_name": realName,
		"avatar":    avatar,
		"phone":     phone,
	}
	if existing.Email != email {
		updates["email"] = email
		updates["email_revision"] = gorm.Expr("email_revision + 1")
	}
	result := s.svcCtx.DB.WithContext(ctx).
		Model(&model.User{}).
		Where("id = ? AND is_deleted = 0 AND email_revision = ?", userID, existing.EmailRevision).
		Updates(updates)
	if result.Error != nil {
		batch4aLogger.Error(ctx, "update self user info failed",
			logger.Event("system.user.update_self_failed"),
			logger.Err(result.Error),
		)
		if isUniqueConstraintErr(result.Error) {
			return nil, userUniqueWriteError(result.Error)
		}
		return nil, status.Error(codes.Internal, "更新个人资料失败")
	}

	var updated model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", userID).First(&updated).Error; err != nil {
		return nil, status.Error(codes.Internal, "回读个人资料失败")
	}
	if updated.Name != name || updated.RealName != realName || updated.Email != email || updated.Phone != phone || updated.Avatar != avatar {
		return nil, status.Error(codes.Aborted, "个人资料已变化，请重新加载")
	}
	s.invalidateRBACActorUsers(ctx, updated.TenantID, updated.ID.Int64())
	s.publishRBACChangedForTenant(ctx, updated.TenantID, "update_user_info", nil, []int64{updated.ID.Int64()})
	return &systemv1.UpdateUserInfoResponse{
		User: toUserInfo(&updated),
	}, nil
}

func (s *SystemServer) normalizeAndValidateAvatar(ctx context.Context, rawAvatar string) (string, error) {
	trimmed := strings.TrimSpace(rawAvatar)
	if trimmed == "" {
		return "", nil
	}
	if len(trimmed) > 500 {
		return "", status.Error(codes.InvalidArgument, "头像地址过长")
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "javascript:") || strings.HasPrefix(lower, "data:") || strings.HasPrefix(lower, "vbscript:") {
		return "", status.Error(codes.InvalidArgument, "头像地址协议不安全")
	}

	const contentPrefix = "/blade-resource/attach/content"
	if strings.HasPrefix(trimmed, "/img/") {
		return trimmed, nil
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", status.Error(codes.InvalidArgument, "头像地址格式无效")
	}
	if parsed.Path == contentPrefix || strings.HasSuffix(parsed.Path, contentPrefix) {
		key := strings.TrimSpace(parsed.Query().Get("key"))
		if key == "" {
			return "", status.Error(codes.InvalidArgument, "头像资源缺少对象标识")
		}
		return s.validateTenantAttachKey(ctx, key)
	}

	if parsed.Scheme == "" && parsed.Host == "" && !strings.HasPrefix(trimmed, "/") {
		return s.validateTenantAttachKey(ctx, trimmed)
	}

	if parsed.Scheme == "http" || parsed.Scheme == "https" {
		if parsed.User != nil {
			return "", status.Error(codes.InvalidArgument, "头像链接不可包含凭据信息")
		}
		return trimmed, nil
	}

	return "", status.Error(codes.InvalidArgument, "不支持的头像地址格式")
}

func (s *SystemServer) validateTenantAttachKey(ctx context.Context, key string) (string, error) {
	cleanKey := strings.TrimSpace(key)
	parts := strings.Split(cleanKey, "/")
	currentTenant := tenant.FromTenant(ctx)
	if len(parts) != 3 || parts[0] != currentTenant || strings.Contains(cleanKey, "..") {
		return "", status.Error(codes.PermissionDenied, "无权使用非当前租户的头像附件")
	}
	if sysHasTable(s.svcCtx.DB, &model.Attach{}, "blade_attach") {
		var count int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).
			Where("name = ? AND status = 1 AND is_deleted = 0", cleanKey).
			Count(&count).Error; err != nil {
			return "", status.Error(codes.Internal, "校验头像附件失败")
		}
		if count == 0 {
			return "", status.Error(codes.InvalidArgument, "头像附件不存在或已失效")
		}
	}
	return "/blade-resource/attach/content?key=" + url.QueryEscape(cleanKey), nil
}

// ResolveUnlockUsers 管理员校验解锁目标用户权限与 DataScope 数据范围，并返回待解锁账号与冻结用户 ID。
func (s *SystemServer) ResolveUnlockUsers(ctx context.Context, req *systemv1.ResolveUnlockUsersRequest) (*systemv1.ResolveUnlockUsersResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetUserIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "待解锁的用户ID列表不能为空")
	}

	actor, actorCtx, err := s.currentActorWithScope(ctx)
	if err != nil {
		return nil, err
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) &&
		!hasPermission(actor.Permissions, "user:edit") &&
		!hasPermission(actor.Permissions, "user:reset") {
		return nil, status.Error(codes.PermissionDenied, "无权解除账号登录锁定")
	}

	seen := make(map[int64]struct{}, len(req.GetUserIds()))
	validIDs := make([]int64, 0, len(req.GetUserIds()))
	for _, id := range req.GetUserIds() {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "用户ID无效")
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			validIDs = append(validIDs, id)
		}
	}

	if err := s.protectAdminUsersWithActor(ctx, actor, validIDs); err != nil {
		return nil, err
	}

	scopedCtx, scopeErr := s.resolveUserDataScopeForActor(actorCtx, actor)
	if scopeErr != nil {
		return nil, scopeErr
	}

	var users []model.User
	if err := s.svcCtx.DB.WithContext(scopedCtx).
		Where("id IN ? AND is_deleted = 0", validIDs).
		Order("id asc").
		Find(&users).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询目标用户失败")
	}
	if len(users) != len(validIDs) {
		return nil, status.Error(codes.PermissionDenied, "目标用户不存在或不在可管理范围内")
	}

	accounts := make([]string, 0, len(users))
	var frozenIDs []int64
	for _, u := range users {
		accounts = append(accounts, u.Account)
		if u.Status != 1 {
			frozenIDs = append(frozenIDs, u.ID.Int64())
		}
	}

	return &systemv1.ResolveUnlockUsersResponse{
		TenantId:      tenant.FromTenant(ctx),
		Accounts:      accounts,
		FrozenUserIds: frozenIDs,
	}, nil
}

// ListUsualLogs 分页查询当前租户通用业务日志 (blade_log_usual)。
func (s *SystemServer) ListUsualLogs(ctx context.Context, req *systemv1.ListUsualLogsRequest) (*systemv1.ListUsualLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	var startAt, endAt *time.Time
	if raw := strings.TrimSpace(req.GetStartTime()); raw != "" {
		parsed, err := parseLogFilterTime(raw, false)
		if err != nil {
			return nil, err
		}
		startAt = &parsed
	}
	if raw := strings.TrimSpace(req.GetEndTime()); raw != "" {
		parsed, err := parseLogFilterTime(raw, true)
		if err != nil {
			return nil, err
		}
		endAt = &parsed
	}

	if !sysHasTable(s.svcCtx.DB, &model.UsualLog{}, "blade_log_usual") {
		return &systemv1.ListUsualLogsResponse{
			Records: []*systemv1.UsualLogInfo{},
			Total:   0,
			Size:    size,
			Current: current,
		}, nil
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.UsualLog{})
	if svcID := strings.TrimSpace(req.GetServiceId()); svcID != "" {
		query = query.Where(`service_id LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(svcID)+"%")
	}
	if host := strings.TrimSpace(req.GetServerHost()); host != "" {
		query = query.Where(`server_host LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(host)+"%")
	}
	if level := strings.TrimSpace(req.GetLogLevel()); level != "" {
		query = query.Where("log_level = ?", strings.ToUpper(level))
	}
	if logID := strings.TrimSpace(req.GetLogId()); logID != "" {
		query = query.Where(`log_id LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(logID)+"%")
	}
	if uri := strings.TrimSpace(req.GetRequestUri()); uri != "" {
		query = query.Where(`request_uri LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(uri)+"%")
	}
	if startAt != nil {
		query = query.Where("create_time >= ?", *startAt)
	}
	if endAt != nil {
		query = query.Where("create_time <= ?", *endAt)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		batch4aLogger.Error(ctx, "count usual logs failed",
			logger.Event("system.usual_log.count_failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "查询通用日志总数失败")
	}

	var rows []model.UsualLog
	if total > 0 {
		offset := int((current - 1) * size)
		if err := query.Order("create_time desc, id desc").Offset(offset).Limit(int(size)).Find(&rows).Error; err != nil {
			batch4aLogger.Error(ctx, "list usual logs failed",
				logger.Event("system.usual_log.list_failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "查询通用日志列表失败")
		}
	}

	records := make([]*systemv1.UsualLogInfo, 0, len(rows))
	for i := range rows {
		records = append(records, toUsualLogInfo(&rows[i]))
	}
	return &systemv1.ListUsualLogsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetUsualLog 按主键查询当前租户下的单条通用业务日志详情。
func (s *SystemServer) GetUsualLog(ctx context.Context, req *systemv1.GetUsualLogRequest) (*systemv1.GetUsualLogResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "日志ID无效")
	}
	if !sysHasTable(s.svcCtx.DB, &model.UsualLog{}, "blade_log_usual") {
		return nil, status.Error(codes.NotFound, "日志记录不存在")
	}

	var row model.UsualLog
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("id = ? AND tenant_id = ?", req.GetId(), tenant.FromTenant(ctx)).
		First(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "日志记录不存在")
		}
		return nil, status.Error(codes.Internal, "查询通用日志详情失败")
	}
	return &systemv1.GetUsualLogResponse{
		Log: toUsualLogInfo(&row),
	}, nil
}

// ReportUsualLogs 接收已认证前端批量上报的受控通用/错误日志，强制校验批次大小、字段白名单与敏感凭据脱敏。
func (s *SystemServer) ReportUsualLogs(ctx context.Context, req *systemv1.ReportUsualLogsRequest) (*systemv1.ReportUsualLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "上报日志需要有效登录身份")
	}
	if req == nil || len(req.GetLogs()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "上报日志列表不能为空")
	}
	if len(req.GetLogs()) > maxClientLogBatchSize {
		return nil, status.Error(codes.InvalidArgument, "单次最多上报 50 条日志记录")
	}

	tenantID := tenant.FromTenant(ctx)
	clientIP := truncateRunes(strings.TrimSpace(req.GetClientIp()), 64)
	userAgent := sanitizeClientLogText(req.GetUserAgent(), 500)
	traceID := trace.TraceIDFromContext(ctx)

	records := make([]model.UsualLog, 0, len(req.GetLogs()))
	now := time.Now().UTC()
	for idx, item := range req.GetLogs() {
		if item == nil {
			continue
		}
		msg := sanitizeClientLogText(item.GetMessage(), maxClientLogMsgLen)
		stack := sanitizeClientLogText(item.GetStack(), maxClientLogStackLen)
		info := sanitizeClientLogText(item.GetInfo(), maxClientLogInfoLen)
		rawURL := strings.TrimSpace(item.GetUrl())
		if msg == "" && stack == "" && info == "" {
			continue
		}

		level := normalizeLogLevel(item.GetType())
		host, reqURI := parseSanitizedURL(rawURL)
		logData := sanitizeClientLogText(item.GetTime(), 64)
		if logData == "" {
			logData = now.Format(time.RFC3339)
		}
		if msg != "" {
			logData = truncateRunes(logData+" | "+msg, 500)
		}

		paramsPayload := map[string]string{
			"message": msg,
			"info":    info,
			"stack":   stack,
			"time":    sanitizeClientLogText(item.GetTime(), 64),
		}
		paramsBytes, _ := json.Marshal(paramsPayload)

		logID := traceID
		if logID == "" {
			logID = snowflake.NextID().String()
		}

		records = append(records, model.UsualLog{
			ID:         snowflake.NextID(),
			TenantID:   tenantID,
			ServiceID:  "saber-web",
			ServerHost: host,
			ServerIP:   clientIP,
			Env:        "web",
			LogLevel:   level,
			LogID:      logID,
			LogData:    logData,
			Method:     "CLIENT",
			RequestURI: reqURI,
			UserAgent:  userAgent,
			Params:     string(paramsBytes),
			CreateUser: snowflake.ID(claims.UserID),
			Account:    claims.Account,
			CreateTime: now.Add(time.Duration(idx) * time.Millisecond),
		})
	}

	if len(records) == 0 {
		return nil, status.Error(codes.InvalidArgument, "无有效日志记录可上报")
	}

	if err := s.svcCtx.DB.WithContext(ctx).Create(&records).Error; err != nil {
		batch4aLogger.Error(ctx, "persist reported usual logs failed",
			logger.Event("system.usual_log.report_failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "保存上报日志失败")
	}

	return &systemv1.ReportUsualLogsResponse{
		Accepted: int64(len(records)),
	}, nil
}

func toUsualLogInfo(row *model.UsualLog) *systemv1.UsualLogInfo {
	createTime := formatLogTimeRFC3339(row.CreateTime)
	logData := row.LogData
	if strings.TrimSpace(logData) == "" {
		logData = createTime
	}
	return &systemv1.UsualLogInfo{
		Id:         row.ID.Int64(),
		TenantId:   row.TenantID,
		ServiceId:  row.ServiceID,
		ServerHost: row.ServerHost,
		ServerIp:   row.ServerIP,
		Env:        row.Env,
		LogLevel:   row.LogLevel,
		LogId:      row.LogID,
		LogData:    logData,
		Method:     row.Method,
		RequestUri: row.RequestURI,
		UserAgent:  row.UserAgent,
		Params:     row.Params,
		CreateUser: row.CreateUser.Int64(),
		Account:    row.Account,
		CreateTime: createTime,
	}
}

func normalizeLogLevel(rawType string) string {
	upper := strings.ToUpper(strings.TrimSpace(rawType))
	switch upper {
	case "ERROR", "ERR", "FATAL", "EXCEPTION":
		return "ERROR"
	case "WARN", "WARNING":
		return "WARN"
	default:
		return "INFO"
	}
}

func parseSanitizedURL(rawURL string) (string, string) {
	cleaned := sanitizeClientLogText(rawURL, maxClientLogURLLen)
	if cleaned == "" {
		return "saber-client", "/"
	}
	parsed, err := url.Parse(cleaned)
	if err != nil {
		return "saber-client", truncateRunes(cleaned, maxClientLogURLLen)
	}
	host := strings.TrimSpace(parsed.Host)
	if host == "" {
		host = "saber-client"
	}
	uri := parsed.Path
	if uri == "" {
		uri = "/"
	}
	if parsed.RawQuery != "" {
		uri = uri + "?" + urlQuerySecretRegex.ReplaceAllString("?"+parsed.RawQuery, "${1}******")[1:]
	}
	if parsed.Fragment != "" {
		frag := urlQuerySecretRegex.ReplaceAllString(parsed.Fragment, "${1}******")
		uri = uri + "#" + frag
	}
	return truncateRunes(host, 128), truncateRunes(uri, maxClientLogURLLen)
}

func sanitizeClientLogText(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		trimmed = auditlog.MaskJSON([]byte(trimmed))
	}
	masked := bearerTokenPattern.ReplaceAllString(trimmed, "Bearer ******")
	masked = jwtCompactPattern.ReplaceAllString(masked, "******")
	masked = urlQuerySecretRegex.ReplaceAllString(masked, "${1}******")
	masked = kvSecretRegex.ReplaceAllString(masked, "${1}${2}******")
	return truncateRunes(masked, maxRunes)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}

// ListTopMenus 分页查询当前租户下的顶部导航菜单分组列表。
func (s *SystemServer) ListTopMenus(ctx context.Context, req *systemv1.ListTopMenusRequest) (*systemv1.ListTopMenusResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	if !sysHasTable(s.svcCtx.DB, &model.TopMenu{}, "blade_top_menu") {
		return &systemv1.ListTopMenusResponse{
			Records: []*systemv1.TopMenuInfo{},
			Total:   0,
			Size:    size,
			Current: current,
		}, nil
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.TopMenu{}).Where("is_deleted = 0")
	if name := strings.TrimSpace(req.GetName()); name != "" {
		query = query.Where("name LIKE ?", "%"+name+"%")
	}
	if code := strings.TrimSpace(req.GetCode()); code != "" {
		query = query.Where("code LIKE ?", "%"+code+"%")
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部菜单总数失败")
	}

	var rows []model.TopMenu
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, id asc").Offset(offset).Limit(int(size)).Find(&rows).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部菜单列表失败")
	}

	records := make([]*systemv1.TopMenuInfo, 0, len(rows))
	for i := range rows {
		records = append(records, toTopMenuInfo(&rows[i]))
	}
	return &systemv1.ListTopMenusResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetTopMenuDetail 按主键查询当前租户下的顶部菜单分组详情。
func (s *SystemServer) GetTopMenuDetail(ctx context.Context, req *systemv1.GetTopMenuDetailRequest) (*systemv1.GetTopMenuDetailResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "顶部菜单ID无效")
	}
	var row model.TopMenu
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.GetId()).First(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "顶部菜单不存在")
		}
		return nil, status.Error(codes.Internal, "查询顶部菜单详情失败")
	}
	return &systemv1.GetTopMenuDetailResponse{
		TopMenu: toTopMenuInfo(&row),
	}, nil
}

// SaveTopMenu 新增或修改当前租户的顶部导航菜单分组。
func (s *SystemServer) SaveTopMenu(ctx context.Context, req *systemv1.SaveTopMenuRequest) (*systemv1.SaveTopMenuResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "请求参数不能为空", "Request parameters are required"))
	}

	actor, err := s.currentActor(ctx)
	if err != nil {
		return nil, err
	}
	requiredPerm := "topmenu:add"
	if req.GetId() > 0 {
		requiredPerm = "topmenu:edit"
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) && !hasPermission(actor.Permissions, requiredPerm) {
		return nil, status.Error(codes.PermissionDenied, "无权维护顶部菜单分组")
	}

	code := strings.TrimSpace(req.GetCode())
	name := strings.TrimSpace(req.GetName())
	source := strings.TrimSpace(req.GetSource())
	path := strings.TrimSpace(req.GetPath())
	sortVal := int(req.GetSort())
	if sortVal <= 0 {
		sortVal = 1
	}
	if code == "" || name == "" {
		return nil, status.Error(codes.InvalidArgument, "顶部菜单名称和编号不能为空")
	}
	if source == "" {
		return nil, status.Error(codes.InvalidArgument, "顶部菜单图标不能为空")
	}
	if len(code) > 100 || len([]rune(name)) > 100 || len(path) > 255 {
		return nil, status.Error(codes.InvalidArgument, "顶部菜单字段长度超出限制")
	}

	if req.GetId() <= 0 {
		var dupCount int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.TopMenu{}).
			Where("code = ? AND is_deleted = 0", code).
			Count(&dupCount).Error; err != nil {
			return nil, status.Error(codes.Internal, "检查顶部菜单编号失败")
		}
		if dupCount > 0 {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "当前租户下该顶部菜单编号已存在"))
		}

		entity := model.TopMenu{
			ID:     snowflake.NextID(),
			Code:   code,
			Name:   name,
			Source: source,
			Path:   path,
			Sort:   sortVal,
			Status: 1,
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&entity).Error; err != nil {
			return nil, status.Error(codes.Internal, "创建顶部菜单分组失败")
		}
		return &systemv1.SaveTopMenuResponse{Id: entity.ID.Int64()}, nil
	}

	var existing model.TopMenu
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.GetId()).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "顶部菜单不存在")
		}
		return nil, status.Error(codes.Internal, "查询顶部菜单失败")
	}

	var dupCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.TopMenu{}).
		Where("code = ? AND id <> ? AND is_deleted = 0", code, req.GetId()).
		Count(&dupCount).Error; err != nil {
		return nil, status.Error(codes.Internal, "检查顶部菜单编号失败")
	}
	if dupCount > 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "当前租户下该顶部菜单编号已存在"))
	}

	updates := map[string]any{
		"code":   code,
		"name":   name,
		"source": source,
		"path":   path,
		"sort":   sortVal,
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.TopMenu{}).
		Where("id = ? AND is_deleted = 0", req.GetId()).
		Updates(updates).Error; err != nil {
		return nil, status.Error(codes.Internal, "更新顶部菜单分组失败")
	}
	return &systemv1.SaveTopMenuResponse{Id: existing.ID.Int64()}, nil
}

// DeleteTopMenus 批量逻辑删除当前租户的顶部导航菜单分组并清理其菜单关联。
func (s *SystemServer) DeleteTopMenus(ctx context.Context, req *systemv1.DeleteTopMenusRequest) (*systemv1.DeleteTopMenusResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetIds()) == 0 {
		return &systemv1.DeleteTopMenusResponse{Affected: 0}, nil
	}

	actor, err := s.currentActor(ctx)
	if err != nil {
		return nil, err
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) && !hasPermission(actor.Permissions, "topmenu:delete") {
		return nil, status.Error(codes.PermissionDenied, "无权删除顶部菜单分组")
	}

	var affected int64
	txErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&model.TopMenu{}).Where("id IN ? AND is_deleted = 0", req.GetIds()).Update("is_deleted", 1)
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected > 0 && sysHasTable(tx, &model.TopMenuSetting{}, "blade_top_menu_setting") {
			if err := tx.Where("top_menu_id IN ?", req.GetIds()).Delete(&model.TopMenuSetting{}).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if txErr != nil {
		return nil, status.Error(codes.Internal, "删除顶部菜单分组失败")
	}
	return &systemv1.DeleteTopMenusResponse{Affected: affected}, nil
}

// GetTopMenuGrantTree 获取可分配给顶部菜单分组的菜单树（category=1；非超管仅返回本人已获授权的菜单节点）。
func (s *SystemServer) GetTopMenuGrantTree(ctx context.Context, _ *systemv1.GetTopMenuGrantTreeRequest) (*systemv1.GetTopMenuGrantTreeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	actor, err := s.currentActor(ctx)
	if err != nil {
		return nil, err
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) &&
		!hasPermission(actor.Permissions, "topmenu:setting") &&
		!hasPermission(actor.Permissions, "role:grant") &&
		!hasPermission(actor.Permissions, "menu:list") {
		return nil, status.Error(codes.PermissionDenied, "无权获取顶部菜单授权树")
	}

	if isSuperAdmin(strings.Join(actor.Roles, ",")) {
		var menus []model.Menu
		if err := s.svcCtx.DB.WithContext(ctx).
			Where("category = 1 AND is_deleted = 0").
			Order("sort asc, id asc").
			Find(&menus).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询菜单树失败")
		}
		isPlatformTenant := tenant.FromTenant(ctx) == tenant.DefaultTenantID
		var excludedMenus, emptyBaseMenus map[int64]bool
		if !isPlatformTenant {
			var exErr error
			excludedMenus, emptyBaseMenus, exErr = s.loadPlatformExclusiveMenuFilter(ctx)
			if exErr != nil {
				return nil, exErr
			}
		}
		out := make([]*systemv1.MenuInfo, 0, len(menus))
		for i := range menus {
			if !isPlatformTenant && (excludedMenus[menus[i].ID.Int64()] || emptyBaseMenus[menus[i].ID.Int64()] || isPlatformExclusiveMenuItem(menus[i])) {
				continue
			}
			out = append(out, toMenuInfo(&menus[i]))
		}
		if !isPlatformTenant {
			out = pruneEmptyBaseMenuGroup(out)
		}
		return &systemv1.GetTopMenuGrantTreeResponse{Menu: out}, nil
	}

	routesResp, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{
		UserId: actor.GetUser().GetId(),
	})
	if err != nil {
		return nil, err
	}
	return &systemv1.GetTopMenuGrantTreeResponse{
		Menu: routesResp.GetRoutes(),
	}, nil
}

// GetTopMenuMenuIds 查询当前租户指定顶部菜单分组已关联的菜单 ID 列表。
func (s *SystemServer) GetTopMenuMenuIds(ctx context.Context, req *systemv1.GetTopMenuMenuIdsRequest) (*systemv1.GetTopMenuMenuIdsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetTopMenuIds()) == 0 {
		return &systemv1.GetTopMenuMenuIdsResponse{MenuIds: []int64{}}, nil
	}

	var topMenus []model.TopMenu
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("id IN ? AND is_deleted = 0", req.GetTopMenuIds()).
		Find(&topMenus).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部菜单分组失败")
	}
	if len(topMenus) == 0 {
		return nil, status.Error(codes.NotFound, "顶部菜单分组不存在或不属于当前租户")
	}

	var settings []model.TopMenuSetting
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("top_menu_id IN ?", req.GetTopMenuIds()).
		Order("id asc").
		Find(&settings).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部菜单关联失败")
	}

	seen := make(map[int64]struct{}, len(settings))
	candidateIDs := make([]int64, 0, len(settings))
	for _, st := range settings {
		mid := st.MenuID.Int64()
		if mid > 0 {
			if _, ok := seen[mid]; !ok {
				seen[mid] = struct{}{}
				candidateIDs = append(candidateIDs, mid)
			}
		}
	}
	if len(candidateIDs) == 0 {
		return &systemv1.GetTopMenuMenuIdsResponse{MenuIds: []int64{}}, nil
	}

	var activeMenus []model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).
		Select("id").
		Where("id IN ? AND category = 1 AND is_deleted = 0", candidateIDs).
		Find(&activeMenus).Error; err != nil {
		return nil, status.Error(codes.Internal, "校验关联菜单失败")
	}
	activeSet := make(map[int64]bool, len(activeMenus))
	for _, m := range activeMenus {
		activeSet[m.ID.Int64()] = true
	}

	menuIDs := make([]int64, 0, len(activeMenus))
	for _, id := range candidateIDs {
		if activeSet[id] {
			menuIDs = append(menuIDs, id)
		}
	}
	return &systemv1.GetTopMenuMenuIdsResponse{MenuIds: menuIDs}, nil
}

// GrantTopMenus 为当前租户的顶部菜单分组配置关联菜单范围（非超管仅允许配置本人已获授权的菜单）。
func (s *SystemServer) GrantTopMenus(ctx context.Context, req *systemv1.GrantTopMenusRequest) (*systemv1.GrantTopMenusResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetTopMenuIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "顶部菜单ID列表不能为空")
	}

	actor, err := s.currentActor(ctx)
	if err != nil {
		return nil, err
	}
	admin := isSuperAdmin(strings.Join(actor.Roles, ","))
	if !admin && !hasPermission(actor.Permissions, "topmenu:setting") {
		return nil, status.Error(codes.PermissionDenied, "无权配置顶部菜单关联")
	}

	seenTop := make(map[int64]struct{}, len(req.GetTopMenuIds()))
	topIDs := make([]int64, 0, len(req.GetTopMenuIds()))
	for _, id := range req.GetTopMenuIds() {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "顶部菜单ID无效")
		}
		if _, ok := seenTop[id]; !ok {
			seenTop[id] = struct{}{}
			topIDs = append(topIDs, id)
		}
	}

	var topCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.TopMenu{}).
		Where("id IN ? AND is_deleted = 0", topIDs).
		Count(&topCount).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部菜单分组失败")
	}
	if topCount != int64(len(topIDs)) {
		return nil, status.Error(codes.InvalidArgument, "顶部菜单分组不存在或不属于当前租户")
	}

	seenMenu := make(map[int64]struct{}, len(req.GetMenuIds()))
	menuIDs := make([]int64, 0, len(req.GetMenuIds()))
	for _, id := range req.GetMenuIds() {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "菜单ID无效")
		}
		if _, ok := seenMenu[id]; !ok {
			seenMenu[id] = struct{}{}
			menuIDs = append(menuIDs, id)
		}
	}

	if len(menuIDs) > 0 {
		var menus []model.Menu
		if err := s.svcCtx.DB.WithContext(ctx).
			Where("id IN ? AND category = 1 AND is_deleted = 0", menuIDs).
			Find(&menus).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询关联菜单失败")
		}
		if len(menus) != len(menuIDs) {
			return nil, status.Error(codes.InvalidArgument, "存在无效或已删除的关联菜单")
		}

		if !admin {
			routesResp, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{
				UserId: actor.GetUser().GetId(),
			})
			if err != nil {
				return nil, err
			}
			ownedMenuSet := make(map[int64]bool, len(routesResp.GetRoutes()))
			for _, m := range routesResp.GetRoutes() {
				ownedMenuSet[m.GetId()] = true
			}
			for _, mid := range menuIDs {
				if !ownedMenuSet[mid] {
					return nil, status.Error(codes.PermissionDenied, "不能将本人未获授权的菜单配置到顶部菜单分组")
				}
			}
		}
	}

	txErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("top_menu_id IN ?", topIDs).Delete(&model.TopMenuSetting{}).Error; err != nil {
			return err
		}
		if len(menuIDs) == 0 {
			return nil
		}
		records := make([]model.TopMenuSetting, 0, len(topIDs)*len(menuIDs))
		for _, tid := range topIDs {
			for _, mid := range menuIDs {
				records = append(records, model.TopMenuSetting{
					ID:        snowflake.NextID(),
					TopMenuID: snowflake.ID(tid),
					MenuID:    snowflake.ID(mid),
				})
			}
		}
		return tx.Create(&records).Error
	})
	if txErr != nil {
		return nil, status.Error(codes.Internal, "保存顶部菜单关联失败")
	}

	return &systemv1.GrantTopMenusResponse{Success: true}, nil
}

// GetUserTopMenus 获取当前用户可见的顶部导航分组列表（仅返回与当前用户角色已授菜单存在非空有效交集的分组）。
func (s *SystemServer) GetUserTopMenus(ctx context.Context, req *systemv1.GetUserTopMenusRequest) (*systemv1.GetUserTopMenusResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if !sysHasTable(s.svcCtx.DB, &model.TopMenu{}, "blade_top_menu") || !sysHasTable(s.svcCtx.DB, &model.TopMenuSetting{}, "blade_top_menu_setting") {
		return &systemv1.GetUserTopMenusResponse{List: []*systemv1.TopMenuInfo{}}, nil
	}

	var topMenus []model.TopMenu
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("is_deleted = 0 AND status = 1").
		Order("sort asc, id asc").
		Find(&topMenus).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部导航分组失败")
	}
	if len(topMenus) == 0 {
		return &systemv1.GetUserTopMenusResponse{List: []*systemv1.TopMenuInfo{}}, nil
	}

	routesResp, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{
		UserId:  req.GetUserId(),
		RoleIds: req.GetRoleIds(),
	})
	if err != nil {
		return nil, err
	}
	authorizedRoutes := routesResp.GetRoutes()
	if len(authorizedRoutes) == 0 {
		return &systemv1.GetUserTopMenusResponse{List: []*systemv1.TopMenuInfo{}}, nil
	}

	topIDs := make([]int64, len(topMenus))
	for i := range topMenus {
		topIDs[i] = topMenus[i].ID.Int64()
	}
	authSet := make(map[int64]struct{}, len(authorizedRoutes))
	for _, r := range authorizedRoutes {
		if r != nil {
			authSet[r.GetId()] = struct{}{}
		}
	}
	var settings []model.TopMenuSetting
	if err := s.svcCtx.DB.WithContext(ctx).
		Select("top_menu_id", "menu_id").
		Where("top_menu_id IN ?", topIDs).
		Find(&settings).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部菜单关联失败")
	}
	visibleSet := make(map[int64]bool, len(topMenus))
	for _, st := range settings {
		if _, ok := authSet[st.MenuID.Int64()]; ok {
			visibleSet[st.TopMenuID.Int64()] = true
		}
	}
	visibleGroups := make([]*systemv1.TopMenuInfo, 0, len(topMenus))
	for i := range topMenus {
		if visibleSet[topMenus[i].ID.Int64()] {
			visibleGroups = append(visibleGroups, toTopMenuInfo(&topMenus[i]))
		}
	}
	return &systemv1.GetUserTopMenusResponse{List: visibleGroups}, nil
}

// filterRoutesByTopMenu 计算当前用户已授权路由集合与指定顶部菜单分组的交集（自动保留已授权的祖先/后代连通链，绝不扩权未授菜单）。
func (s *SystemServer) filterRoutesByTopMenu(
	ctx context.Context,
	topMenuID int64,
	authorizedRoutes []*systemv1.MenuInfo,
) ([]*systemv1.MenuInfo, error) {
	if topMenuID <= 0 || len(authorizedRoutes) == 0 {
		return []*systemv1.MenuInfo{}, nil
	}
	if !sysHasTable(s.svcCtx.DB, &model.TopMenu{}, "blade_top_menu") || !sysHasTable(s.svcCtx.DB, &model.TopMenuSetting{}, "blade_top_menu_setting") {
		return []*systemv1.MenuInfo{}, nil
	}

	var group model.TopMenu
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("id = ? AND is_deleted = 0 AND status = 1", topMenuID).
		First(&group).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return []*systemv1.MenuInfo{}, nil
		}
		return nil, status.Error(codes.Internal, "查询顶部菜单分组失败")
	}

	var settings []model.TopMenuSetting
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("top_menu_id = ?", topMenuID).
		Find(&settings).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询顶部菜单关联失败")
	}
	if len(settings) == 0 {
		return []*systemv1.MenuInfo{}, nil
	}

	authMap := make(map[int64]*systemv1.MenuInfo, len(authorizedRoutes))
	childrenMap := make(map[int64][]int64, len(authorizedRoutes))
	for _, r := range authorizedRoutes {
		if r == nil {
			continue
		}
		authMap[r.GetId()] = r
		childrenMap[r.GetParentId()] = append(childrenMap[r.GetParentId()], r.GetId())
	}

	selected := make(map[int64]bool)
	for _, st := range settings {
		mid := st.MenuID.Int64()
		if _, ok := authMap[mid]; ok {
			selected[mid] = true
		}
	}
	if len(selected) == 0 {
		return []*systemv1.MenuInfo{}, nil
	}

	allowed := make(map[int64]bool, len(selected)*2)
	// 1. 向下包含选中节点在已授权集合内的子孙节点（使得勾选顶级分类即可包含其下已授权子菜单）
	queue := make([]int64, 0, len(selected))
	for id := range selected {
		queue = append(queue, id)
	}
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		if allowed[curr] {
			continue
		}
		allowed[curr] = true
		for _, childID := range childrenMap[curr] {
			if !allowed[childID] {
				queue = append(queue, childID)
			}
		}
	}

	// 2. 向上回溯补齐已授权的父级目录节点（确保子菜单被选中时仍能从根挂载成树）
	seedIDs := make([]int64, 0, len(allowed))
	for id := range allowed {
		seedIDs = append(seedIDs, id)
	}
	for _, id := range seedIDs {
		curr := id
		visited := make(map[int64]bool)
		for curr > 0 && !visited[curr] {
			visited[curr] = true
			node, ok := authMap[curr]
			if !ok {
				break
			}
			allowed[curr] = true
			curr = node.GetParentId()
		}
	}

	filtered := make([]*systemv1.MenuInfo, 0, len(allowed))
	for _, r := range authorizedRoutes {
		if r != nil && allowed[r.GetId()] {
			filtered = append(filtered, r)
		}
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		if filtered[i].GetSort() != filtered[j].GetSort() {
			return filtered[i].GetSort() < filtered[j].GetSort()
		}
		return filtered[i].GetId() < filtered[j].GetId()
	})
	return filtered, nil
}

func toTopMenuInfo(row *model.TopMenu) *systemv1.TopMenuInfo {
	return &systemv1.TopMenuInfo{
		Id:       row.ID.Int64(),
		TenantId: row.TenantID,
		Code:     row.Code,
		Name:     row.Name,
		Source:   row.Source,
		Path:     row.Path,
		Sort:     int32(row.Sort),
	}
}
