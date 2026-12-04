// Package server 实现 AI 提示词管理与渲染微服务的 gRPC 服务端（工单 26–28）。
package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/ai/internal/model"
	"github.com/go-blade/services/ai/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	permPromptView         = "ai:prompt:view"
	permPromptCreate       = "ai:prompt:create"
	permPromptEdit         = "ai:prompt:edit"
	permPromptCopy         = "ai:prompt:copy"
	permPromptDelete       = "ai:prompt:delete"
	permPromptPreview      = "ai:prompt:preview"
	permPromptPublish      = "ai:prompt:publish"
	permPromptDisable      = "ai:prompt:disable"
	permPromptRollback     = "ai:prompt:rollback"
	permPromptRuntime      = "ai:prompt:runtime"
	permPromptSystemManage = "ai:prompt:system-manage"
)

// AIServer 实现 aiv1.AIServiceServer 契约。
type AIServer struct {
	aiv1.UnimplementedAIServiceServer
	svcCtx *svc.ServiceContext
}

// NewAIServer 创建并返回 AIServer 实例。
func NewAIServer(svcCtx *svc.ServiceContext) *AIServer {
	return &AIServer{svcCtx: svcCtx}
}

type promptActor struct {
	tenantID    string
	userID      int64
	isSuper     bool
	allScope    bool
	permissions map[string]bool
}

func (a *promptActor) hasPerm(code string) bool {
	if a == nil {
		return false
	}
	return a.isSuper || a.permissions[code] || a.permissions["*"] || a.permissions["*:*:*"]
}

func promptBizErr(code int) error {
	return xerr.ToGrpcError(xerr.NewCode(code))
}

func promptBizDetailErr(code int, detail string) error {
	base := xerr.MapErrMsg(code)
	if strings.TrimSpace(detail) != "" {
		base = base + "：" + strings.TrimSpace(detail)
	}
	return xerr.ToGrpcError(xerr.NewCodeError(code, base))
}

func promptParamErr(ctx context.Context, chinese, english string) error {
	return xerr.ToGrpcError(xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, chinese, english))
}

func normalizePage(current, size int64) (int64, int64) {
	if current < 1 {
		current = 1
	}
	if size < 1 {
		size = 10
	}
	if size > 500 {
		size = 500
	}
	return current, size
}

func formatPromptTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format("2006-01-02 15:04:05")
}

func isSuperAdminRole(roleNames string) bool {
	for _, r := range strings.Split(roleNames, ",") {
		lower := strings.ToLower(strings.TrimSpace(r))
		if lower == pkgmiddleware.SuperAdminRoleAdministrator || lower == pkgmiddleware.SuperAdminRoleAdmin {
			return true
		}
	}
	return false
}

func isDuplicateKeyErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "unique constraint") ||
		strings.Contains(lower, "duplicate entry") ||
		strings.Contains(lower, "unique failed")
}

func (s *AIServer) resolveActor(ctx context.Context, requiredPerm string) (*promptActor, error) {
	claims := jwt.FromClaims(ctx)
	tenantID := strings.TrimSpace(tenant.FromTenant(ctx))
	if claims == nil || claims.UserID <= 0 || tenantID == "" || claims.TenantID != tenantID {
		return nil, status.Error(codes.Unauthenticated, i18n.Text(ctx, "缺少有效身份或租户上下文", "A valid user identity and tenant are required"))
	}

	if s.svcCtx.SystemClient == nil {
		return nil, status.Error(codes.Unavailable, "系统权限服务不可用")
	}
	identity, err := s.svcCtx.SystemClient.GetUser(ctx, &systemv1.GetUserRequest{UserId: claims.UserID})
	if err != nil {
		return nil, err
	}
	if identity.GetUser().GetId() != claims.UserID || identity.GetUser().GetTenantId() != tenantID || identity.GetUser().GetStatus() != 1 {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "用户身份无效", "Invalid user identity"))
	}
	if len(identity.GetDataScopeTypes()) == 0 {
		return nil, promptBizErr(xerr.PromptDataScopeUnavailable)
	}
	actor := &promptActor{
		tenantID: tenantID, userID: claims.UserID,
		isSuper:     isSuperAdminRole(strings.Join(identity.GetRoles(), ",")),
		permissions: make(map[string]bool),
	}
	actor.allScope = actor.isSuper
	for _, scopeType := range identity.GetDataScopeTypes() {
		if scopeType == int32(database.DataScopeAll) {
			actor.allScope = true
		}
	}
	for _, permission := range identity.GetPermissions() {
		actor.permissions[permission] = true
	}

	if requiredPerm != "" && !actor.hasPerm(requiredPerm) {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无权执行当前提示词操作", "You do not have permission to perform this prompt operation"))
	}
	return actor, nil
}

func requirePromptSystemPolicy(actor *promptActor, current *model.Prompt, targetCode, targetType string, targetMode int) error {
	reserved := targetCode == ReservedPromptCodeImageReverse ||
		(current != nil && current.PromptCode == ReservedPromptCodeImageReverse)
	protected := reserved || targetType == PromptTypeSystem ||
		(current != nil && current.PromptType == PromptTypeSystem)
	if !protected {
		return nil
	}
	if !actor.hasPerm(permPromptSystemManage) || !actor.allScope {
		return promptBizErr(xerr.PromptSystemPolicyForbidden)
	}
	if reserved && (targetType != PromptTypeSystem || targetMode != PublishModeManual) {
		return promptBizErr(xerr.PromptSystemPolicyInvalid)
	}
	if current != nil && current.PromptCode == ReservedPromptCodeImageReverse && targetCode != current.PromptCode {
		return promptBizErr(xerr.PromptSystemPolicyInvalid)
	}
	return nil
}

func normalizePromptCode(ctx context.Context, raw string) (string, error) {
	code := strings.ToLower(strings.TrimSpace(raw))
	if code == "" || utf8.RuneCountInString(code) > 64 || !promptCodeRegex.MatchString(code) {
		return "", promptParamErr(ctx, "提示词编码格式不合法（仅允许小写字母、数字、下划线或连字符，最多64字符）", "Prompt code must be at most 64 characters and contain only lowercase letters, digits, underscores, or hyphens")
	}
	return code, nil
}

func normalizePromptName(ctx context.Context, raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", promptParamErr(ctx, "提示词名称不能为空", "Prompt name is required")
	}
	if utf8.RuneCountInString(name) > 100 {
		return "", promptParamErr(ctx, "提示词名称长度不能超过100个字符", "Prompt name must be at most 100 characters long")
	}
	return name, nil
}

func requirePromptType(raw string) (string, error) {
	code := strings.TrimSpace(raw)
	if _, ok := promptTypeLabel(code); !ok {
		return "", promptBizErr(xerr.PromptTypeInvalid)
	}
	return code, nil
}

func requirePublishMode(mode int32) (int, error) {
	m := int(mode)
	if _, ok := publishModeLabel(m); !ok {
		return 0, promptBizErr(xerr.PromptPublishModeInvalid)
	}
	return m, nil
}

func firstValidationIssueText(issues []*aiv1.PromptValidationIssue) string {
	if len(issues) == 0 {
		return ""
	}
	issue := issues[0]
	target := strings.TrimSpace(issue.GetVariableName())
	if target == "" {
		target = strings.TrimSpace(issue.GetField())
	}
	if target == "" {
		return issue.GetMessage()
	}
	return fmt.Sprintf("%s %s", target, issue.GetMessage())
}

func buildPromptActions(actor *promptActor, p *model.Prompt, hasHistory bool) *aiv1.PromptActionState {
	policyAllowed := requirePromptSystemPolicy(actor, p, p.PromptCode, p.PromptType, p.PublishMode) == nil
	removable := policyAllowed && actor.hasPerm(permPromptDelete) && p.CurrentVersionID == nil && !hasHistory
	publishable := policyAllowed && actor.hasPerm(permPromptPublish) && p.PublishMode == PublishModeManual
	disableable := policyAllowed && actor.hasPerm(permPromptDisable) && p.CurrentVersionID != nil && p.Status != PromptStatusDisabled
	return &aiv1.PromptActionState{
		Editable:     policyAllowed && actor.hasPerm(permPromptEdit),
		Removable:    removable,
		Publishable:  publishable,
		Disableable:  disableable,
		Rollbackable: policyAllowed && actor.hasPerm(permPromptRollback) && hasHistory,
	}
}

func toPromptSummaryInfo(actor *promptActor, p *model.Prompt, hasHistory bool) *aiv1.PromptSummaryInfo {
	typeName, _ := promptTypeLabel(p.PromptType)
	modeName, _ := publishModeLabel(p.PublishMode)
	return &aiv1.PromptSummaryInfo{
		Id:               p.ID.Int64(),
		PromptCode:       p.PromptCode,
		PromptName:       p.PromptName,
		PromptType:       p.PromptType,
		PromptTypeName:   typeName,
		PublishMode:      int32(p.PublishMode),
		PublishModeName:  modeName,
		Status:           int32(p.Status),
		StatusName:       promptStatusLabel(p.Status),
		CurrentVersionNo: int32(p.CurrentVersionNo),
		DraftDirty:       p.DraftDirty != 0,
		LockVersion:      p.LockVersion,
		CreateUser:       p.CreateUser.Int64(),
		UpdateUser:       p.UpdateUser.Int64(),
		CreateTime:       formatPromptTime(p.CreateTime),
		UpdateTime:       formatPromptTime(p.UpdateTime),
		Actions:          buildPromptActions(actor, p, hasHistory),
	}
}

func toPromptVersionInfo(v *model.PromptVersion) *aiv1.PromptVersionInfo {
	if v == nil {
		return nil
	}
	typeName, _ := promptTypeLabel(v.PromptType)
	var srcVerID int64
	if v.SourceVersionID != nil {
		srcVerID = *v.SourceVersionID
	}
	var srcDraftRev int64
	if v.SourceDraftRevision != nil {
		srcDraftRev = *v.SourceDraftRevision
	}
	return &aiv1.PromptVersionInfo{
		Id:                  v.ID.Int64(),
		PromptId:            v.PromptID.Int64(),
		VersionNo:           int32(v.VersionNo),
		PromptCode:          v.PromptCode,
		PromptName:          v.PromptName,
		PromptType:          v.PromptType,
		PromptTypeName:      typeName,
		FixedInstruction:    v.FixedInstruction,
		UserTemplate:        v.UserTemplate,
		VariablesJson:       v.VariableSchema,
		SourceType:          int32(v.SourceType),
		SourceTypeName:      versionSourceLabel(v.SourceType),
		SourceVersionId:     srcVerID,
		SourceDraftRevision: srcDraftRev,
		ContentHash:         v.ContentHash,
		ChangeNote:          v.ChangeNote,
		PublishUser:         v.PublishUser.Int64(),
		PublishTime:         formatPromptTime(v.PublishTime),
	}
}

func toPromptMutationResponse(
	p *model.Prompt,
	promptType string,
	versionID int64,
	versionNo int32,
	warnings []*aiv1.PromptValidationIssue,
) *aiv1.PromptMutationResponse {
	typeName, _ := promptTypeLabel(promptType)
	modeName, _ := publishModeLabel(p.PublishMode)
	if warnings == nil {
		warnings = make([]*aiv1.PromptValidationIssue, 0)
	}
	return &aiv1.PromptMutationResponse{
		Id:              p.ID.Int64(),
		PromptType:      promptType,
		PromptTypeName:  typeName,
		PublishMode:     int32(p.PublishMode),
		PublishModeName: modeName,
		Status:          int32(p.Status),
		LockVersion:     p.LockVersion,
		DraftRevision:   p.DraftRevision,
		VersionId:       versionID,
		VersionNo:       versionNo,
		Warnings:        warnings,
	}
}

func (s *AIServer) loadScopedPrompt(ctx context.Context, db *gorm.DB, actor *promptActor, id int64) (*model.Prompt, error) {
	if id <= 0 {
		return nil, promptParamErr(ctx, "提示词ID必须为正整数", "Prompt ID must be a positive integer")
	}
	query := db.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0", actor.tenantID, id)
	if !actor.allScope {
		query = query.Where("create_user = ?", actor.userID)
	}
	var prompt model.Prompt
	if err := query.First(&prompt).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, promptBizErr(xerr.PromptNotFound)
		}
		return nil, err
	}
	return &prompt, nil
}

func (s *AIServer) lockAndVerifyPrompt(tx *gorm.DB, accessible *model.Prompt, expectedLockVersion int64) (*model.Prompt, error) {
	var locked model.Prompt
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("tenant_id = ? AND id = ? AND is_deleted = 0", accessible.TenantID, accessible.ID).
		First(&locked).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, promptBizErr(xerr.PromptNotFound)
		}
		return nil, err
	}
	if locked.CreateUser != accessible.CreateUser {
		return nil, promptBizErr(xerr.PromptNotFound)
	}
	if locked.LockVersion != expectedLockVersion {
		return nil, promptBizErr(xerr.PromptConflict)
	}
	return &locked, nil
}

func buildPromptVersionFromDraft(
	prompt *model.Prompt,
	versionNo int,
	sourceType int,
	sourceDraftRev int64,
	note string,
	publishUser int64,
	now time.Time,
) model.PromptVersion {
	rev := sourceDraftRev
	return model.PromptVersion{
		ID:                  snowflake.ID(snowflake.GenID()),
		TenantID:            prompt.TenantID,
		PromptID:            prompt.ID,
		VersionNo:           versionNo,
		PromptCode:          prompt.PromptCode,
		PromptName:          prompt.PromptName,
		PromptType:          prompt.PromptType,
		FixedInstruction:    prompt.FixedInstruction,
		UserTemplate:        prompt.UserTemplate,
		VariableSchema:      prompt.VariableSchema,
		SourceType:          sourceType,
		SourceDraftRevision: &rev,
		ContentHash: calculatePromptContentHash(
			prompt.PromptCode,
			prompt.PromptName,
			prompt.PromptType,
			prompt.FixedInstruction,
			prompt.UserTemplate,
			prompt.VariableSchema,
		),
		ChangeNote:  strings.TrimSpace(note),
		PublishUser: snowflake.ID(publishUser),
		PublishTime: now,
		Status:      1,
		IsDeleted:   0,
		CreateUser:  snowflake.ID(publishUser),
		UpdateUser:  snowflake.ID(publishUser),
		CreateTime:  now,
		UpdateTime:  now,
	}
}

func buildPromptVersionFromHistory(
	target *model.PromptVersion,
	promptID snowflake.ID,
	versionNo int,
	note string,
	publishUser int64,
	now time.Time,
) model.PromptVersion {
	srcVerID := target.ID.Int64()
	return model.PromptVersion{
		ID:               snowflake.ID(snowflake.GenID()),
		TenantID:         target.TenantID,
		PromptID:         promptID,
		VersionNo:        versionNo,
		PromptCode:       target.PromptCode,
		PromptName:       target.PromptName,
		PromptType:       target.PromptType,
		FixedInstruction: target.FixedInstruction,
		UserTemplate:     target.UserTemplate,
		VariableSchema:   target.VariableSchema,
		SourceType:       VersionSourceRollback,
		SourceVersionID:  &srcVerID,
		ContentHash: calculatePromptContentHash(
			target.PromptCode,
			target.PromptName,
			target.PromptType,
			target.FixedInstruction,
			target.UserTemplate,
			target.VariableSchema,
		),
		ChangeNote:  strings.TrimSpace(note),
		PublishUser: snowflake.ID(publishUser),
		PublishTime: now,
		Status:      1,
		IsDeleted:   0,
		CreateUser:  snowflake.ID(publishUser),
		UpdateUser:  snowflake.ID(publishUser),
		CreateTime:  now,
		UpdateTime:  now,
	}
}

// ListPrompts 分页查询当前租户及可见范围内的提示词列表。
func (s *AIServer) ListPrompts(ctx context.Context, req *aiv1.ListPromptsRequest) (*aiv1.ListPromptsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptView)
	if err != nil {
		return nil, err
	}

	var filterType string
	if req != nil && strings.TrimSpace(req.GetPromptType()) != "" {
		filterType, err = requirePromptType(req.GetPromptType())
		if err != nil {
			return nil, err
		}
	}
	var filterMode int
	if req != nil && req.GetPublishMode() != 0 {
		filterMode, err = requirePublishMode(req.GetPublishMode())
		if err != nil {
			return nil, err
		}
	}
	if req != nil && req.GetHasStatus() {
		st := req.GetStatus()
		if st != PromptStatusDraft && st != PromptStatusPublished && st != PromptStatusDisabled {
			return nil, promptParamErr(ctx, "提示词状态过滤值无效", "Invalid prompt status filter")
		}
	}

	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Prompt{}).
		Where("tenant_id = ? AND is_deleted = 0", actor.tenantID)
	if !actor.allScope {
		query = query.Where("create_user = ?", actor.userID)
	}
	if name := strings.TrimSpace(req.GetName()); name != "" {
		query = query.Where("prompt_name LIKE ?", "%"+name+"%")
	}
	if code := strings.ToLower(strings.TrimSpace(req.GetCode())); code != "" {
		query = query.Where("prompt_code LIKE ?", "%"+code+"%")
	}
	if req.GetHasStatus() {
		query = query.Where("status = ?", req.GetStatus())
	}
	if filterType != "" {
		query = query.Where("prompt_type = ?", filterType)
	}
	if filterMode != 0 {
		query = query.Where("publish_mode = ?", filterMode)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count prompts failed: %v", err)
		return nil, status.Error(codes.Internal, "count prompts failed")
	}

	var prompts []model.Prompt
	offset := int((current - 1) * size)
	if err := query.Order("update_time desc, id desc").Offset(offset).Limit(int(size)).Find(&prompts).Error; err != nil {
		logx.WithContext(ctx).Errorf("list prompts failed: %v", err)
		return nil, status.Error(codes.Internal, "list prompts failed")
	}

	records := make([]*aiv1.PromptSummaryInfo, 0, len(prompts))
	for i := range prompts {
		p := &prompts[i]
		hasHistory := p.CurrentVersionNo > 0 || p.CurrentVersionID != nil
		records = append(records, toPromptSummaryInfo(actor, p, hasHistory))
	}

	return &aiv1.ListPromptsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetPromptDetail 查询当前租户及可见范围内的提示词完整草稿与生效版本详情。
func (s *AIServer) GetPromptDetail(ctx context.Context, req *aiv1.GetPromptDetailRequest) (*aiv1.GetPromptDetailResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptView)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, promptParamErr(ctx, "请求参数不能为空", "Request parameters are required")
	}

	prompt, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load prompt detail failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt detail failed")
	}

	var versionCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.PromptVersion{}).
		Where("tenant_id = ? AND prompt_id = ? AND is_deleted = 0", actor.tenantID, prompt.ID).
		Count(&versionCount).Error; err != nil {
		logx.WithContext(ctx).Errorf("count prompt versions failed: %v", err)
		return nil, status.Error(codes.Internal, "count prompt versions failed")
	}
	hasHistory := versionCount > 0 || prompt.CurrentVersionNo > 0

	var currentVer *aiv1.PromptVersionInfo
	var curVerID int64
	if prompt.CurrentVersionID != nil && *prompt.CurrentVersionID > 0 {
		curVerID = *prompt.CurrentVersionID
		var verModel model.PromptVersion
		if err := s.svcCtx.DB.WithContext(ctx).
			Where("tenant_id = ? AND prompt_id = ? AND id = ? AND is_deleted = 0", actor.tenantID, prompt.ID, curVerID).
			First(&verModel).Error; err == nil {
			currentVer = toPromptVersionInfo(&verModel)
		}
	}

	defs, _ := decodeVariableDefs(prompt.VariableSchema)
	valOutcome := validatePromptTemplate(
		prompt.FixedInstruction,
		prompt.UserTemplate,
		defs,
		false,
		s.svcCtx.Config.Prompt.MaxFixedLength,
		s.svcCtx.Config.Prompt.MaxUserTemplateLength,
		s.svcCtx.Config.Prompt.MaxVariableCount,
	)

	typeName, _ := promptTypeLabel(prompt.PromptType)
	modeName, _ := publishModeLabel(prompt.PublishMode)
	detail := &aiv1.PromptDetailInfo{
		Id:               prompt.ID.Int64(),
		PromptCode:       prompt.PromptCode,
		PromptName:       prompt.PromptName,
		PromptType:       prompt.PromptType,
		PromptTypeName:   typeName,
		PublishMode:      int32(prompt.PublishMode),
		PublishModeName:  modeName,
		FixedInstruction: prompt.FixedInstruction,
		UserTemplate:     prompt.UserTemplate,
		VariablesJson:    prompt.VariableSchema,
		DraftRevision:    prompt.DraftRevision,
		DraftDirty:       prompt.DraftDirty != 0,
		Status:           int32(prompt.Status),
		StatusName:       promptStatusLabel(prompt.Status),
		CurrentVersionId: curVerID,
		CurrentVersionNo: int32(prompt.CurrentVersionNo),
		LockVersion:      prompt.LockVersion,
		CreateTime:       formatPromptTime(prompt.CreateTime),
		UpdateTime:       formatPromptTime(prompt.UpdateTime),
		CurrentVersion:   currentVer,
		Actions:          buildPromptActions(actor, prompt, hasHistory),
		Warnings:         valOutcome.warnings,
	}

	return &aiv1.GetPromptDetailResponse{Prompt: detail}, nil
}

// CreatePrompt 新增提示词草稿（或 AUTO 模式原子发布 V1）。
func (s *AIServer) CreatePrompt(ctx context.Context, req *aiv1.CreatePromptRequest) (*aiv1.PromptMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptCreate)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, promptParamErr(ctx, "请求参数不能为空", "Request parameters are required")
	}
	return s.createPromptInternal(ctx, actor, req)
}

func (s *AIServer) createPromptInternal(ctx context.Context, actor *promptActor, req *aiv1.CreatePromptRequest) (*aiv1.PromptMutationResponse, error) {
	name, err := normalizePromptName(ctx, req.GetPromptName())
	if err != nil {
		return nil, err
	}
	code, err := normalizePromptCode(ctx, req.GetPromptCode())
	if err != nil {
		return nil, err
	}
	pType, err := requirePromptType(req.GetPromptType())
	if err != nil {
		return nil, err
	}
	pubMode, err := requirePublishMode(req.GetPublishMode())
	if err != nil {
		return nil, err
	}
	if err := requirePromptSystemPolicy(actor, nil, code, pType, pubMode); err != nil {
		return nil, err
	}

	changeNote := strings.TrimSpace(req.GetChangeNote())
	if pubMode == PublishModeAuto {
		if changeNote == "" {
			return nil, promptBizErr(xerr.PromptAutoPublishNoteRequired)
		}
		if utf8.RuneCountInString(changeNote) > 500 {
			return nil, promptParamErr(ctx, "变更说明不能超过500个字符", "Change note must be at most 500 characters long")
		}
		if !actor.hasPerm(permPromptPublish) {
			return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "自动发布需要提示词发布权限", "Automatic publishing requires permission to publish prompts"))
		}
	}

	defs, err := decodeVariableDefs(req.GetVariablesJson())
	if err != nil {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, "变量定义JSON格式无效")
	}
	strict := pubMode == PublishModeAuto
	outcome := validatePromptTemplate(
		req.GetFixedInstruction(),
		req.GetUserTemplate(),
		defs,
		strict,
		s.svcCtx.Config.Prompt.MaxFixedLength,
		s.svcCtx.Config.Prompt.MaxUserTemplateLength,
		s.svcCtx.Config.Prompt.MaxVariableCount,
	)
	if !outcome.isValid() {
		return nil, promptBizDetailErr(xerr.PromptTemplateInvalid, firstValidationIssueText(outcome.errors))
	}
	encodedSchema, err := encodeVariableDefs(defs)
	if err != nil {
		return nil, status.Error(codes.Internal, "encode prompt variables failed")
	}

	var resp *aiv1.PromptMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var dupCount int64
		if err := tx.Model(&model.Prompt{}).
			Where("tenant_id = ? AND prompt_code = ?", actor.tenantID, code).
			Count(&dupCount).Error; err != nil {
			return err
		}
		if dupCount > 0 {
			return promptBizErr(xerr.PromptCodeDuplicate)
		}

		now := time.Now()
		prompt := model.Prompt{
			ID:               snowflake.ID(snowflake.GenID()),
			TenantID:         actor.tenantID,
			PromptCode:       code,
			PromptName:       name,
			PromptType:       pType,
			PublishMode:      pubMode,
			FixedInstruction: req.GetFixedInstruction(),
			UserTemplate:     req.GetUserTemplate(),
			VariableSchema:   encodedSchema,
			DraftRevision:    1,
			DraftDirty:       1,
			CurrentVersionNo: 0,
			LockVersion:      0,
			Status:           PromptStatusDraft,
			IsDeleted:        0,
			CreateUser:       snowflake.ID(actor.userID),
			UpdateUser:       snowflake.ID(actor.userID),
			CreateTime:       now,
			UpdateTime:       now,
		}
		if err := tx.Create(&prompt).Error; err != nil {
			if isDuplicateKeyErr(err) {
				return promptBizErr(xerr.PromptCodeDuplicate)
			}
			return err
		}

		var verID int64
		var verNo int32
		if pubMode == PublishModeAuto {
			ver := buildPromptVersionFromDraft(&prompt, 1, VersionSourceAutoPublish, prompt.DraftRevision, changeNote, actor.userID, now)
			if err := tx.Create(&ver).Error; err != nil {
				return err
			}
			vID := ver.ID.Int64()
			res := tx.Model(&model.Prompt{}).
				Where("tenant_id = ? AND id = ? AND create_user = ? AND lock_version = 0 AND is_deleted = 0",
					actor.tenantID, prompt.ID, prompt.CreateUser).
				Updates(map[string]any{
					"current_version_id": vID,
					"current_version_no": 1,
					"draft_dirty":        0,
					"status":             PromptStatusPublished,
					"lock_version":       int64(1),
					"update_user":        snowflake.ID(actor.userID),
					"update_time":        now,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return promptBizErr(xerr.PromptConflict)
			}
			prompt.CurrentVersionID = &vID
			prompt.CurrentVersionNo = 1
			prompt.DraftDirty = 0
			prompt.Status = PromptStatusPublished
			prompt.LockVersion = 1
			verID = vID
			verNo = 1
		}

		resp = toPromptMutationResponse(&prompt, prompt.PromptType, verID, verNo, outcome.warnings)
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("create prompt failed: %v", err)
		return nil, status.Error(codes.Internal, "create prompt failed")
	}
	return resp, nil
}

// UpdatePrompt 按乐观锁版本编辑提示词草稿（或 AUTO 模式原子发布新版本）。
func (s *AIServer) UpdatePrompt(ctx context.Context, req *aiv1.UpdatePromptRequest) (*aiv1.PromptMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptEdit)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, promptParamErr(ctx, "提示词ID必须为正整数", "Prompt ID must be a positive integer")
	}
	if req.GetLockVersion() < 0 {
		return nil, promptParamErr(ctx, "并发版本号无效", "Invalid record version")
	}

	accessible, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("query prompt for update failed: %v", err)
		return nil, status.Error(codes.Internal, "query prompt failed")
	}

	reqCode := strings.ToLower(strings.TrimSpace(req.GetPromptCode()))
	if reqCode != accessible.PromptCode {
		return nil, promptBizErr(xerr.PromptCodeImmutable)
	}
	if accessible.LockVersion != req.GetLockVersion() {
		return nil, promptBizErr(xerr.PromptConflict)
	}

	name, err := normalizePromptName(ctx, req.GetPromptName())
	if err != nil {
		return nil, err
	}
	pType, err := requirePromptType(req.GetPromptType())
	if err != nil {
		return nil, err
	}
	pubMode, err := requirePublishMode(req.GetPublishMode())
	if err != nil {
		return nil, err
	}
	if err := requirePromptSystemPolicy(actor, accessible, accessible.PromptCode, pType, pubMode); err != nil {
		return nil, err
	}

	changeNote := strings.TrimSpace(req.GetChangeNote())
	if pubMode == PublishModeAuto {
		if changeNote == "" {
			return nil, promptBizErr(xerr.PromptAutoPublishNoteRequired)
		}
		if utf8.RuneCountInString(changeNote) > 500 {
			return nil, promptParamErr(ctx, "变更说明不能超过500个字符", "Change note must be at most 500 characters long")
		}
		if !actor.hasPerm(permPromptPublish) {
			return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "自动发布需要提示词发布权限", "Automatic publishing requires permission to publish prompts"))
		}
	}

	defs, err := decodeVariableDefs(req.GetVariablesJson())
	if err != nil {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, "变量定义JSON格式无效")
	}
	strict := pubMode == PublishModeAuto
	outcome := validatePromptTemplate(
		req.GetFixedInstruction(),
		req.GetUserTemplate(),
		defs,
		strict,
		s.svcCtx.Config.Prompt.MaxFixedLength,
		s.svcCtx.Config.Prompt.MaxUserTemplateLength,
		s.svcCtx.Config.Prompt.MaxVariableCount,
	)
	if !outcome.isValid() {
		return nil, promptBizDetailErr(xerr.PromptTemplateInvalid, firstValidationIssueText(outcome.errors))
	}
	encodedSchema, err := encodeVariableDefs(defs)
	if err != nil {
		return nil, status.Error(codes.Internal, "encode prompt variables failed")
	}

	var resp *aiv1.PromptMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		locked, err := s.lockAndVerifyPrompt(tx, accessible, req.GetLockVersion())
		if err != nil {
			return err
		}
		if locked.PromptCode != reqCode {
			return promptBizErr(xerr.PromptCodeImmutable)
		}

		now := time.Now()
		nextDraftRev := locked.DraftRevision + 1
		nextLockVer := locked.LockVersion + 1

		if pubMode == PublishModeManual {
			res := tx.Model(&model.Prompt{}).
				Where("tenant_id = ? AND id = ? AND create_user = ? AND lock_version = ? AND is_deleted = 0",
					actor.tenantID, locked.ID, locked.CreateUser, req.GetLockVersion()).
				Updates(map[string]any{
					"prompt_name":       name,
					"prompt_type":       pType,
					"publish_mode":      PublishModeManual,
					"fixed_instruction": req.GetFixedInstruction(),
					"user_template":     req.GetUserTemplate(),
					"variable_schema":   encodedSchema,
					"draft_revision":    nextDraftRev,
					"draft_dirty":       1,
					"lock_version":      nextLockVer,
					"update_user":       snowflake.ID(actor.userID),
					"update_time":       now,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return promptBizErr(xerr.PromptConflict)
			}
			locked.PromptName = name
			locked.PromptType = pType
			locked.PublishMode = PublishModeManual
			locked.DraftRevision = nextDraftRev
			locked.DraftDirty = 1
			locked.LockVersion = nextLockVer
			resp = toPromptMutationResponse(locked, pType, 0, 0, outcome.warnings)
			return nil
		}

		// AUTO 自动发布更新：单事务内写入不可变版本快照并一次性更新主表
		locked.PromptName = name
		locked.PromptType = pType
		locked.PublishMode = PublishModeAuto
		locked.FixedInstruction = req.GetFixedInstruction()
		locked.UserTemplate = req.GetUserTemplate()
		locked.VariableSchema = encodedSchema
		locked.DraftRevision = nextDraftRev

		nextVerNo := locked.CurrentVersionNo + 1
		ver := buildPromptVersionFromDraft(locked, nextVerNo, VersionSourceAutoPublish, nextDraftRev, changeNote, actor.userID, now)
		if err := tx.Create(&ver).Error; err != nil {
			return err
		}
		vID := ver.ID.Int64()
		res := tx.Model(&model.Prompt{}).
			Where("tenant_id = ? AND id = ? AND create_user = ? AND lock_version = ? AND is_deleted = 0",
				actor.tenantID, locked.ID, locked.CreateUser, req.GetLockVersion()).
			Updates(map[string]any{
				"prompt_name":        name,
				"prompt_type":        pType,
				"publish_mode":       PublishModeAuto,
				"fixed_instruction":  req.GetFixedInstruction(),
				"user_template":      req.GetUserTemplate(),
				"variable_schema":    encodedSchema,
				"draft_revision":     nextDraftRev,
				"draft_dirty":        0,
				"current_version_id": vID,
				"current_version_no": nextVerNo,
				"status":             PromptStatusPublished,
				"lock_version":       nextLockVer,
				"update_user":        snowflake.ID(actor.userID),
				"update_time":        now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return promptBizErr(xerr.PromptConflict)
		}
		locked.CurrentVersionID = &vID
		locked.CurrentVersionNo = nextVerNo
		locked.DraftDirty = 0
		locked.Status = PromptStatusPublished
		locked.LockVersion = nextLockVer
		resp = toPromptMutationResponse(locked, pType, vID, int32(nextVerNo), outcome.warnings)
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("update prompt failed: %v", err)
		return nil, status.Error(codes.Internal, "update prompt failed")
	}
	return resp, nil
}

// CopyPrompt 复制已有提示词草稿为新的普通发布（MANUAL）草稿，不复制发布状态或历史版本。
func (s *AIServer) CopyPrompt(ctx context.Context, req *aiv1.CopyPromptRequest) (*aiv1.PromptMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptCopy)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetSourcePromptId() <= 0 {
		return nil, promptParamErr(ctx, "来源提示词ID必须为正整数", "Source prompt ID must be a positive integer")
	}

	source, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetSourcePromptId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load source prompt for copy failed: %v", err)
		return nil, status.Error(codes.Internal, "load source prompt failed")
	}

	return s.createPromptInternal(ctx, actor, &aiv1.CreatePromptRequest{
		PromptName:       req.GetPromptName(),
		PromptCode:       req.GetPromptCode(),
		PromptType:       source.PromptType,
		PublishMode:      PublishModeManual,
		FixedInstruction: source.FixedInstruction,
		UserTemplate:     source.UserTemplate,
		VariablesJson:    source.VariableSchema,
	})
}

// RemovePrompt 按乐观锁版本逻辑删除从未发布的提示词草稿（已有版本历史的提示词拒绝删除）。
func (s *AIServer) RemovePrompt(ctx context.Context, req *aiv1.RemovePromptRequest) (*aiv1.RemovePromptResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptDelete)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, promptParamErr(ctx, "提示词ID必须为正整数", "Prompt ID must be a positive integer")
	}
	if req.GetLockVersion() < 0 {
		return nil, promptParamErr(ctx, "并发版本号无效", "Invalid record version")
	}

	accessible, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load prompt for remove failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt failed")
	}

	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		locked, err := s.lockAndVerifyPrompt(tx, accessible, req.GetLockVersion())
		if err != nil {
			return err
		}
		if err := requirePromptSystemPolicy(actor, locked, locked.PromptCode, locked.PromptType, locked.PublishMode); err != nil {
			return err
		}
		var verCount int64
		if err := tx.Model(&model.PromptVersion{}).
			Where("tenant_id = ? AND prompt_id = ? AND is_deleted = 0", actor.tenantID, locked.ID).
			Count(&verCount).Error; err != nil {
			return err
		}
		if locked.CurrentVersionID != nil || locked.CurrentVersionNo > 0 || verCount > 0 {
			return promptBizErr(xerr.PromptDeleteForbidden)
		}

		res := tx.Model(&model.Prompt{}).
			Where("tenant_id = ? AND id = ? AND create_user = ? AND lock_version = ? AND is_deleted = 0",
				actor.tenantID, locked.ID, locked.CreateUser, req.GetLockVersion()).
			Updates(map[string]any{
				"is_deleted":   1,
				"lock_version": locked.LockVersion + 1,
				"update_user":  snowflake.ID(actor.userID),
				"update_time":  time.Now(),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return promptBizErr(xerr.PromptConflict)
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("remove prompt failed: %v", err)
		return nil, status.Error(codes.Internal, "remove prompt failed")
	}
	return &aiv1.RemovePromptResponse{Success: true}, nil
}

// PreviewPrompt 执行无状态模板解析、变量校验与非递归字面量消息渲染预览（不持久化任何数据）。
func (s *AIServer) PreviewPrompt(ctx context.Context, req *aiv1.PreviewPromptRequest) (*aiv1.PromptRenderResponse, error) {
	_, err := s.resolveActor(ctx, permPromptPreview)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, promptParamErr(ctx, "请求参数不能为空", "Request parameters are required")
	}

	pType, err := requirePromptType(req.GetPromptType())
	if err != nil {
		return nil, err
	}
	defs, err := decodeVariableDefs(req.GetVariablesJson())
	if err != nil {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, "变量定义JSON格式无效")
	}
	testVars, err := decodeTestVariablesMap(req.GetTestVariablesJson())
	if err != nil {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, "测试变量JSON格式无效")
	}

	outcome := validatePromptRender(
		req.GetFixedInstruction(),
		req.GetUserTemplate(),
		defs,
		testVars,
		s.svcCtx.Config.Prompt.MaxFixedLength,
		s.svcCtx.Config.Prompt.MaxUserTemplateLength,
		s.svcCtx.Config.Prompt.MaxVariableCount,
	)
	return buildPromptRenderResponse(
		"",
		pType,
		0,
		0,
		"",
		req.GetFixedInstruction(),
		req.GetUserTemplate(),
		outcome,
		s.svcCtx.Config.Prompt.MaxRenderedLength,
	), nil
}

// PublishPrompt 手工发布（或已停用重新发布）提示词草稿并生成不可变版本快照。
func (s *AIServer) PublishPrompt(ctx context.Context, req *aiv1.PublishPromptRequest) (*aiv1.PromptMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptPublish)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, promptParamErr(ctx, "提示词ID必须为正整数", "Prompt ID must be a positive integer")
	}
	if req.GetLockVersion() < 0 {
		return nil, promptParamErr(ctx, "并发版本号无效", "Invalid record version")
	}
	note := strings.TrimSpace(req.GetChangeNote())
	if note == "" {
		return nil, promptParamErr(ctx, "变更说明不能为空", "A change note is required")
	}
	if utf8.RuneCountInString(note) > 500 {
		return nil, promptParamErr(ctx, "变更说明长度不能超过500个字符", "Change note must be at most 500 characters long")
	}

	accessible, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load prompt for publish failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt failed")
	}

	var resp *aiv1.PromptMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		locked, err := s.lockAndVerifyPrompt(tx, accessible, req.GetLockVersion())
		if err != nil {
			return err
		}
		if err := requirePromptSystemPolicy(actor, locked, locked.PromptCode, locked.PromptType, locked.PublishMode); err != nil {
			return err
		}
		if locked.PublishMode != PublishModeManual {
			return promptBizErr(xerr.PromptPublishModeConflict)
		}

		defs, err := decodeVariableDefs(locked.VariableSchema)
		if err != nil {
			return promptBizDetailErr(xerr.PromptTemplateInvalid, "变量定义快照损坏")
		}
		outcome := validatePromptTemplate(
			locked.FixedInstruction,
			locked.UserTemplate,
			defs,
			true,
			s.svcCtx.Config.Prompt.MaxFixedLength,
			s.svcCtx.Config.Prompt.MaxUserTemplateLength,
			s.svcCtx.Config.Prompt.MaxVariableCount,
		)
		if !outcome.isValid() {
			return promptBizDetailErr(xerr.PromptTemplateInvalid, firstValidationIssueText(outcome.errors))
		}

		now := time.Now()
		nextVerNo := locked.CurrentVersionNo + 1
		nextLockVer := locked.LockVersion + 1
		ver := buildPromptVersionFromDraft(locked, nextVerNo, VersionSourcePublish, locked.DraftRevision, note, actor.userID, now)
		if err := tx.Create(&ver).Error; err != nil {
			return err
		}
		vID := ver.ID.Int64()
		res := tx.Model(&model.Prompt{}).
			Where("tenant_id = ? AND id = ? AND create_user = ? AND lock_version = ? AND is_deleted = 0",
				actor.tenantID, locked.ID, locked.CreateUser, req.GetLockVersion()).
			Updates(map[string]any{
				"current_version_id": vID,
				"current_version_no": nextVerNo,
				"draft_dirty":        0,
				"status":             PromptStatusPublished,
				"lock_version":       nextLockVer,
				"update_user":        snowflake.ID(actor.userID),
				"update_time":        now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return promptBizErr(xerr.PromptConflict)
		}
		locked.CurrentVersionID = &vID
		locked.CurrentVersionNo = nextVerNo
		locked.DraftDirty = 0
		locked.Status = PromptStatusPublished
		locked.LockVersion = nextLockVer
		resp = toPromptMutationResponse(locked, ver.PromptType, vID, int32(nextVerNo), outcome.warnings)
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("publish prompt failed: %v", err)
		return nil, status.Error(codes.Internal, "publish prompt failed")
	}
	return resp, nil
}

// DisablePrompt 停用当前已发布提示词（即时阻断后续运行时调用，保留历史版本与草稿）。
func (s *AIServer) DisablePrompt(ctx context.Context, req *aiv1.DisablePromptRequest) (*aiv1.PromptMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptDisable)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, promptParamErr(ctx, "提示词ID必须为正整数", "Prompt ID must be a positive integer")
	}
	if req.GetLockVersion() < 0 {
		return nil, promptParamErr(ctx, "并发版本号无效", "Invalid record version")
	}
	note := strings.TrimSpace(req.GetDisableNote())
	if note == "" {
		return nil, promptParamErr(ctx, "停用说明不能为空", "A reason is required to disable the prompt")
	}
	if utf8.RuneCountInString(note) > 500 {
		return nil, promptParamErr(ctx, "停用说明长度不能超过500个字符", "The reason must be at most 500 characters long")
	}

	accessible, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load prompt for disable failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt failed")
	}

	var resp *aiv1.PromptMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		locked, err := s.lockAndVerifyPrompt(tx, accessible, req.GetLockVersion())
		if err != nil {
			return err
		}
		if err := requirePromptSystemPolicy(actor, locked, locked.PromptCode, locked.PromptType, locked.PublishMode); err != nil {
			return err
		}
		if locked.CurrentVersionID == nil || *locked.CurrentVersionID <= 0 {
			return promptBizErr(xerr.PromptNotPublished)
		}
		if locked.Status == PromptStatusDisabled {
			return promptBizErr(xerr.PromptDisabled)
		}

		nextLockVer := locked.LockVersion + 1
		res := tx.Model(&model.Prompt{}).
			Where("tenant_id = ? AND id = ? AND create_user = ? AND lock_version = ? AND is_deleted = 0",
				actor.tenantID, locked.ID, locked.CreateUser, req.GetLockVersion()).
			Updates(map[string]any{
				"status":       PromptStatusDisabled,
				"lock_version": nextLockVer,
				"update_user":  snowflake.ID(actor.userID),
				"update_time":  time.Now(),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return promptBizErr(xerr.PromptConflict)
		}
		locked.Status = PromptStatusDisabled
		locked.LockVersion = nextLockVer
		resp = toPromptMutationResponse(locked, locked.PromptType, *locked.CurrentVersionID, int32(locked.CurrentVersionNo), nil)
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("disable prompt failed: %v", err)
		return nil, status.Error(codes.Internal, "disable prompt failed")
	}
	return resp, nil
}

// ListPromptVersions 按版本号倒序分页查询提示词不可变版本快照列表（前置校验主提示词访问范围）。
func (s *AIServer) ListPromptVersions(ctx context.Context, req *aiv1.ListPromptVersionsRequest) (*aiv1.ListPromptVersionsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptView)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetPromptId() <= 0 {
		return nil, promptParamErr(ctx, "提示词ID必须为正整数", "Prompt ID must be a positive integer")
	}

	prompt, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetPromptId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load prompt for version list failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt failed")
	}

	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	query := s.svcCtx.DB.WithContext(ctx).Model(&model.PromptVersion{}).
		Where("tenant_id = ? AND prompt_id = ? AND is_deleted = 0", actor.tenantID, prompt.ID)

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count prompt versions failed: %v", err)
		return nil, status.Error(codes.Internal, "count prompt versions failed")
	}

	var versions []model.PromptVersion
	offset := int((current - 1) * size)
	if err := query.Order("version_no desc, id desc").Offset(offset).Limit(int(size)).Find(&versions).Error; err != nil {
		logx.WithContext(ctx).Errorf("list prompt versions failed: %v", err)
		return nil, status.Error(codes.Internal, "list prompt versions failed")
	}

	records := make([]*aiv1.PromptVersionInfo, 0, len(versions))
	for i := range versions {
		records = append(records, toPromptVersionInfo(&versions[i]))
	}
	return &aiv1.ListPromptVersionsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetPromptVersionDetail 查询提示词不可变版本快照详情（前置校验主提示词访问范围）。
func (s *AIServer) GetPromptVersionDetail(ctx context.Context, req *aiv1.GetPromptVersionDetailRequest) (*aiv1.GetPromptVersionDetailResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptView)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetPromptId() <= 0 || req.GetVersionId() <= 0 {
		return nil, promptParamErr(ctx, "提示词ID与版本ID必须为正整数", "Prompt ID and version ID must be positive integers")
	}

	prompt, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetPromptId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load prompt for version detail failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt failed")
	}

	var version model.PromptVersion
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND prompt_id = ? AND id = ? AND is_deleted = 0", actor.tenantID, prompt.ID, req.GetVersionId()).
		First(&version).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, promptBizErr(xerr.PromptNotFound)
		}
		logx.WithContext(ctx).Errorf("load prompt version detail failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt version detail failed")
	}

	return &aiv1.GetPromptVersionDetailResponse{
		Version: toPromptVersionInfo(&version),
	}, nil
}

// RollbackPrompt 基于指定非当前历史版本生成新发布版本并保留当前草稿（draft_dirty=1，不篡改历史快照）。
func (s *AIServer) RollbackPrompt(ctx context.Context, req *aiv1.RollbackPromptRequest) (*aiv1.PromptMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptRollback)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 || req.GetTargetVersionId() <= 0 {
		return nil, promptParamErr(ctx, "提示词ID与目标版本ID必须为正整数", "Prompt ID and target version ID must be positive integers")
	}
	if req.GetLockVersion() < 0 {
		return nil, promptParamErr(ctx, "并发版本号无效", "Invalid record version")
	}
	note := strings.TrimSpace(req.GetChangeNote())
	if note == "" {
		return nil, promptParamErr(ctx, "回滚变更说明不能为空", "A rollback note is required")
	}
	if utf8.RuneCountInString(note) > 500 {
		return nil, promptParamErr(ctx, "回滚变更说明长度不能超过500个字符", "Rollback note must be at most 500 characters long")
	}

	accessible, err := s.loadScopedPrompt(ctx, s.svcCtx.DB, actor, req.GetId())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("load prompt for rollback failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt failed")
	}

	var resp *aiv1.PromptMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		locked, err := s.lockAndVerifyPrompt(tx, accessible, req.GetLockVersion())
		if err != nil {
			return err
		}
		if err := requirePromptSystemPolicy(actor, locked, locked.PromptCode, locked.PromptType, locked.PublishMode); err != nil {
			return err
		}
		if locked.CurrentVersionID != nil && *locked.CurrentVersionID == req.GetTargetVersionId() {
			return promptBizErr(xerr.PromptRollbackTargetInvalid)
		}

		var target model.PromptVersion
		if err := tx.Where("tenant_id = ? AND prompt_id = ? AND id = ? AND is_deleted = 0",
			actor.tenantID, locked.ID, req.GetTargetVersionId()).
			First(&target).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return promptBizErr(xerr.PromptRollbackTargetInvalid)
			}
			return err
		}

		if err := requirePromptSystemPolicy(actor, locked, target.PromptCode, target.PromptType, locked.PublishMode); err != nil {
			return err
		}
		defs, err := decodeVariableDefs(target.VariableSchema)
		if err != nil {
			return promptBizDetailErr(xerr.PromptRollbackTargetInvalid, "目标版本变量快照损坏")
		}
		outcome := validatePromptTemplate(
			target.FixedInstruction,
			target.UserTemplate,
			defs,
			true,
			s.svcCtx.Config.Prompt.MaxFixedLength,
			s.svcCtx.Config.Prompt.MaxUserTemplateLength,
			s.svcCtx.Config.Prompt.MaxVariableCount,
		)
		if !outcome.isValid() {
			return promptBizDetailErr(xerr.PromptRollbackTargetInvalid, firstValidationIssueText(outcome.errors))
		}

		now := time.Now()
		nextVerNo := locked.CurrentVersionNo + 1
		nextLockVer := locked.LockVersion + 1
		ver := buildPromptVersionFromHistory(&target, locked.ID, nextVerNo, note, actor.userID, now)
		if err := tx.Create(&ver).Error; err != nil {
			return err
		}
		vID := ver.ID.Int64()
		res := tx.Model(&model.Prompt{}).
			Where("tenant_id = ? AND id = ? AND create_user = ? AND lock_version = ? AND is_deleted = 0",
				actor.tenantID, locked.ID, locked.CreateUser, req.GetLockVersion()).
			Updates(map[string]any{
				"current_version_id": vID,
				"current_version_no": nextVerNo,
				"draft_dirty":        1,
				"status":             PromptStatusPublished,
				"lock_version":       nextLockVer,
				"update_user":        snowflake.ID(actor.userID),
				"update_time":        now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return promptBizErr(xerr.PromptConflict)
		}
		locked.CurrentVersionID = &vID
		locked.CurrentVersionNo = nextVerNo
		locked.DraftDirty = 1
		locked.Status = PromptStatusPublished
		locked.LockVersion = nextLockVer
		resp = toPromptMutationResponse(locked, ver.PromptType, vID, int32(nextVerNo), outcome.warnings)
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logx.WithContext(ctx).Errorf("rollback prompt failed: %v", err)
		return nil, status.Error(codes.Internal, "rollback prompt failed")
	}
	return resp, nil
}

// RenderPrompt 按稳定编码渲染当前租户已发布的提示词版本（供内部业务服务运行时调用，不应用管理端本人 DataScope 裁剪）。
func (s *AIServer) RenderPrompt(ctx context.Context, req *aiv1.RenderPromptRequest) (*aiv1.PromptRenderResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "ai database not initialized")
	}
	actor, err := s.resolveActor(ctx, permPromptRuntime)
	if err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetCode()) == "" {
		return nil, promptParamErr(ctx, "提示词编码不能为空", "Prompt code is required")
	}

	code := strings.ToLower(strings.TrimSpace(req.GetCode()))
	var prompt model.Prompt
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND prompt_code = ? AND is_deleted = 0", actor.tenantID, code).
		First(&prompt).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, promptBizErr(xerr.PromptNotFound)
		}
		logx.WithContext(ctx).Errorf("load prompt for runtime render failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt failed")
	}

	if prompt.Status == PromptStatusDisabled {
		return nil, promptBizErr(xerr.PromptDisabled)
	}
	if prompt.Status != PromptStatusPublished || prompt.CurrentVersionID == nil || *prompt.CurrentVersionID <= 0 {
		return nil, promptBizErr(xerr.PromptNotPublished)
	}

	var version model.PromptVersion
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND prompt_id = ? AND id = ? AND is_deleted = 0",
			actor.tenantID, prompt.ID, *prompt.CurrentVersionID).
		First(&version).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, promptBizErr(xerr.PromptNotPublished)
		}
		logx.WithContext(ctx).Errorf("load current prompt version for runtime render failed: %v", err)
		return nil, status.Error(codes.Internal, "load prompt version failed")
	}

	defs, err := decodeVariableDefs(version.VariableSchema)
	if err != nil {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, "版本变量快照解析失败")
	}
	vars, err := decodeTestVariablesMap(req.GetVariablesJson())
	if err != nil {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, "运行时变量JSON格式无效")
	}

	outcome := validatePromptRender(
		version.FixedInstruction,
		version.UserTemplate,
		defs,
		vars,
		s.svcCtx.Config.Prompt.MaxFixedLength,
		s.svcCtx.Config.Prompt.MaxUserTemplateLength,
		s.svcCtx.Config.Prompt.MaxVariableCount,
	)
	if !outcome.isValid() {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, firstValidationIssueText(outcome.errors))
	}

	rendered := buildPromptRenderResponse(
		version.PromptCode,
		version.PromptType,
		version.ID.Int64(),
		int32(version.VersionNo),
		version.ContentHash,
		version.FixedInstruction,
		version.UserTemplate,
		outcome,
		s.svcCtx.Config.Prompt.MaxRenderedLength,
	)
	if !rendered.GetValid() {
		return nil, promptBizDetailErr(xerr.PromptVariableInvalid, firstValidationIssueText(rendered.GetErrors()))
	}
	return rendered, nil
}
