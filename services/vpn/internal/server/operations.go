package server

import (
	"context"
	"crypto/rand"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	operationQueued int16 = iota + 1
	operationDispatching
	operationUnverified
	operationConfigured
	operationRejected

	maxDispatchTime        = 30 * time.Second
	reconcileAfter         = 45 * time.Second
	maxAccountExpiry int64 = 253402300799
)

const (
	managedUsernamePrefix       = "staratlas-"
	legacyManagedUsernamePrefix = "bladevpn_"
)

var (
	operationKeyPattern    = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)
	managedUsernamePattern = regexp.MustCompile(`(?i)^(staratlas-[0-9a-z]{1,13}|bladevpn_[0-9]{1,19})$`)
)

// managedUsername 按小写 Base36 编码雪花 ID 生成平台受控用户名，保证全小写且长度恒 <= 23（满足 Marzban 32 字符与 blade_ci_ai 忽略大小写约束）。
func managedUsername(id snowflake.ID) string {
	return managedUsernamePrefix + strconv.FormatInt(id.Int64(), 36)
}

// legacyManagedUsername 返回历史版本的受控用户名格式，仅用于升级过渡期在途订阅的回读兜底。
func legacyManagedUsername(id snowflake.ID) string {
	return legacyManagedUsernamePrefix + strconv.FormatInt(id.Int64(), 10)
}

// AccountWriter 提供单块面板的安全变更、创建归属回读与流量幂等重置。
type AccountWriter interface {
	CreateAccount(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	FindCreatedAccount(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	ChangeAccount(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	ResetAccountUsage(context.Context, string, string) (marzban.AccountSnapshot, error)
}

type accountOperation struct {
	ID               snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	RequestID        string
	Action           string
	AccountID        snowflake.ID
	PanelKey         string `gorm:"default:hk"`
	Username         string
	RemoteCreatedAt  string
	CreationMarker   string
	Protocol         string
	OwnerUserID      snowflake.ID
	OwnerDeptID      snowflake.ID
	DesiredEnabled   *bool
	QuotaBytes       *int64
	ExpiresAt        *int64
	Reason           string
	TenantID         string
	CreateUser       snowflake.ID
	CreateDept       snowflake.ID
	CreateTime       time.Time
	UpdateUser       snowflake.ID
	UpdateTime       time.Time
	Status           int16
	IsDeleted        int16
	PrevFrozen       *int16
	PrevFreezeReason string
	InboundReview    *inboundReview `gorm:"type:jsonb;serializer:json"`
}

// TableName 返回 VPN 管理操作记录表。
func (accountOperation) TableName() string { return "blade_vpn_account_operation" }

func (op accountOperation) change() marzban.AccountChange {
	return marzban.AccountChange{Enabled: op.DesiredEnabled, QuotaBytes: op.QuotaBytes, ExpiresAt: op.ExpiresAt}
}

func (op accountOperation) view() *v1.AccountOperation {
	state := "pending"
	switch op.Status {
	case operationUnverified:
		state = "unverified"
	case operationConfigured:
		state = "configured"
	case operationRejected:
		state = "rejected"
	}
	return &v1.AccountOperation{
		Id: op.ID.Int64(), AccountId: op.AccountID.Int64(), Action: op.Action, State: state, Reason: op.Reason,
		XrayState: "unverified", UpdatedAt: op.UpdateTime.UTC().Format(time.RFC3339Nano), PanelKey: op.PanelKey,
	}
}

// EnableAccountManagement 装配已由本地配置授权启用的面板写入能力。
func (s *Server) EnableAccountManagement(writer AccountWriter, protocol string) {
	s.writer, s.createProtocol = writer, protocol
	s.writesEnabled = true
}

// SubmitAccountChange 用调用者幂等键持久化操作并尝试执行一次。
func (s *Server) SubmitAccountChange(ctx context.Context, req *v1.AccountChangeRequest) (*v1.AccountOperation, error) {
	if err := validateAccountChange(ctx, req); err != nil {
		return nil, err
	}
	perms := v1.AccountChangePermissions(req)
	if len(perms) == 0 {
		return nil, status.Error(codes.InvalidArgument, "账户操作参数无效")
	}
	type scopedAccess struct {
		ctx    context.Context
		policy *systemv1.ResolveBusinessAccessResponse
	}
	accesses := make([]scopedAccess, 0, len(perms))
	for _, perm := range perms {
		permCtx, permPolicy, accessErr := s.managedAccess(ctx, perm, req.GetOwnerUserId())
		if accessErr != nil {
			return nil, accessErr
		}
		accesses = append(accesses, scopedAccess{ctx: permCtx, policy: permPolicy})
	}
	owner := snowflake.ID(req.GetOwnerUserId())
	var dept snowflake.ID
	accountID := snowflake.ID(req.GetAccountId())
	var binding accountBinding
	if req.GetAction() == "create" {
		for _, access := range accesses {
			permDept := snowflake.ID(access.policy.GetTargetDeptId())
			if !access.policy.GetTargetUserValid() || !matchesAccountScope(access.policy, owner, permDept) {
				return nil, status.Error(codes.PermissionDenied, "关联用户不在当前授权范围")
			}
			dept = permDept
		}
		var panelErr error
		binding.PanelKey, panelErr = s.selectedPanelKey(accesses[len(accesses)-1].ctx, req.PanelId)
		if panelErr != nil {
			return nil, panelErr
		}
	} else {
		for _, access := range accesses {
			row, lookupErr := s.lookupScopedAccount(access.ctx, req.GetAccountId())
			if lookupErr != nil {
				return nil, lookupErr
			}
			binding = row
		}
		owner, dept = binding.OwnerUserID, binding.OwnerDeptID
	}
	lastAccess := accesses[len(accesses)-1]
	ctx = lastAccess.ctx
	policy := lastAccess.policy
	actor := snowflake.ID(policy.GetUserId())
	reload := func() (accountOperation, error) {
		var existing accountOperation
		err := s.operationRows(ctx, actor).Where("request_id = ?", req.GetRequestId()).Take(&existing).Error
		return existing, err
	}
	op, err := reload()
	if err == nil {
		return s.resumeMatchingOperation(ctx, op, req, binding.PanelKey)
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.Unavailable, "操作记录暂不可查询")
	}
	if !isPureStateChange(req.GetAction(), req.Enabled, req.QuotaBytes, req.ExpiresAt) {
		if gateErr := s.requireUserSetting(ctx, v1.AccountManualWriteEnabled, xerr.VPNAccountManualWriteDisabled); gateErr != nil {
			existing, readErr := reload()
			if readErr == nil {
				return s.resumeMatchingOperation(ctx, existing, req, binding.PanelKey)
			}
			if !errors.Is(readErr, gorm.ErrRecordNotFound) {
				return nil, status.Error(codes.Unavailable, "操作记录暂不可查询")
			}
			return nil, gateErr
		}
	}
	id := snowflake.NextID()
	if req.GetAction() == "create" {
		if expires := req.GetExpiresAt(); expires != 0 && expires <= time.Now().Unix() {
			return nil, status.Error(codes.InvalidArgument, "新账户到期时间必须在未来或设为不限")
		}
		accountID = id
		binding.Username = managedUsername(id)
	}
	now := time.Now().UTC()
	op = accountOperation{
		ID: id, RequestID: req.GetRequestId(), Action: req.GetAction(), AccountID: accountID,
		PanelKey: binding.PanelKey, Username: binding.Username, RemoteCreatedAt: binding.RemoteCreatedAt,
		OwnerUserID: owner, OwnerDeptID: dept, DesiredEnabled: req.Enabled, QuotaBytes: req.QuotaBytes, ExpiresAt: req.ExpiresAt,
		TenantID: tenant.FromTenant(ctx), CreateUser: actor, CreateDept: snowflake.ID(policy.GetDeptId()), UpdateUser: actor,
		CreateTime: now, UpdateTime: now, Status: operationQueued,
	}
	if op.Action == "create" {
		op.CreationMarker = "blade-op:" + rand.Text()
	}
	freezeReason := strings.TrimSpace(req.GetReason())
	if err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, op.OwnerUserID); err != nil {
			return err
		}
		if op.Action == "create" {
			if err := requireAvailableAccountOwner(ctx, tx, op.OwnerUserID); err != nil {
				return err
			}
		} else {
			var current accountBinding
			if err := ownerAccounts(ctx, tx, op.OwnerUserID).Where("id = ?", op.AccountID).Take(&current).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return status.Error(codes.NotFound, i18n.Text(ctx, "账户不存在", "Account not found"))
				}
				return err
			}
			if err := s.checkAccountOperationSubscription(ctx, tx, op, time.Now().UTC()); err != nil {
				return err
			}
			if isFreezeOperation(op) {
				op.PrevFrozen = &current.Frozen
				op.PrevFreezeReason = current.FreezeReason
			}
		}
		target, err := s.lockPanelTarget(ctx, tx, op.PanelKey, op.Action == "create")
		if err != nil {
			return err
		}
		if op.Action == "create" {
			if target.InboundSalesManaged {
				return status.Error(codes.FailedPrecondition, "此面板须通过已发布的节点套餐开通账户")
			}
			op.Protocol = target.CreateProtocol
			if op.Protocol == "" {
				return status.Error(codes.FailedPrecondition, "面板尚未配置创建协议")
			}
		}
		if err := tx.Create(&op).Error; err != nil {
			return err
		}
		if isFreezeOperation(op) {
			updateCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
			return tx.WithContext(updateCtx).Model(&accountBinding{}).
				Where("id = ? AND tenant_id = ? AND is_deleted = 0", op.AccountID, op.TenantID).
				Updates(map[string]any{
					"frozen":        int16(1),
					"freeze_reason": freezeReason,
					"update_user":   actor,
					"update_time":   now,
				}).Error
		}
		return nil
	}); err != nil {
		if !isDuplicate(err) && status.Code(err) != codes.AlreadyExists && status.Code(err) != codes.FailedPrecondition && status.Code(err) != codes.InvalidArgument {
			if _, ok := status.FromError(err); ok {
				return nil, err
			}
			return nil, status.Error(codes.Unavailable, "暂不可保存 VPN 操作")
		}
		existing, readErr := reload()
		if readErr == nil {
			return s.resumeMatchingOperation(ctx, existing, req, binding.PanelKey)
		}
		if errors.Is(readErr, gorm.ErrRecordNotFound) {
			if _, ok := status.FromError(err); ok {
				return nil, err
			}
			return nil, status.Error(codes.AlreadyExists, "该账户已有待处理或待核实的操作")
		}
		return nil, status.Error(codes.Unavailable, "操作记录暂不可查询")
	}
	if isFreezeOperation(op) {
		s.invalidateSubLinksForAccount(ctx, op.TenantID, op.PanelKey, op.AccountID)
	}
	return s.advanceOperation(ctx, op)
}

func isPureStateChange(action string, enabled *bool, quota, expires *int64) bool {
	return (action == "state" || action == "update") && enabled != nil && quota == nil && expires == nil
}

func isFreezeOperation(op accountOperation) bool {
	return (op.Action == "state" || op.Action == "update") && op.DesiredEnabled != nil && !*op.DesiredEnabled && op.AccountID != 0
}

func isUnfreezeOperation(op accountOperation) bool {
	return (op.Action == "state" || op.Action == "update") && op.DesiredEnabled != nil && *op.DesiredEnabled && op.AccountID != 0
}

func isPureFreezeOperation(op accountOperation) bool {
	return isFreezeOperation(op) && op.QuotaBytes == nil && op.ExpiresAt == nil
}

func (s *Server) checkAccountOperationSubscription(ctx context.Context, tx *gorm.DB, op accountOperation, now time.Time) error {
	account := accountBinding{ID: op.AccountID, OwnerUserID: op.OwnerUserID, TenantID: op.TenantID}
	if isPureFreezeOperation(op) {
		pending, err := hasLifecycleOperation(ctx, tx, account)
		if err != nil {
			return err
		}
		if pending {
			return status.Error(codes.FailedPrecondition, i18n.Text(ctx, "该账户存在未完结的管理操作，暂不可执行当前操作", "This account has pending management operations."))
		}
		return nil
	}
	_, blockMsg, err := s.detectAccountInFlightBlock(ctx, tx, account, now, false)
	if err != nil {
		return err
	}
	if blockMsg != "" {
		return status.Error(codes.FailedPrecondition, blockMsg)
	}
	if op.QuotaBytes == nil && op.ExpiresAt == nil {
		return nil
	}
	allCtx := tenant.WithTenant(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), op.TenantID)
	root, hasRoot, err := s.activeAccountRootSubscription(allCtx, tx, op.AccountID, now)
	if err != nil || !hasRoot {
		return err
	}
	if op.QuotaBytes != nil && *op.QuotaBytes == 0 {
		return status.Error(codes.InvalidArgument, i18n.Text(ctx, "订阅托管账户不支持设为不限流量", "Subscription-managed accounts do not support unlimited quota"))
	}
	if op.ExpiresAt != nil {
		targetExpiry := *op.ExpiresAt
		if targetExpiry == 0 || targetExpiry <= now.Unix() || targetExpiry > maxAccountExpiry {
			return status.Error(codes.InvalidArgument, i18n.Text(ctx, "订阅托管账户到期时间必须在未来且不支持永久有效", "Subscription-managed accounts require a valid future expiry"))
		}
		activeCycle, err := s.activeAccountTrafficCycle(allCtx, tx, root)
		if err != nil {
			return err
		}
		if _, err := s.planSubscriptionTimelineShift(allCtx, tx, root, activeCycle, targetExpiry, now.Unix(), true); err != nil {
			return err
		}
	}
	return nil
}

func validateAccountChange(ctx context.Context, req *v1.AccountChangeRequest) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if !operationKeyPattern.MatchString(req.GetRequestId()) || req.GetQuotaBytes() < 0 ||
		req.GetExpiresAt() < 0 || req.GetExpiresAt() > maxAccountExpiry {
		return status.Error(codes.InvalidArgument, "请求标识、配额或到期时间无效")
	}
	var valid bool
	switch req.GetAction() {
	case "create":
		valid = req.GetAccountId() == 0 && req.GetOwnerUserId() > 0 && req.Enabled == nil && req.QuotaBytes != nil && req.ExpiresAt != nil
	case "state":
		valid = req.Enabled != nil && req.QuotaBytes == nil && req.ExpiresAt == nil
	case "quota":
		valid = req.Enabled == nil && req.QuotaBytes != nil && req.ExpiresAt == nil
	case "expiry":
		valid = req.Enabled == nil && req.QuotaBytes == nil && req.ExpiresAt != nil
	case "update":
		valid = req.Enabled != nil || req.QuotaBytes != nil || req.ExpiresAt != nil
	}
	if !valid || (req.PanelId != nil && (req.GetAction() != "create" || req.GetPanelId() <= 0)) ||
		(req.GetAction() != "create" && (req.GetAccountId() <= 0 || req.GetOwnerUserId() != 0)) {
		return status.Error(codes.InvalidArgument, "账户操作参数无效")
	}
	trimmedReason := strings.TrimSpace(req.GetReason())
	if utf8.RuneCountInString(trimmedReason) > 200 {
		return status.Error(codes.InvalidArgument, i18n.Text(ctx, "冻结原因长度不能超过 200 个字符", "Freeze reason must be at most 200 characters"))
	}
	if trimmedReason != "" && (req.Enabled == nil || *req.Enabled) {
		return status.Error(codes.InvalidArgument, i18n.Text(ctx, "仅停用或冻结账户时允许附带原因", "Reason is only allowed when disabling or freezing an account"))
	}
	return nil
}

func (s *Server) resumeMatchingOperation(ctx context.Context, op accountOperation, req *v1.AccountChangeRequest, key string) (*v1.AccountOperation, error) {
	if op.PanelKey != key || op.Action != req.GetAction() || (op.Action == "create" && op.OwnerUserID.Int64() != req.GetOwnerUserId()) ||
		(op.Action != "create" && op.AccountID.Int64() != req.GetAccountId()) ||
		!sameValue(op.DesiredEnabled, req.Enabled) || !sameValue(op.QuotaBytes, req.QuotaBytes) || !sameValue(op.ExpiresAt, req.ExpiresAt) {
		return nil, status.Error(codes.AlreadyExists, "同一请求标识已用于其他操作")
	}
	return s.advanceOperation(ctx, op)
}

func sameValue[T comparable](a, b *T) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

func (s *Server) managedAccess(ctx context.Context, permission string, owner int64) (context.Context, *systemv1.ResolveBusinessAccessResponse, error) {
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: permission, TargetUserId: owner})
	if err != nil {
		return ctx, nil, err
	}
	if !s.writesEnabled && s.writer == nil {
		return ctx, nil, status.Error(codes.Unavailable, "VPN 账户操作未启用")
	}
	return accountScope(ctx, policy), policy, nil
}

func matchesAccountScope(policy *systemv1.ResolveBusinessAccessResponse, owner, dept snowflake.ID) bool {
	if policy.GetAllData() || (policy.GetIncludeSelf() && owner.Int64() == policy.GetUserId()) {
		return true
	}
	for _, id := range policy.GetDeptIds() {
		if id > 0 && id == dept.Int64() {
			return true
		}
	}
	return false
}

func (s *Server) operationRows(ctx context.Context, actor snowflake.ID) *gorm.DB {
	return s.db.WithContext(ctx).Model(&accountOperation{}).
		Where("tenant_id = ? AND create_user = ? AND is_deleted = 0", tenant.FromTenant(ctx), actor).
		Where("action NOT IN ?", []string{lifecycleDeleteAction, lifecycleResetUsageAction})
}

// ListAccountOperations 返回当前操作者和数据范围内最近的管理操作。
func (s *Server) ListAccountOperations(ctx context.Context, _ *v1.ListAccountOperationsRequest) (*v1.ListAccountOperationsResponse, error) {
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionAccountOperations})
	if err != nil {
		return nil, err
	}
	ctx = accountScope(ctx, policy)
	var rows []accountOperation
	err = s.operationRows(ctx, snowflake.ID(policy.GetUserId())).Order("id DESC").Limit(20).Find(&rows).Error
	if err != nil {
		return nil, status.Error(codes.Unavailable, "操作记录暂不可查询")
	}
	out := &v1.ListAccountOperationsResponse{Records: make([]*v1.AccountOperation, 0, len(rows))}
	for _, row := range rows {
		out.Records = append(out.Records, row.view())
	}
	return out, nil
}

// ReconcileAccountOperation 继续尚未发送的操作，或只读回查已发送的结果。
func (s *Server) ReconcileAccountOperation(ctx context.Context, req *v1.AccountOperationRequest) (*v1.AccountOperation, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "操作 ID 无效")
	}
	opsCtx, policy, err := s.managedAccess(ctx, v1.PermissionAccountOperations, 0)
	if err != nil {
		return nil, err
	}
	var op accountOperation
	err = s.operationRows(opsCtx, snowflake.ID(policy.GetUserId())).Where("id = ?", req.GetId()).Take(&op).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "操作不存在")
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "操作记录暂不可查询")
	}
	var owner int64
	if op.Action == "create" {
		owner = op.OwnerUserID.Int64()
	}
	perms := v1.AccountChangePermissions(&v1.AccountChangeRequest{
		Action:     op.Action,
		Enabled:    op.DesiredEnabled,
		QuotaBytes: op.QuotaBytes,
		ExpiresAt:  op.ExpiresAt,
	})
	if len(perms) == 0 {
		return nil, status.Error(codes.InvalidArgument, "操作动作无效")
	}
	type scopedAccess struct {
		ctx    context.Context
		policy *systemv1.ResolveBusinessAccessResponse
	}
	accesses := make([]scopedAccess, 0, len(perms))
	for _, perm := range perms {
		permCtx, permPolicy, accessErr := s.managedAccess(ctx, perm, owner)
		if accessErr != nil {
			return nil, accessErr
		}
		accesses = append(accesses, scopedAccess{ctx: permCtx, policy: permPolicy})
	}
	var scopedRow accountBinding
	for i, access := range accesses {
		if owner > 0 {
			if !access.policy.GetTargetUserValid() || !matchesAccountScope(access.policy, op.OwnerUserID, snowflake.ID(access.policy.GetTargetDeptId())) {
				return nil, status.Error(codes.PermissionDenied, "关联用户不在当前授权范围")
			}
		} else {
			row, lookupErr := s.lookupScopedAccount(access.ctx, op.AccountID.Int64())
			if lookupErr != nil {
				return nil, lookupErr
			}
			if i == 0 {
				scopedRow = row
			}
		}
	}
	if owner == 0 && (scopedRow.PanelKey != op.PanelKey || scopedRow.Username != op.Username || scopedRow.RemoteCreatedAt != op.RemoteCreatedAt) {
		return nil, status.Error(codes.FailedPrecondition, "账户绑定已变化")
	}
	return s.advanceOperation(opsCtx, op)
}

func (s *Server) advanceOperation(ctx context.Context, op accountOperation) (*v1.AccountOperation, error) {
	switch op.Status {
	case operationQueued:
		return s.dispatchOperation(ctx, op)
	case operationDispatching:
		if time.Since(op.UpdateTime) < reconcileAfter {
			return op.view(), nil
		}
	case operationUnverified:
	default:
		return op.view(), nil
	}
	remote, err := s.readOperation(ctx, op)
	if err == nil {
		reason := ""
		change, _ := s.buildOperationChange(ctx, op)
		if isUnfreezeOperation(op) && isEffectiveRemoteExpiredOrLimited(remote, change, time.Now().Unix()) {
			reason = "expired_or_limited"
		}
		return s.finishOperation(ctx, op, operationConfigured, reason, remote)
	}
	if op.Status == operationDispatching {
		return s.finishOperation(ctx, op, operationUnverified, "readback", marzban.AccountSnapshot{})
	}
	return op.view(), nil
}

func (s *Server) buildOperationChange(ctx context.Context, op accountOperation) (marzban.AccountChange, error) {
	change := op.change()
	if op.Action == "create" || op.AccountID == 0 || (op.QuotaBytes == nil && op.ExpiresAt == nil) || !s.subscriptionsEnabled || s.db == nil {
		return change, nil
	}
	refTime := op.CreateTime
	if refTime.IsZero() {
		refTime = time.Now().UTC()
	}
	allCtx := tenant.WithTenant(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), op.TenantID)
	_, hasRoot, err := s.activeAccountRootSubscription(allCtx, s.db, op.AccountID, refTime)
	if err != nil {
		return change, err
	}
	if hasRoot {
		change.DisableAutomaticReset = true
	}
	return change, nil
}

func (s *Server) dispatchOperation(ctx context.Context, op accountOperation) (*v1.AccountOperation, error) {
	dispatch, cancel := context.WithTimeout(context.WithoutCancel(ctx), maxDispatchTime)
	defer cancel()
	// 面板锁让停用与新建领取有确定顺序，状态 CAS 只允许一次 HTTP 写入。
	now := time.Now().UTC()
	next, reason := operationDispatching, ""
	var claimed bool
	err := s.db.WithContext(dispatch).Transaction(func(tx *gorm.DB) error {
		if op.Action == "create" {
			target, err := s.lockPanelTarget(dispatch, tx, op.PanelKey, false)
			if err != nil {
				return err
			}
			if target.Status != 1 {
				next, reason = operationRejected, "panel_disabled"
			}
		}
		result := updateOperation(dispatch, tx, op, next, reason, now)
		claimed = result.RowsAffected == 1
		return result.Error
	})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "暂不可领取 VPN 操作")
	}
	if !claimed {
		return s.currentOperation(dispatch, op)
	}
	op.Status, op.Reason, op.UpdateTime = next, reason, now
	if next == operationRejected {
		return op.view(), nil
	}

	panelID, panel, writer, err := s.operationPanelWithID(dispatch, op.PanelKey)
	if err != nil {
		return s.persistDispatch(dispatch, op, operationRejected, "version", marzban.AccountSnapshot{})
	}
	version, err := s.cachedPanelVersion(dispatch, panelID, panel)
	if err != nil || (version != "0.8.4" && version != "v0.8.4") {
		return s.persistDispatch(dispatch, op, operationRejected, "version", marzban.AccountSnapshot{})
	}
	change, changeErr := s.buildOperationChange(dispatch, op)
	if changeErr != nil {
		return s.persistDispatch(dispatch, op, operationUnverified, "readback", marzban.AccountSnapshot{})
	}
	var snapshot marzban.AccountSnapshot
	var outcomeReason string
	if op.Action == "create" {
		if op.ExpiresAt != nil && *op.ExpiresAt != 0 && *op.ExpiresAt <= time.Now().Unix() {
			return s.persistDispatch(dispatch, op, operationRejected, "expiry", marzban.AccountSnapshot{})
		}
		snapshot, err = writer.CreateAccount(dispatch, op.Username, op.CreationMarker, op.Protocol, change)
	} else if (op.Action == "state" || op.Action == "update") && op.DesiredEnabled != nil {
		snapshot, err = panel.Account(dispatch, op.Username)
		switch {
		case err == nil:
			if snapshot.CreatedAt != op.RemoteCreatedAt {
				return s.persistDispatch(dispatch, op, operationRejected, "unsafe", marzban.AccountSnapshot{})
			}
			nowUnix := time.Now().Unix()
			if *op.DesiredEnabled && isEffectiveRemoteExpiredOrLimited(snapshot, change, nowUnix) {
				if op.QuotaBytes == nil && op.ExpiresAt == nil {
					return s.persistDispatch(dispatch, op, operationConfigured, "expired_or_limited", snapshot)
				}
				if !strings.EqualFold(strings.TrimSpace(snapshot.Status), "on_hold") {
					partial := change
					partial.Enabled = nil
					snapshot, err = writer.ChangeAccount(dispatch, op.Username, op.RemoteCreatedAt, partial)
					outcomeReason = "expired_or_limited"
				} else {
					snapshot, err = writer.ChangeAccount(dispatch, op.Username, op.RemoteCreatedAt, change)
				}
			} else if !*op.DesiredEnabled && strings.EqualFold(strings.TrimSpace(snapshot.Status), "on_hold") {
				if op.QuotaBytes == nil && op.ExpiresAt == nil {
					return s.persistDispatch(dispatch, op, operationConfigured, "", snapshot)
				}
				snapshot, err = writer.ChangeAccount(dispatch, op.Username, op.RemoteCreatedAt, change)
			} else {
				snapshot, err = writer.ChangeAccount(dispatch, op.Username, op.RemoteCreatedAt, change)
			}
		case errors.Is(err, marzban.ErrNotFound):
			return s.persistDispatch(dispatch, op, operationRejected, "rejected", marzban.AccountSnapshot{})
		}
	} else {
		snapshot, err = writer.ChangeAccount(dispatch, op.Username, op.RemoteCreatedAt, change)
	}
	switch {
	case err == nil:
		return s.persistDispatch(dispatch, op, operationConfigured, outcomeReason, snapshot)
	case errors.Is(err, marzban.ErrUnsafeChange):
		return s.persistDispatch(dispatch, op, operationRejected, "unsafe", marzban.AccountSnapshot{})
	case errors.Is(err, marzban.ErrWriteRejected):
		return s.persistDispatch(dispatch, op, operationRejected, "rejected", marzban.AccountSnapshot{})
	}
	observation, observedErr := s.readOperation(dispatch, op)
	if observedErr == nil {
		readReason := ""
		if isUnfreezeOperation(op) && isEffectiveRemoteExpiredOrLimited(observation, change, time.Now().Unix()) {
			readReason = "expired_or_limited"
		}
		return s.persistDispatch(dispatch, op, operationConfigured, readReason, observation)
	}
	if errors.Is(err, marzban.ErrWriteConflict) && errors.Is(observedErr, marzban.ErrWriteConflict) {
		return s.persistDispatch(dispatch, op, operationRejected, "conflict", marzban.AccountSnapshot{})
	}
	return s.persistDispatch(dispatch, op, operationUnverified, "readback", marzban.AccountSnapshot{})
}

func (s *Server) readOperation(ctx context.Context, op accountOperation) (marzban.AccountSnapshot, error) {
	panel, writer, err := s.operationPanel(ctx, op.PanelKey)
	if err != nil {
		return marzban.AccountSnapshot{}, err
	}
	change, err := s.buildOperationChange(ctx, op)
	if err != nil {
		return marzban.AccountSnapshot{}, err
	}
	if op.Action == "create" {
		return writer.FindCreatedAccount(ctx, op.Username, op.CreationMarker, op.Protocol, change)
	}
	snapshot, err := panel.Account(ctx, op.Username)
	if err != nil {
		return snapshot, err
	}
	if snapshot.CreatedAt != op.RemoteCreatedAt {
		return marzban.AccountSnapshot{}, marzban.ErrResponse
	}
	if (op.Action == "state" || op.Action == "update") && op.DesiredEnabled != nil {
		if *op.DesiredEnabled && isEffectiveRemoteExpiredOrLimited(snapshot, change, time.Now().Unix()) {
			checkChange := change
			checkChange.Enabled = nil
			if !checkChange.Matches(snapshot) {
				return marzban.AccountSnapshot{}, marzban.ErrResponse
			}
			return snapshot, nil
		}
		if !*op.DesiredEnabled && strings.EqualFold(strings.TrimSpace(snapshot.Status), "on_hold") {
			checkChange := change
			checkChange.Enabled = nil
			if !checkChange.Matches(snapshot) {
				return marzban.AccountSnapshot{}, marzban.ErrResponse
			}
			return snapshot, nil
		}
	}
	if !change.Matches(snapshot) {
		return marzban.AccountSnapshot{}, marzban.ErrResponse
	}
	return snapshot, nil
}

func isEffectiveRemoteExpiredOrLimited(snapshot marzban.AccountSnapshot, change marzban.AccountChange, nowUnix int64) bool {
	effectiveExpiry := snapshot.ExpiresAt
	if change.ExpiresAt != nil {
		effectiveExpiry = change.ExpiresAt
	}
	if effectiveExpiry != nil && *effectiveExpiry > 0 && *effectiveExpiry <= nowUnix {
		return true
	}
	effectiveQuota := snapshot.QuotaBytes
	if change.QuotaBytes != nil {
		effectiveQuota = change.QuotaBytes
	}
	if effectiveQuota != nil && *effectiveQuota > 0 && snapshot.UsedBytes != nil && *snapshot.UsedBytes >= *effectiveQuota {
		return true
	}
	statusLower := strings.ToLower(strings.TrimSpace(snapshot.Status))
	switch statusLower {
	case "on_hold":
		return true
	case "expired":
		if change.ExpiresAt == nil && (effectiveExpiry == nil || (*effectiveExpiry > 0 && *effectiveExpiry <= nowUnix)) {
			return true
		}
	case "limited":
		if change.QuotaBytes == nil && (effectiveQuota == nil || (*effectiveQuota > 0 && (snapshot.UsedBytes == nil || *snapshot.UsedBytes >= *effectiveQuota))) {
			return true
		}
	}
	return false
}

func isRemoteExpiredOrLimited(snapshot marzban.AccountSnapshot, nowUnix int64) bool {
	return isEffectiveRemoteExpiredOrLimited(snapshot, marzban.AccountChange{}, nowUnix)
}

func (s *Server) persistDispatch(ctx context.Context, op accountOperation, state int16, reason string, snapshot marzban.AccountSnapshot) (*v1.AccountOperation, error) {
	// 写请求超时后仍保留独立的短数据库预算。
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return s.finishOperation(saveCtx, op, state, reason, snapshot)
}

func (s *Server) finishOperation(ctx context.Context, op accountOperation, state int16, reason string, snapshot marzban.AccountSnapshot) (*v1.AccountOperation, error) {
	now := time.Now().UTC()
	allScopeCtx := tenant.WithTenant(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), op.TenantID)
	db := s.db.WithContext(allScopeCtx)
	var applied bool
	unfreezing := state == operationConfigured && isUnfreezeOperation(op)
	revertingFreeze := state == operationRejected && isFreezeOperation(op) && op.PrevFrozen != nil
	syncingSubscription := state == operationConfigured && s.subscriptionsEnabled && op.Action != "create" && op.AccountID != 0 && (op.QuotaBytes != nil || op.ExpiresAt != nil)
	err := db.Transaction(func(tx *gorm.DB) error {
		if (state == operationConfigured && op.Action == "create") || unfreezing || revertingFreeze || syncingSubscription {
			if err := lockAccountOwner(allScopeCtx, tx, op.OwnerUserID); err != nil {
				return err
			}
			if state == operationConfigured && op.Action == "create" {
				if _, err := s.lockPanelTarget(allScopeCtx, tx, op.PanelKey, false); err != nil {
					return err
				}
			}
		}
		result := updateOperation(allScopeCtx, tx, op, state, reason, now)
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		applied = true
		if state == operationConfigured && op.Action == "create" {
			return tx.Create(&accountBinding{
				ID: op.AccountID, PanelKey: op.PanelKey, Username: op.Username, RemoteCreatedAt: snapshot.CreatedAt,
				OwnerUserID: op.OwnerUserID, OwnerDeptID: op.OwnerDeptID, TenantID: op.TenantID,
				CreateUser: op.CreateUser, CreateDept: op.CreateDept, UpdateUser: op.CreateUser,
				CreateTime: now, UpdateTime: now, Status: 1,
			}).Error
		}
		if unfreezing {
			if err := tx.WithContext(allScopeCtx).Model(&accountBinding{}).
				Where("id = ? AND tenant_id = ? AND is_deleted = 0", op.AccountID, op.TenantID).
				Updates(map[string]any{
					"frozen":        int16(0),
					"freeze_reason": "",
					"update_user":   op.UpdateUser,
					"update_time":   now,
				}).Error; err != nil {
				return err
			}
		}
		if revertingFreeze {
			return tx.WithContext(allScopeCtx).Model(&accountBinding{}).
				Where("id = ? AND tenant_id = ? AND is_deleted = 0", op.AccountID, op.TenantID).
				Updates(map[string]any{
					"frozen":        *op.PrevFrozen,
					"freeze_reason": op.PrevFreezeReason,
					"update_user":   op.UpdateUser,
					"update_time":   now,
				}).Error
		}
		if syncingSubscription {
			return s.applyAccountOperationToSubscription(allScopeCtx, tx, op, now)
		}
		return nil
	})
	if err != nil {
		if isDuplicate(err) && state == operationConfigured && op.Action == "create" {
			return s.finishOperation(ctx, op, operationUnverified, "binding_conflict", marzban.AccountSnapshot{})
		}
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "暂不可保存 VPN 操作结果")
	}
	if !applied {
		return s.currentOperation(ctx, op)
	}
	op.Status, op.Reason, op.UpdateTime = state, reason, now
	if (state == operationConfigured || state == operationUnverified || revertingFreeze) && op.Action != "create" && op.AccountID != 0 {
		s.invalidateSubLinksForAccount(allScopeCtx, op.TenantID, op.PanelKey, op.AccountID)
	}
	return op.view(), nil
}

type timelineShiftPlan struct {
	root         subscription
	activeCycle  subscription
	targetExpiry int64
	delta        int64
	renewals     []subscription
	downgrades   []subscription
}

func (s *Server) planSubscriptionTimelineShift(
	ctx context.Context,
	tx *gorm.DB,
	root subscription,
	activeCycle subscription,
	targetExpiry int64,
	refUnix int64,
	enforceFuture bool,
) (timelineShiftPlan, error) {
	plan := timelineShiftPlan{
		root:         root,
		activeCycle:  activeCycle,
		targetExpiry: targetExpiry,
		delta:        targetExpiry - root.serviceExpiry(),
	}
	if plan.delta == 0 {
		return plan, nil
	}
	if targetExpiry <= 0 || targetExpiry > maxAccountExpiry || (enforceFuture && targetExpiry <= refUnix) {
		return timelineShiftPlan{}, status.Error(codes.InvalidArgument, i18n.Text(ctx, "订阅托管账户到期时间必须在未来且不超过上限", "Subscription-managed expiry must be in the future within allowed bounds"))
	}
	newCycleExpiry := activeCycle.ExpiresAt + plan.delta
	if newCycleExpiry <= activeCycle.StartsAt || newCycleExpiry > maxAccountExpiry || (enforceFuture && newCycleExpiry <= refUnix) {
		return timelineShiftPlan{}, status.Error(codes.FailedPrecondition, i18n.Text(ctx, "调整后当前流量周期到期时间不在未来有效范围内", "Adjusted current traffic cycle expiry is out of bounds"))
	}
	if err := subscriptionRows(ctx, tx).
		Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND id <> ? AND starts_at > ?",
			root.ID, subscriptionDelivered, activeCycle.ID, refUnix).
		Order("starts_at ASC, id ASC").
		Find(&plan.renewals).Error; err != nil {
		return timelineShiftPlan{}, err
	}
	for _, r := range plan.renewals {
		newStarts := r.StartsAt + plan.delta
		newExpires := r.ExpiresAt + plan.delta
		if (enforceFuture && newStarts <= refUnix) || newExpires <= newStarts || newExpires > maxAccountExpiry {
			return timelineShiftPlan{}, status.Error(codes.FailedPrecondition, i18n.Text(ctx, "调整后待生效续费周期时间越界", "Adjusted pending renewal timeline is out of bounds"))
		}
	}
	if err := subscriptionRows(ctx, tx).
		Where("owner_user_id = ? AND change_type = ? AND status = ? AND cancel_state = 0 AND starts_at > ?",
			root.OwnerUserID, "downgrade", subscriptionQueued, refUnix).
		Order("starts_at ASC, id ASC").
		Find(&plan.downgrades).Error; err != nil {
		return timelineShiftPlan{}, err
	}
	for _, d := range plan.downgrades {
		newStarts := d.StartsAt + plan.delta
		newExpires := d.ExpiresAt + plan.delta
		if (enforceFuture && newStarts <= refUnix) || newExpires <= newStarts || newExpires > maxAccountExpiry {
			return timelineShiftPlan{}, status.Error(codes.FailedPrecondition, i18n.Text(ctx, "调整后预约降档周期时间越界", "Adjusted scheduled downgrade timeline is out of bounds"))
		}
	}
	return plan, nil
}

func (s *Server) applyAccountOperationToSubscription(ctx context.Context, tx *gorm.DB, op accountOperation, now time.Time) error {
	refTime := op.CreateTime
	if refTime.IsZero() {
		refTime = now
	}
	root, hasRoot, err := s.activeAccountRootSubscription(ctx, tx, op.AccountID, refTime)
	if err != nil || !hasRoot {
		return err
	}
	activeCycle, err := s.activeAccountTrafficCycle(ctx, tx, root)
	if err != nil {
		return err
	}
	if op.QuotaBytes != nil {
		if err := subscriptionRows(ctx, tx).Where("id = ?", activeCycle.ID).Updates(map[string]any{
			"quota_bytes": *op.QuotaBytes,
			"update_user": op.UpdateUser,
			"update_time": now,
		}).Error; err != nil {
			return err
		}
	}
	if op.ExpiresAt != nil {
		plan, err := s.planSubscriptionTimelineShift(ctx, tx, root, activeCycle, *op.ExpiresAt, refTime.Unix(), false)
		if err != nil {
			return err
		}
		if plan.delta != 0 {
			rootUpdates := map[string]any{
				"service_expires_at": plan.targetExpiry,
				"update_user":        op.UpdateUser,
				"update_time":        now,
			}
			if plan.activeCycle.ID == plan.root.ID {
				rootUpdates["expires_at"] = plan.activeCycle.ExpiresAt + plan.delta
			}
			if err := subscriptionRows(ctx, tx).Where("id = ?", plan.root.ID).Updates(rootUpdates).Error; err != nil {
				return err
			}
			if plan.activeCycle.ID != plan.root.ID {
				if err := subscriptionRows(ctx, tx).Where("id = ?", plan.activeCycle.ID).Updates(map[string]any{
					"expires_at":  plan.activeCycle.ExpiresAt + plan.delta,
					"update_user": op.UpdateUser,
					"update_time": now,
				}).Error; err != nil {
					return err
				}
			}
			for _, r := range plan.renewals {
				rUpdates := map[string]any{
					"starts_at":   r.StartsAt + plan.delta,
					"expires_at":  r.ExpiresAt + plan.delta,
					"update_user": op.UpdateUser,
					"update_time": now,
				}
				if r.TrafficNextAttempt != nil {
					rUpdates["traffic_next_attempt"] = time.Unix(r.TrafficNextAttempt.Unix()+plan.delta, int64(r.TrafficNextAttempt.Nanosecond())).UTC()
				}
				if err := subscriptionRows(ctx, tx).Where("id = ?", r.ID).Updates(rUpdates).Error; err != nil {
					return err
				}
			}
			for _, d := range plan.downgrades {
				dUpdates := map[string]any{
					"starts_at":   d.StartsAt + plan.delta,
					"expires_at":  d.ExpiresAt + plan.delta,
					"update_user": op.UpdateUser,
					"update_time": now,
				}
				if d.NextAttempt != nil {
					dUpdates["next_attempt"] = time.Unix(d.NextAttempt.Unix()+plan.delta, int64(d.NextAttempt.Nanosecond())).UTC()
				}
				if err := subscriptionRows(ctx, tx).Where("id = ?", d.ID).Updates(dUpdates).Error; err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *Server) currentOperation(ctx context.Context, op accountOperation) (*v1.AccountOperation, error) {
	var current accountOperation
	if err := s.operationRows(ctx, op.CreateUser).Where("id = ?", op.ID).Take(&current).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "操作记录暂不可查询")
	}
	return current.view(), nil
}

func updateOperation(ctx context.Context, db *gorm.DB, op accountOperation, state int16, reason string, now time.Time) *gorm.DB {
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	return db.WithContext(ctx).Model(&accountOperation{}).
		Where("id = ? AND tenant_id = ? AND create_user = ? AND status = ? AND is_deleted = 0", op.ID, op.TenantID, op.CreateUser, op.Status).
		Updates(map[string]any{"status": state, "reason": reason, "update_time": now, "update_user": op.CreateUser})
}
