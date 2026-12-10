package server

import (
	"context"
	"crypto/rand"
	"errors"
	"regexp"
	"strconv"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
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

var (
	operationKeyPattern    = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)
	managedUsernamePattern = regexp.MustCompile(`(?i)^bladevpn_[0-9]{1,19}$`)
)

// AccountWriter 提供单块面板的安全变更、创建归属回读与流量幂等重置。
type AccountWriter interface {
	CreateAccount(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	FindCreatedAccount(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	ChangeAccount(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	ResetAccountUsage(context.Context, string, string) (marzban.AccountSnapshot, error)
}

type accountOperation struct {
	ID              snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	RequestID       string
	Action          string
	AccountID       snowflake.ID
	PanelKey        string `gorm:"default:hk"`
	Username        string
	RemoteCreatedAt string
	CreationMarker  string
	Protocol        string
	OwnerUserID     snowflake.ID
	OwnerDeptID     snowflake.ID
	DesiredEnabled  *bool
	QuotaBytes      *int64
	ExpiresAt       *int64
	Reason          string
	TenantID        string
	CreateUser      snowflake.ID
	CreateDept      snowflake.ID
	CreateTime      time.Time
	UpdateUser      snowflake.ID
	UpdateTime      time.Time
	Status          int16
	IsDeleted       int16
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
	ctx, policy, err := s.managedAccess(ctx, v1.AccountChangePermission(req.GetAction()), req.GetOwnerUserId())
	if err != nil {
		return nil, err
	}
	owner := snowflake.ID(req.GetOwnerUserId())
	dept := snowflake.ID(policy.GetTargetDeptId())
	accountID := snowflake.ID(req.GetAccountId())
	var binding accountBinding
	if req.GetAction() == "create" {
		if !policy.GetTargetUserValid() || !matchesAccountScope(policy, owner, dept) {
			return nil, status.Error(codes.PermissionDenied, "关联用户不在当前授权范围")
		}
		binding.PanelKey, err = s.selectedPanelKey(ctx, req.PanelId)
		if err != nil {
			return nil, err
		}
	} else {
		binding, err = s.lookupScopedAccount(ctx, req.GetAccountId())
		if err != nil {
			return nil, err
		}
		owner, dept = binding.OwnerUserID, binding.OwnerDeptID
	}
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
	id := snowflake.NextID()
	if req.GetAction() == "create" {
		if expires := req.GetExpiresAt(); expires != 0 && expires <= time.Now().Unix() {
			return nil, status.Error(codes.InvalidArgument, "新账户到期时间必须在未来或设为不限")
		}
		accountID = id
		binding.Username = "bladevpn_" + strconv.FormatInt(id.Int64(), 10)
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
	if err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, op.OwnerUserID); err != nil {
			return err
		}
		if op.Action == "create" {
			if err := requireAvailableAccountOwner(ctx, tx, op.OwnerUserID); err != nil {
				return err
			}
		} else if err := checkAccountOperationSubscription(ctx, tx, op); err != nil {
			return err
		}
		target, err := s.lockPanelTarget(ctx, tx, op.PanelKey, op.Action == "create")
		if err != nil {
			return err
		}
		if op.Action == "create" {
			op.Protocol = target.CreateProtocol
			if op.Protocol == "" {
				return status.Error(codes.FailedPrecondition, "面板尚未配置创建协议")
			}
		}
		return tx.Create(&op).Error
	}); err != nil {
		if !isDuplicate(err) && status.Code(err) != codes.AlreadyExists && status.Code(err) != codes.FailedPrecondition {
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
	return s.advanceOperation(ctx, op)
}

func checkAccountOperationSubscription(ctx context.Context, tx *gorm.DB, op accountOperation) error {
	var count int64
	rows := subscriptionRows(ctx, tx).Where("vpn_account_id = ?", op.AccountID).Session(&gorm.Session{})
	if err := rows.Where("(status BETWEEN ? AND ? AND (starts_at <= ? OR renewal_subscription_id IS NOT NULL)) OR traffic_state = ? OR cancel_state = ? OR reset_state = ?",
		subscriptionQueued, subscriptionConfirming, time.Now().Unix(), trafficPrepared, cancelCancelling, resetPending).Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return status.Error(codes.FailedPrecondition, "VPN 账户有待处理或待核实的订阅操作")
	}
	if op.Action != "quota" && op.Action != "expiry" {
		return nil
	}
	if err := rows.Where("status = ?", subscriptionDelivered).Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return status.Error(codes.FailedPrecondition, "订阅账户的配额及到期由套餐权益管理")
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
	}
	if !valid || (req.PanelId != nil && (req.GetAction() != "create" || req.GetPanelId() <= 0)) ||
		(req.GetAction() != "create" && (req.GetAccountId() <= 0 || req.GetOwnerUserId() != 0)) {
		return status.Error(codes.InvalidArgument, "账户操作参数无效")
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
		Where("tenant_id = ? AND create_user = ? AND is_deleted = 0", tenant.FromTenant(ctx), actor)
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
	ctx, policy, err := s.managedAccess(ctx, v1.PermissionAccountOperations, 0)
	if err != nil {
		return nil, err
	}
	var op accountOperation
	err = s.operationRows(ctx, snowflake.ID(policy.GetUserId())).Where("id = ?", req.GetId()).Take(&op).Error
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
	ctx, policy, err = s.managedAccess(ctx, v1.AccountChangePermission(op.Action), owner)
	if err != nil {
		return nil, err
	}
	if owner > 0 && (!policy.GetTargetUserValid() || !matchesAccountScope(policy, op.OwnerUserID, snowflake.ID(policy.GetTargetDeptId()))) {
		return nil, status.Error(codes.PermissionDenied, "关联用户不在当前授权范围")
	}
	if owner == 0 {
		row, err := s.lookupScopedAccount(ctx, op.AccountID.Int64())
		if err != nil {
			return nil, err
		}
		if row.PanelKey != op.PanelKey || row.Username != op.Username || row.RemoteCreatedAt != op.RemoteCreatedAt {
			return nil, status.Error(codes.FailedPrecondition, "账户绑定已变化")
		}
	}
	return s.advanceOperation(ctx, op)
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
		return s.finishOperation(ctx, op, operationConfigured, "", remote)
	}
	if op.Status == operationDispatching {
		return s.finishOperation(ctx, op, operationUnverified, "readback", marzban.AccountSnapshot{})
	}
	return op.view(), nil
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
	var snapshot marzban.AccountSnapshot
	if op.Action == "create" {
		if op.ExpiresAt != nil && *op.ExpiresAt != 0 && *op.ExpiresAt <= time.Now().Unix() {
			return s.persistDispatch(dispatch, op, operationRejected, "expiry", marzban.AccountSnapshot{})
		}
		snapshot, err = writer.CreateAccount(dispatch, op.Username, op.CreationMarker, op.Protocol, op.change())
	} else {
		snapshot, err = writer.ChangeAccount(dispatch, op.Username, op.RemoteCreatedAt, op.change())
	}
	switch {
	case err == nil:
		return s.persistDispatch(dispatch, op, operationConfigured, "", snapshot)
	case errors.Is(err, marzban.ErrUnsafeChange):
		return s.persistDispatch(dispatch, op, operationRejected, "unsafe", marzban.AccountSnapshot{})
	case errors.Is(err, marzban.ErrWriteRejected):
		return s.persistDispatch(dispatch, op, operationRejected, "rejected", marzban.AccountSnapshot{})
	}
	observation, observedErr := s.readOperation(dispatch, op)
	if observedErr == nil {
		return s.persistDispatch(dispatch, op, operationConfigured, "", observation)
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
	if op.Action == "create" {
		return writer.FindCreatedAccount(ctx, op.Username, op.CreationMarker, op.Protocol, op.change())
	}
	snapshot, err := panel.Account(ctx, op.Username)
	if err == nil && (snapshot.CreatedAt != op.RemoteCreatedAt || !op.change().Matches(snapshot)) {
		err = marzban.ErrResponse
	}
	return snapshot, err
}

func (s *Server) persistDispatch(ctx context.Context, op accountOperation, state int16, reason string, snapshot marzban.AccountSnapshot) (*v1.AccountOperation, error) {
	// 写请求超时后仍保留独立的短数据库预算。
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return s.finishOperation(saveCtx, op, state, reason, snapshot)
}

func (s *Server) finishOperation(ctx context.Context, op accountOperation, state int16, reason string, snapshot marzban.AccountSnapshot) (*v1.AccountOperation, error) {
	now := time.Now().UTC()
	db := s.db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}))
	var applied bool
	err := db.Transaction(func(tx *gorm.DB) error {
		if state == operationConfigured && op.Action == "create" {
			if err := lockAccountOwner(ctx, tx, op.OwnerUserID); err != nil {
				return err
			}
			if _, err := s.lockPanelTarget(ctx, tx, op.PanelKey, false); err != nil {
				return err
			}
		}
		result := updateOperation(ctx, tx, op, state, reason, now)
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
		return nil
	})
	if err != nil {
		if isDuplicate(err) && state == operationConfigured && op.Action == "create" {
			return s.finishOperation(ctx, op, operationUnverified, "binding_conflict", marzban.AccountSnapshot{})
		}
		return nil, status.Error(codes.Unavailable, "暂不可保存 VPN 操作结果")
	}
	if !applied {
		return s.currentOperation(ctx, op)
	}
	op.Status, op.Reason, op.UpdateTime = state, reason, now
	if (state == operationConfigured || state == operationUnverified) && op.Action != "create" && op.AccountID != 0 {
		s.invalidateSubLinksForAccount(ctx, op.TenantID, op.PanelKey, op.AccountID)
	}
	return op.view(), nil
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
