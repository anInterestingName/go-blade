package server

import (
	"context"
	"database/sql"
	"errors"
	"math/big"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const panelKey = "hk"

type accountBinding struct {
	ID              snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	PanelKey        string
	Username        string
	RemoteCreatedAt string
	OwnerUserID     snowflake.ID
	OwnerDeptID     snowflake.ID
	TenantID        string
	CreateUser      snowflake.ID
	CreateDept      snowflake.ID
	CreateTime      time.Time
	UpdateUser      snowflake.ID
	UpdateTime      time.Time
	Status          int16
	IsDeleted       int16
}

// TableName 返回 VPN 账户绑定表名。
func (accountBinding) TableName() string { return "blade_vpn_account" }

func (s *Server) accountAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
	claims, err := requestClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req.Permission == v1.PermissionAccountBind && claims.TenantID != tenant.DefaultTenantID {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "存量认领需要获授权的平台运营", "Only authorized platform operators can claim an existing account"))
	}
	if s.db == nil || s.inventoryOff {
		return nil, status.Error(codes.Unavailable, "VPN 账户管理未启用")
	}
	if policy, ok := rpc.ResolvedBusinessAccess(ctx, req); ok {
		if !policy.GetAllowed() || policy.GetUserId() != claims.UserID {
			return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
		}
		return policy, nil
	}
	policy, err := s.access.ResolveBusinessAccess(ctx, req)
	switch status.Code(err) {
	case codes.OK:
	case codes.PermissionDenied, codes.Unauthenticated:
		return nil, err
	default:
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	if !policy.GetAllowed() || policy.GetUserId() != claims.UserID {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
	}
	return policy, nil
}

func (s *Server) bindingTarget(ctx context.Context, req *v1.BindAccountRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
	if !marzban.ValidUsername(req.GetUsername()) || managedUsernamePattern.MatchString(req.GetUsername()) || !tenant.IsValidTenantID(req.GetTenantId()) || req.GetOwnerUserId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "用户名、目标租户或关联用户无效", "Invalid username, target tenant, or linked user"))
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{
		Permission: v1.PermissionAccountBind, TargetTenantId: req.GetTenantId(), TargetUserId: req.GetOwnerUserId(),
	})
	if err != nil {
		return nil, err
	}
	if !policy.GetTargetUserValid() {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "目标用户不可用", "The target user is unavailable"))
	}
	return policy, nil
}

// PreviewAccount 核对目标身份和精确远端账户，且不持久化归属。
func (s *Server) PreviewAccount(ctx context.Context, req *v1.BindAccountRequest) (*v1.AccountPreview, error) {
	if _, err := s.bindingTarget(ctx, req); err != nil {
		return nil, err
	}
	target, panel, err := s.bindingPanel(ctx, req.PanelId)
	if err != nil {
		return nil, selectedPanelError(ctx, err)
	}
	snapshot, err := panel.Account(ctx, req.GetUsername())
	if err != nil {
		return nil, panelAccountError(ctx, err)
	}
	version, err := s.previewVersion(target, req, snapshot.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &v1.AccountPreview{Snapshot: accountSnapshot(snapshot), Version: version}, nil
}

// BindAccount 重新核实关联用户及远端账户，以唯一约束写入确认的归属。
func (s *Server) BindAccount(ctx context.Context, req *v1.BindAccountRequest) (*v1.AccountView, error) {
	policy, err := s.bindingTarget(ctx, req)
	if err != nil {
		return nil, err
	}
	target, panel, err := s.bindingPanel(ctx, req.PanelId)
	if err != nil {
		return nil, selectedPanelError(ctx, err)
	}
	version, err := s.verifyPreviewVersion(target, req)
	if err != nil {
		return nil, err
	}
	snapshot, err := panel.Account(ctx, req.GetUsername())
	if err != nil {
		return nil, panelAccountError(ctx, err)
	}
	if snapshot.CreatedAt != version {
		return nil, status.Error(codes.FailedPrecondition, i18n.Text(ctx, "面板账户已变化，请重新预览", "The panel account has changed. Preview it again."))
	}
	now := time.Now().UTC()
	row := accountBinding{
		ID: snowflake.NextID(), PanelKey: target.PanelKey, Username: snapshot.Username, RemoteCreatedAt: snapshot.CreatedAt,
		OwnerUserID: snowflake.ID(req.GetOwnerUserId()), OwnerDeptID: snowflake.ID(policy.GetTargetDeptId()),
		TenantID: req.GetTenantId(), CreateUser: snowflake.ID(policy.GetUserId()), CreateDept: snowflake.ID(policy.GetDeptId()),
		CreateTime: now, UpdateUser: snowflake.ID(policy.GetUserId()), UpdateTime: now, Status: 1,
	}
	ctx = database.WithSensitiveSQL(tenant.WithTenant(ctx, req.GetTenantId()))
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		if err := requireAvailableAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		current, err := s.lockPanelTarget(ctx, tx, row.PanelKey, true)
		if err != nil {
			return err
		}
		if current.Revision != target.Revision {
			return status.Error(codes.FailedPrecondition, "面板配置已变化，请重新预览账户")
		}
		return tx.Create(&row).Error
	}); err != nil {
		if isDuplicate(err) {
			return nil, status.Error(codes.AlreadyExists, i18n.Text(ctx, "账户已有归属", "This account already has an owner"))
		}
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "账户归属暂不可写入")
	}
	view := accountView(row, snapshot, "available")
	view.PanelId = target.ID.Int64()
	return view, nil
}

// ListAccounts 使用授权范围的本地总数和分页，支持面板、关键字、状态筛选及按需全量状态聚合。
func (s *Server) ListAccounts(ctx context.Context, req *v1.ListAccountsRequest) (*v1.ListAccountsResponse, error) {
	current, size := req.GetCurrent(), req.GetSize()
	if current < 1 || current > 100000 || size < 1 || size > 20 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "分页超出范围", "Pagination is out of range"))
	}
	keyword := strings.TrimSpace(req.GetKeyword())
	if utf8.RuneCountInString(keyword) > 100 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "搜索关键字过长", "Keyword is too long"))
	}
	filterStatus := strings.TrimSpace(req.GetStatus())
	switch filterStatus {
	case "", "all", "active", "warn", "abnormal":
	default:
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "账户状态筛选无效", "Invalid account status filter"))
	}
	panelKeyFilter := strings.TrimSpace(req.GetPanelKey())
	if utf8.RuneCountInString(panelKeyFilter) > 32 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "面板标识过长", "Panel key is too long"))
	}
	ctx, policy, err := s.accountReadContext(ctx)
	if err != nil {
		return nil, err
	}
	var targetKey string
	if req.PanelId != nil {
		if req.GetPanelId() <= 0 {
			return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "面板 ID 无效", "Invalid panel ID"))
		}
		if _, err := s.panelAccess(ctx, v1.PermissionPanelView); err != nil {
			return nil, err
		}
		panel, err := loadPanel(ctx, s.db, req.GetPanelId(), "", false)
		if err != nil {
			return nil, err
		}
		targetKey = panel.PanelKey
	}
	includeSummary := req.GetIncludeSummary() || (filterStatus != "" && filterStatus != "all")
	out := &v1.ListAccountsResponse{Current: current, Size: size}
	if includeSummary {
		out.StatusCounts = &v1.AccountStatusCounts{}
	}
	if !policy.GetAllData() && !policy.GetIncludeSelf() && len(policy.GetDeptIds()) == 0 {
		return out, nil
	}
	var rows []accountBinding
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		baseQ := scopedAccounts(ctx, tx)
		if req.GetIncludeSummary() && req.PanelId == nil {
			var panelKeys []string
			if err := baseQ.Session(&gorm.Session{}).
				Where("panel_key <> ''").
				Distinct("panel_key").
				Order("panel_key ASC").
				Pluck("panel_key", &panelKeys).Error; err != nil {
				return err
			}
			out.PanelKeys = panelKeys
		}
		query := baseQ.Session(&gorm.Session{})
		if targetKey != "" {
			query = query.Where("panel_key = ?", targetKey)
		} else if panelKeyFilter != "" {
			query = query.Where("panel_key = ?", panelKeyFilter)
		}
		if keyword != "" {
			like := "%" + strings.ToLower(keyword) + "%"
			query = query.Where("(LOWER(username) LIKE ? OR LOWER(panel_key) LIKE ? OR CAST(owner_user_id AS TEXT) LIKE ?)", like, like, like)
		}
		if includeSummary {
			return query.Order("id DESC").Find(&rows).Error
		}
		if err := query.Count(&out.Total).Error; err != nil {
			return err
		}
		return query.Order("id DESC").Limit(int(size)).Offset(int((current - 1) * size)).Find(&rows).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "账户列表暂不可用")
	}
	if len(rows) == 0 {
		return out, nil
	}
	views, err := s.resolveAccountViews(ctx, rows)
	if err != nil {
		return nil, err
	}
	if !includeSummary {
		out.Records = views
		return out, nil
	}
	counts := &v1.AccountStatusCounts{All: int64(len(views))}
	filtered := make([]*v1.AccountView, 0, len(views))
	for _, view := range views {
		bucket := classifyAccountBucket(view)
		switch bucket {
		case "active":
			counts.Active++
		case "warn":
			counts.Warn++
		default:
			counts.Abnormal++
		}
		if filterStatus == "" || filterStatus == "all" || bucket == filterStatus {
			filtered = append(filtered, view)
		}
	}
	out.StatusCounts = counts
	out.Total = int64(len(filtered))
	offset := int((current - 1) * size)
	if offset < len(filtered) {
		end := min(offset+int(size), len(filtered))
		out.Records = filtered[offset:end]
	}
	return out, nil
}

func (s *Server) resolveAccountViews(ctx context.Context, rows []accountBinding) ([]*v1.AccountView, error) {
	subscriptions, err := s.accountSubscriptions(ctx, rows)
	if err != nil {
		return nil, err
	}
	remoteCtx, cancel := accountSnapshotContext(ctx)
	defer cancel()
	type panelBatch struct {
		names  []string
		id     int64
		remote map[string]marzban.AccountSnapshot
		err    error
	}
	batches := make(map[string]*panelBatch)
	now := time.Now()
	for _, row := range rows {
		batch := batches[row.PanelKey]
		if batch == nil {
			batch = &panelBatch{}
			batches[row.PanelKey] = batch
		}
		batch.names = append(batch.names, row.Username)
	}
	var pending sync.WaitGroup
	for key, batch := range batches {
		pending.Go(func() {
			id, panel, err := s.resolvePanel(remoteCtx, key)
			batch.id, batch.err = id, err
			if err == nil {
				panelCtx, panelCancel := s.panelAccountsContext(remoteCtx, len(batch.names))
				defer panelCancel()
				batch.remote, batch.err = panel.Accounts(panelCtx, batch.names)
			}
		})
	}
	pending.Wait()
	views := make([]*v1.AccountView, 0, len(rows))
	for _, row := range rows {
		batch := batches[row.PanelKey]
		snapshot, found := batch.remote[row.Username]
		state := "missing"
		if batch.err != nil {
			state = "unavailable"
		} else if found && snapshot.CreatedAt == row.RemoteCreatedAt {
			state = "available"
		}
		view := accountView(row, snapshot, state)
		view.PanelId = batch.id
		subscriptions[row.ID].attachToAccount(view, now, snapshot.UsedBytes)
		views = append(views, view)
	}
	return views, nil
}

func isAccountHighUsage(snapshot *v1.AccountSnapshot) bool {
	if snapshot == nil || snapshot.QuotaBytes == nil || *snapshot.QuotaBytes <= 0 {
		return false
	}
	used := snapshot.GetUsedBytes()
	quota := *snapshot.QuotaBytes
	if used >= quota {
		return true
	}
	if used <= 0 {
		return false
	}
	return new(big.Int).Mul(big.NewInt(used), big.NewInt(4)).
		Cmp(new(big.Int).Mul(big.NewInt(quota), big.NewInt(3))) >= 0
}

func classifyAccountBucket(view *v1.AccountView) string {
	snap := view.GetSnapshot()
	if view.GetRemoteState() != "available" || snap == nil ||
		snap.GetStatus() == "disabled" || snap.GetStatus() == "expired" {
		return "abnormal"
	}
	if snap.GetStatus() == "limited" || snap.GetStatus() == "on_hold" || isAccountHighUsage(snap) {
		return "warn"
	}
	return "active"
}

// GetAccount 检查本地归属与数据范围，再读取上游详情。
func (s *Server) GetAccount(ctx context.Context, req *v1.AccountIDRequest) (*v1.AccountView, error) {
	row, err := s.lookupAccount(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	subscriptions, err := s.accountSubscriptions(ctx, []accountBinding{row})
	if err != nil {
		return nil, err
	}
	remoteCtx, cancel := accountSnapshotContext(ctx)
	defer cancel()
	panelID, panel, err := s.resolvePanel(remoteCtx, row.PanelKey)
	var snapshot marzban.AccountSnapshot
	if err == nil {
		snapshot, err = panel.Account(remoteCtx, row.Username)
		if err == nil && snapshot.CreatedAt != row.RemoteCreatedAt {
			err = marzban.ErrNotFound
		}
	}
	if errors.Is(err, marzban.ErrNotFound) {
		return nil, panelAccountError(ctx, err)
	}
	state := "available"
	if err != nil {
		state = "unavailable"
	}
	view := accountView(row, snapshot, state)
	view.PanelId = panelID
	subscriptions[row.ID].attachToAccount(view, time.Now(), snapshot.UsedBytes)
	return view, nil
}

const (
	panelAccountBatchSize    = 50
	defaultPanelBatchTimeout = 2600 * time.Millisecond
	panelBatchTimeoutSlack   = 200 * time.Millisecond
	maxPanelAccountsTimeout  = 10 * time.Second
)

func accountSnapshotContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		// 给本地记录投影和 RPC 返回留出时间，以便上游超时时仍可返回本地结果。
		return context.WithDeadline(ctx, deadline.Add(-100*time.Millisecond))
	}
	return context.WithCancel(ctx)
}

func (s *Server) panelAccountsContext(ctx context.Context, userCount int) (context.Context, context.CancelFunc) {
	perBatch := defaultPanelBatchTimeout
	if s.panels != nil && s.panels.config.Timeout > 0 {
		perBatch = s.panels.config.Timeout
	}
	batches := max((userCount+panelAccountBatchSize-1)/panelAccountBatchSize, 1)
	budget := time.Duration(batches) * perBatch
	minBudget := perBatch + panelBatchTimeoutSlack
	if budget < minBudget {
		budget = minBudget
	}
	maxBudget := max(maxPanelAccountsTimeout, minBudget)
	if budget > maxBudget {
		budget = maxBudget
	}
	return context.WithTimeout(ctx, budget)
}

// GetAccountUsage 检查本地归属与数据范围，再查询近期用量总计。
func (s *Server) GetAccountUsage(ctx context.Context, req *v1.AccountIDRequest) (*v1.AccountUsage, error) {
	row, err := s.lookupAccount(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	panel, err := s.readPanel(ctx, row.PanelKey)
	if err != nil {
		return nil, panelAccountError(ctx, err)
	}
	used, err := panel.AccountUsage(ctx, row.Username, row.RemoteCreatedAt)
	if err != nil {
		return nil, panelAccountError(ctx, err)
	}
	return &v1.AccountUsage{UsedBytes: used}, nil
}

func (s *Server) accountReadContext(ctx context.Context) (context.Context, *systemv1.ResolveBusinessAccessResponse, error) {
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionAccountView})
	if err != nil {
		return ctx, nil, err
	}
	return accountScope(ctx, policy), policy, nil
}

func accountScope(ctx context.Context, policy *systemv1.ResolveBusinessAccessResponse) context.Context {
	scope := database.DataScope{
		Type: database.DataScopeUnion, DeptIDs: policy.GetDeptIds(), IncludeSelf: policy.GetIncludeSelf(),
		UserID: policy.GetUserId(), DeptColumn: "owner_dept_id", UserColumn: "owner_user_id",
	}
	if policy.GetAllData() {
		scope.Type = database.DataScopeAll
	}
	return database.WithSensitiveSQL(database.WithDataScope(ctx, scope))
}

func scopedAccounts(ctx context.Context, db *gorm.DB) *gorm.DB {
	return db.Model(&accountBinding{}).Where("tenant_id = ? AND is_deleted = 0 AND status = 1", tenant.FromTenant(ctx))
}

func (s *Server) lookupAccount(ctx context.Context, id int64) (accountBinding, error) {
	var row accountBinding
	if id <= 0 {
		return row, status.Error(codes.InvalidArgument, i18n.Text(ctx, "账户 ID 无效", "Invalid account ID"))
	}
	ctx, _, err := s.accountReadContext(ctx)
	if err != nil {
		return row, err
	}
	return s.lookupScopedAccount(ctx, id)
}

func (s *Server) lookupScopedAccount(ctx context.Context, id int64) (accountBinding, error) {
	var row accountBinding
	err := scopedAccounts(ctx, s.db.WithContext(ctx)).Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return row, status.Error(codes.NotFound, i18n.Text(ctx, "账户不存在", "Account not found"))
	}
	if err != nil {
		return row, status.Error(codes.Unavailable, "账户暂不可查询")
	}
	return row, nil
}

func isDuplicate(err error) bool {
	return database.ClassifyError(err) == database.ErrorDuplicateKey
}

func panelAccountError(ctx context.Context, err error) error {
	if errors.Is(err, marzban.ErrNotFound) {
		return status.Error(codes.NotFound, i18n.Text(ctx, "面板账户不存在", "Panel account not found"))
	}
	return status.Error(codes.Unavailable, "面板账户数据暂不可用")
}

func accountSnapshot(snapshot marzban.AccountSnapshot) *v1.AccountSnapshot {
	return &v1.AccountSnapshot{
		Status: snapshot.Status, UsedBytes: *snapshot.UsedBytes, QuotaBytes: snapshot.QuotaBytes, ExpiresAt: snapshot.ExpiresAt,
	}
}

func accountView(row accountBinding, snapshot marzban.AccountSnapshot, state string) *v1.AccountView {
	out := &v1.AccountView{
		Id: row.ID.Int64(), Username: row.Username, OwnerUserId: row.OwnerUserID.Int64(), RemoteState: state, PanelKey: row.PanelKey,
	}
	if state == "available" {
		out.Snapshot = accountSnapshot(snapshot)
	}
	return out
}
