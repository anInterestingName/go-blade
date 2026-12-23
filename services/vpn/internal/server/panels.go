package server

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func (s *Server) authorizePanel(ctx context.Context, permission, targetTenant string) (*jwt.BladeClaims, *systemv1.ResolveBusinessAccessResponse, error) {
	claims, err := requestClaims(ctx)
	if err != nil {
		return nil, nil, err
	}
	if claims.TenantID != tenant.DefaultTenantID {
		return nil, nil, status.Error(codes.PermissionDenied, "面板管理仅限获授权的平台运维")
	}
	req := &systemv1.ResolveBusinessAccessRequest{Permission: permission, TargetTenantId: targetTenant}
	if policy, ok := rpc.ResolvedBusinessAccess(ctx, req); ok {
		if !policy.GetAllowed() || !policy.GetAllData() || policy.GetUserId() != claims.UserID {
			return nil, nil, status.Error(codes.PermissionDenied, "面板管理仅限获授权的平台运维")
		}
		return claims, policy, nil
	}
	policy, err := s.access.ResolveBusinessAccess(ctx, req)
	switch status.Code(err) {
	case codes.OK:
	case codes.PermissionDenied, codes.Unauthenticated:
		return nil, nil, status.Error(status.Code(err), "面板管理授权失败")
	default:
		return nil, nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	if !policy.GetAllowed() || !policy.GetAllData() || policy.GetUserId() != claims.UserID {
		return nil, nil, status.Error(codes.PermissionDenied, "面板管理仅限获授权的平台运维")
	}
	return claims, policy, nil
}

func (s *Server) panelAccess(ctx context.Context, permission string) (*systemv1.ResolveBusinessAccessResponse, error) {
	_, policy, err := s.authorizePanel(ctx, permission, "")
	if err == nil && s.panels == nil {
		err = status.Error(codes.Unavailable, "数据库面板管理未启用")
	}
	return policy, err
}

func (row panelRow) view() *v1.PanelView {
	out := &v1.PanelView{
		Id: row.ID.Int64(), Revision: row.Revision, Key: row.PanelKey, Name: row.Name, Origin: row.Origin,
		CredentialsSet: len(row.AdminUsername) > 0 && len(row.AdminPassword) > 0,
		Enabled:        row.Status == 1, CreateProtocol: row.CreateProtocol,
	}
	if len(row.AdminUsername) > 0 {
		out.MaskedUsername = "******"
	}
	if row.SampledAt != nil {
		out.Probe = &v1.GetPanelStatusResponse{
			Status: v1.GetPanelStatusResponse_PanelStatus(row.ProbeStatus), Version: row.ProbeVersion,
			SampledAt: row.SampledAt.UTC().Format(time.RFC3339Nano),
		}
	}
	return out
}

// ListPanels 分页返回平台面板和最近采样，支持关键字与状态筛选及全量状态计数。
func (s *Server) ListPanels(ctx context.Context, req *v1.ListPanelsRequest) (*v1.ListPanelsResponse, error) {
	if _, err := s.panelAccess(ctx, v1.PermissionPanelView); err != nil {
		return nil, err
	}
	current, size := req.GetCurrent(), req.GetSize()
	if current < 1 || current > 100000 || size < 1 || size > 100 {
		return nil, status.Error(codes.InvalidArgument, "分页超出范围")
	}
	keyword := strings.TrimSpace(req.GetKeyword())
	if utf8.RuneCountInString(keyword) > 100 {
		return nil, status.Error(codes.InvalidArgument, "搜索关键字过长")
	}
	filterStatus := strings.TrimSpace(req.GetStatus())
	switch filterStatus {
	case "", "all", "connected", "alert", "disabled":
	default:
		return nil, status.Error(codes.InvalidArgument, "面板状态筛选无效")
	}
	out := &v1.ListPanelsResponse{Current: current, Size: size}
	var rows []panelRow
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		baseQ := panelDB(ctx, tx)
		if keyword != "" {
			like := "%" + strings.ToLower(keyword) + "%"
			baseQ = baseQ.Where("(LOWER(name) LIKE ? OR LOWER(panel_key) LIKE ? OR LOWER(origin) LIKE ?)", like, like, like)
		}
		var counts struct {
			AllCount       int64 `gorm:"column:all_count"`
			ConnectedCount int64 `gorm:"column:connected_count"`
			AlertCount     int64 `gorm:"column:alert_count"`
			DisabledCount  int64 `gorm:"column:disabled_count"`
		}
		if err := baseQ.Session(&gorm.Session{}).Select(
			"COUNT(*) AS all_count, " +
				"COALESCE(SUM(CASE WHEN status = 1 AND probe_status = 1 THEN 1 ELSE 0 END), 0) AS connected_count, " +
				"COALESCE(SUM(CASE WHEN status = 1 AND probe_status <> 1 THEN 1 ELSE 0 END), 0) AS alert_count, " +
				"COALESCE(SUM(CASE WHEN status <> 1 THEN 1 ELSE 0 END), 0) AS disabled_count",
		).Scan(&counts).Error; err != nil {
			return err
		}
		out.StatusCounts = &v1.PanelStatusCounts{
			All:       counts.AllCount,
			Connected: counts.ConnectedCount,
			Alert:     counts.AlertCount,
			Disabled:  counts.DisabledCount,
		}
		listQ := baseQ.Session(&gorm.Session{})
		switch filterStatus {
		case "connected":
			listQ = listQ.Where("status = 1 AND probe_status = 1")
		case "alert":
			listQ = listQ.Where("status = 1 AND probe_status <> 1")
		case "disabled":
			listQ = listQ.Where("status <> 1")
		}
		if err := listQ.Count(&out.Total).Error; err != nil {
			return err
		}
		return listQ.Order("id DESC").Limit(int(size)).Offset(int((current - 1) * size)).Find(&rows).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "面板列表暂不可用")
	}
	for _, row := range rows {
		out.Records = append(out.Records, row.view())
	}
	return out, nil
}

// GetPanel 查询单块面板的脱敏配置。
func (s *Server) GetPanel(ctx context.Context, req *v1.PanelIDRequest) (*v1.PanelView, error) {
	if _, err := s.panelAccess(ctx, v1.PermissionPanelView); err != nil {
		return nil, err
	}
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "面板 ID 无效")
	}
	row, err := loadPanel(ctx, s.db, req.GetId(), "", false)
	if err != nil {
		return nil, err
	}
	return row.view(), nil
}

// SavePanel 创建或按修订更新平台面板。空凭据保留原密文。
func (s *Server) SavePanel(ctx context.Context, req *v1.SavePanelRequest) (*v1.PanelView, error) {
	policy, err := s.panelAccess(ctx, v1.PermissionPanelEdit)
	if err != nil {
		return nil, err
	}
	create := req.GetId() == 0
	name := strings.TrimSpace(req.GetName())
	if req.GetId() < 0 || (create && req.GetRevision() != 0) || (!create && req.GetRevision() < 1) ||
		!panelKeyPattern.MatchString(req.GetKey()) || utf8.RuneCountInString(name) > 80 || name == "" ||
		len(req.GetUsername()) > 128 || len(req.GetPassword()) > 512 ||
		(req.GetUsername() != "" && strings.TrimSpace(req.GetUsername()) != req.GetUsername()) ||
		(create && (req.GetUsername() == "" || req.GetPassword() == "")) ||
		(req.GetCreateProtocol() != "" && !config.ValidCreateProtocol(req.GetCreateProtocol())) {
		return nil, status.Error(codes.InvalidArgument, "面板标识、名称、凭据或协议无效")
	}
	if err := s.panels.validateOrigin(ctx, req.GetOrigin()); err != nil {
		return nil, err
	}
	origin := strings.ToLower(strings.TrimSuffix(req.GetOrigin(), "/"))
	now := time.Now().UTC()
	actor := snowflake.ID(policy.GetUserId())
	row := panelRow{PanelKey: req.GetKey(), Revision: 1, CreateUser: actor, CreateDept: snowflake.ID(policy.GetDeptId()), CreateTime: now}
	var resetProbe bool
	ctx = database.WithSensitiveSQL(ctx)
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if create {
			row.ID = snowflake.NextID()
		} else {
			existing, err := loadPanel(ctx, tx, req.GetId(), "", true)
			if err != nil {
				return err
			}
			if existing.Revision != req.GetRevision() || existing.PanelKey != req.GetKey() {
				return status.Error(codes.Aborted, "面板配置已变化，请刷新后重试")
			}
			if existing.Origin != origin {
				if err := s.checkPanelReferences(ctx, tx, existing.PanelKey); err != nil {
					return err
				}
				if existing.InboundSyncedAt != nil {
					if err := markPanelInboundsMissing(ctx, tx, existing.ID, actor, now); err != nil {
						return err
					}
				}
			}
			row = existing
			row.Revision++
		}
		resetProbe = row.Origin != origin || req.GetUsername() != "" || req.GetPassword() != ""
		if resetProbe || row.CreateProtocol != req.GetCreateProtocol() || (row.Status == 1) != req.GetEnabled() {
			row.InboundSyncOK, row.InboundRevision = false, 0
		}
		row.Name, row.Origin, row.CreateProtocol = name, origin, req.GetCreateProtocol()
		row.UpdateUser, row.UpdateTime, row.Status = actor, now, 2
		if req.GetEnabled() {
			row.Status = 1
		}
		if req.GetUsername() != "" {
			ciphertext, err := s.panels.keys.seal(row.ID, "username", req.GetUsername())
			if err != nil {
				return status.Error(codes.Internal, "无法保存面板凭据")
			}
			row.AdminUsername = ciphertext
		}
		if req.GetPassword() != "" {
			ciphertext, err := s.panels.keys.seal(row.ID, "password", req.GetPassword())
			if err != nil {
				return status.Error(codes.Internal, "无法保存面板凭据")
			}
			row.AdminPassword = ciphertext
		}
		if resetProbe {
			row.ProbeStatus, row.ProbeVersion, row.SampledAt = 0, "", nil
			row.InboundSyncOK = false
		}
		if create {
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
			if row.PanelKey == panelKey {
				return backfillHKPanelPlans(ctx, tx, row.ID)
			}
			return nil
		}
		return panelDB(ctx, tx).Where("id = ?", row.ID).Updates(map[string]any{
			"name": row.Name, "origin": row.Origin, "admin_username": row.AdminUsername, "admin_password": row.AdminPassword,
			"create_protocol": row.CreateProtocol, "revision": row.Revision, "status": row.Status, "update_user": actor, "update_time": now,
			"probe_status": row.ProbeStatus, "probe_version": row.ProbeVersion, "sampled_at": row.SampledAt,
			"inbound_sync_ok": row.InboundSyncOK, "inbound_revision": row.InboundRevision,
		}).Error
	})
	if err != nil {
		return nil, panelWriteError(err)
	}
	s.invalidatePanelMeta(ctx, row.PanelKey, row.Revision)
	if !create {
		s.invalidatePanelVersion(ctx, row.ID.Int64())
		if resetProbe || row.Status != 1 {
			s.invalidateSubLinksForPanel(ctx, row.PanelKey)
		}
	}
	return row.view(), nil
}

func (s *Server) checkPanelReferences(ctx context.Context, tx *gorm.DB, key string) error {
	var count int64
	// 全局引用检查显式遍历各租户，主表锁由调用方持有。
	if err := tx.WithContext(ctx).Table("blade_vpn_account").Where("panel_key = ? AND is_deleted = 0", key).Count(&count).Error; err != nil {
		return err
	}
	if count != 0 {
		return status.Error(codes.FailedPrecondition, "面板已有账户引用")
	}
	if err := tx.WithContext(ctx).Table("blade_vpn_account_operation").Where("panel_key = ? AND status IN (1,2,3) AND is_deleted = 0", key).Count(&count).Error; err != nil {
		return err
	}
	if count != 0 {
		return status.Error(codes.FailedPrecondition, "面板存在未完成的操作")
	}
	if s.subscriptionsEnabled {
		if err := tx.WithContext(ctx).Table("blade_vpn_subscription").
			Where("panel_key = ? AND is_deleted = 0 AND status BETWEEN ? AND ?", key, subscriptionQueued, subscriptionConfirming).
			Count(&count).Error; err != nil {
			return err
		}
		if count != 0 {
			return status.Error(codes.FailedPrecondition, "面板存在未完成的订阅")
		}
	}
	return checkPanelPlanReferences(ctx, tx, key)
}

func panelWriteError(err error) error {
	if isDuplicate(err) {
		return status.Error(codes.AlreadyExists, "面板标识已使用")
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, "面板配置暂不可写入")
}

// DeletePanel 逻辑删除没有账户或进行中操作引用的面板。
func (s *Server) DeletePanel(ctx context.Context, req *v1.PanelRevisionRequest) (*v1.PanelView, error) {
	policy, err := s.panelAccess(ctx, v1.PermissionPanelEdit)
	if err != nil {
		return nil, err
	}
	if req.GetId() <= 0 || req.GetRevision() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "面板 ID 或修订无效")
	}
	var row panelRow
	ctx = database.WithSensitiveSQL(ctx)
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		row, err = loadPanel(ctx, tx, req.GetId(), "", true)
		if err != nil {
			return err
		}
		if row.Revision != req.GetRevision() {
			return status.Error(codes.Aborted, "面板配置已变化，请刷新后重试")
		}
		if err := s.checkPanelReferences(ctx, tx, row.PanelKey); err != nil {
			return err
		}
		row.Revision++
		row.Status = 2
		return panelDB(ctx, tx).Where("id = ?", row.ID).Updates(map[string]any{
			"is_deleted": 1, "status": 2, "revision": row.Revision, "update_user": policy.GetUserId(), "update_time": time.Now().UTC(),
		}).Error
	})
	if err != nil {
		return nil, panelWriteError(err)
	}
	s.panels.mu.Lock()
	if entry, exists := s.panels.cache[row.ID]; exists {
		entry.client.Close()
		delete(s.panels.cache, row.ID)
	}
	s.panels.mu.Unlock()
	s.invalidatePanelMeta(ctx, row.PanelKey, row.Revision)
	s.invalidatePanelVersion(ctx, row.ID.Int64())
	s.invalidateSubLinksForPanel(ctx, row.PanelKey)
	return row.view(), nil
}

func samplePanel(ctx context.Context, panel Panel, err error) *v1.GetPanelStatusResponse {
	var version string
	if err == nil {
		version, err = panel.Version(ctx)
	}
	state := v1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED
	switch {
	case errors.Is(err, marzban.ErrAuthentication):
		state = v1.GetPanelStatusResponse_PANEL_STATUS_AUTH_FAILED
	case errors.Is(err, marzban.ErrResponse):
		state = v1.GetPanelStatusResponse_PANEL_STATUS_INVALID_RESPONSE
	case err != nil:
		state = v1.GetPanelStatusResponse_PANEL_STATUS_UNREACHABLE
	}
	return &v1.GetPanelStatusResponse{Status: state, Version: version, SampledAt: time.Now().UTC().Format(time.RFC3339Nano)}
}

// ProbePanel 使用独立客户端重新鉴权并保存当前配置的探测结果。
func (s *Server) ProbePanel(ctx context.Context, req *v1.PanelIDRequest) (*v1.PanelView, error) {
	if _, err := s.panelAccess(ctx, v1.PermissionPanelProbe); err != nil {
		return nil, err
	}
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "面板 ID 无效")
	}
	row, err := loadPanel(ctx, s.db, req.GetId(), "", false)
	if err != nil {
		return nil, err
	}
	client, err := s.panels.fresh(row)
	if client != nil {
		defer client.Close()
	}
	result := samplePanel(ctx, client, err)
	stamp, _ := time.Parse(time.RFC3339Nano, result.SampledAt)
	stamp = stamp.Truncate(time.Millisecond)
	writeCtx, cancel := context.WithTimeout(database.WithSensitiveSQL(context.WithoutCancel(ctx)), time.Second)
	defer cancel()
	saved := s.db.WithContext(writeCtx).Table("blade_vpn_panel").Where("id = ? AND is_deleted = 0 AND revision = ? AND (sampled_at IS NULL OR sampled_at <= ?)", row.ID, row.Revision, stamp).
		UpdateColumns(map[string]any{"probe_status": result.Status, "probe_version": result.Version, "sampled_at": stamp})
	if saved.Error != nil {
		return nil, panelWriteError(saved.Error)
	}
	if saved.RowsAffected == 0 {
		current, err := loadPanel(writeCtx, s.db, req.GetId(), "", false)
		if err != nil {
			return nil, err
		}
		if current.Revision != row.Revision {
			return nil, status.Error(codes.Aborted, "探测期间面板配置已变化，请重试")
		}
		return current.view(), nil
	}
	row.ProbeStatus, row.ProbeVersion, row.SampledAt = int32(result.Status), result.Version, &stamp
	return row.view(), nil
}
