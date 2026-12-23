// Package server 实现 VPN 面板、账户和订阅服务。
package server

import (
	"context"
	"slices"
	"time"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	inboundDiscovered  int16 = 1
	inboundPublished   int16 = 2
	inboundQuarantined int16 = 3
)

type panelInbound struct {
	database.BaseEntity
	PanelID          snowflake.ID
	Protocol         string
	Tag              string
	Transport        string
	Security         string
	Missing          bool
	Reappeared       bool
	IsolatedRevision snowflake.ID
}

// TableName 返回平台面板入站目录表。
func (panelInbound) TableName() string { return "blade_vpn_panel_inbound" }

type inboundIdentity struct {
	protocol string
	tag      string
}

func panelInbounds(ctx context.Context, db *gorm.DB, panelID snowflake.ID) *gorm.DB {
	ctx = database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}))
	return db.WithContext(ctx).Model(&panelInbound{}).Where("panel_id = ? AND is_deleted = 0", panelID)
}

// GetPanelInbounds 返回当前平台面板的持久化目录。
func (s *Server) GetPanelInbounds(ctx context.Context, req *v1.PanelIDRequest) (*v1.PanelInboundCatalog, error) {
	if _, err := s.panelAccess(ctx, v1.PermissionPanelView); err != nil {
		return nil, err
	}
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "面板 ID 无效")
	}
	var out *v1.PanelInboundCatalog
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row, err := loadPanelShare(ctx, tx, req.GetId(), "")
		if err != nil {
			return err
		}
		out, err = readPanelInbounds(ctx, tx, row)
		return err
	})
	return out, panelCatalogError(err)
}

// RefreshPanelInbounds 从受管面板采样，失败时保留最近一次成功目录。
func (s *Server) RefreshPanelInbounds(ctx context.Context, req *v1.PanelIDRequest) (*v1.PanelInboundCatalog, error) {
	policy, err := s.panelAccess(ctx, v1.PermissionPanelProbe)
	if err != nil {
		return nil, err
	}
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "面板 ID 无效")
	}
	row, err := loadPanel(ctx, s.db, req.GetId(), "", false)
	if err != nil {
		return nil, err
	}
	attemptedAt := time.Now().UTC().Truncate(time.Millisecond)
	client, fetchErr := s.panels.client(row)
	var items []marzban.Inbound
	if fetchErr == nil {
		items, fetchErr = client.ListInbounds(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	var out *v1.PanelInboundCatalog
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		current, err := loadPanel(ctx, tx, row.ID.Int64(), "", true)
		if err != nil {
			return err
		}
		if row.Revision != current.Revision {
			return status.Error(codes.Aborted, "刷新期间面板配置已变化，请重试")
		}
		if current.InboundAttemptedAt != nil && !attemptedAt.After(*current.InboundAttemptedAt) {
			out, err = readPanelInbounds(ctx, tx, current)
			return err
		}
		current.InboundAttemptedAt = &attemptedAt
		current.InboundSyncOK = fetchErr == nil
		updates := map[string]any{"inbound_attempted_at": attemptedAt, "inbound_sync_ok": current.InboundSyncOK}
		if current.InboundSyncOK {
			syncedAt := time.Now().UTC().Truncate(time.Millisecond)
			actor, dept := snowflake.ID(policy.GetUserId()), snowflake.ID(policy.GetDeptId())
			same, err := sameInboundCatalog(ctx, tx, current.ID, items)
			if err != nil {
				return err
			}
			if err := mergePanelInbounds(ctx, tx, current.ID, items, actor, dept, syncedAt); err != nil {
				return err
			}
			if !same || current.InboundRevision == 0 {
				current.InboundRevision = snowflake.NextID()
				updates["inbound_revision"] = current.InboundRevision
			}
			current.InboundSyncedAt = &syncedAt
			updates["inbound_synced_at"] = syncedAt
		}
		if err := panelDB(ctx, tx).Where("id = ?", current.ID).UpdateColumns(updates).Error; err != nil {
			return err
		}
		out, err = readPanelInbounds(ctx, tx, current)
		return err
	})
	return out, panelCatalogError(err)
}

func readPanelInbounds(ctx context.Context, db *gorm.DB, row panelRow) (*v1.PanelInboundCatalog, error) {
	out := &v1.PanelInboundCatalog{CreateProtocol: row.CreateProtocol, Revision: row.InboundRevision.Int64()}
	if row.InboundAttemptedAt != nil {
		out.AttemptedAt = row.InboundAttemptedAt.UTC().Format(time.RFC3339Nano)
		out.SyncState = v1.PanelInboundCatalog_STALE
	}
	if row.InboundSyncedAt != nil {
		out.SyncedAt = row.InboundSyncedAt.UTC().Format(time.RFC3339Nano)
	}
	if row.InboundSyncOK {
		out.SyncState = v1.PanelInboundCatalog_SYNCED
	}
	var rows []panelInbound
	if err := panelInbounds(ctx, db, row.ID).Order("missing, protocol, tag").Find(&rows).Error; err != nil {
		return nil, err
	}
	out.Records = make([]*v1.PanelInboundView, 0, len(rows))
	for _, item := range rows {
		out.Records = append(out.Records, &v1.PanelInboundView{
			Id: item.ID.Int64(), Tag: item.Tag, Protocol: item.Protocol, Transport: item.Transport,
			Security: item.Security, Missing: item.Missing, Published: item.Status == inboundPublished,
			Reappeared: item.Reappeared, Isolated: row.InboundRevision != 0 && item.IsolatedRevision == row.InboundRevision,
		})
	}
	return out, nil
}

func sameInboundCatalog(ctx context.Context, db *gorm.DB, id snowflake.ID, items []marzban.Inbound) (bool, error) {
	var rows []panelInbound
	if err := panelInbounds(ctx, db, id).Where("missing = ?", false).Find(&rows).Error; err != nil {
		return false, err
	}
	local := make([]marzban.Inbound, 0, len(rows))
	for _, row := range rows {
		local = append(local, marzban.Inbound{Protocol: row.Protocol, Tag: row.Tag, Transport: row.Transport, Security: row.Security})
	}
	remote := make(map[inboundIdentity]marzban.Inbound, len(items))
	for _, item := range items {
		remote[inboundIdentity{item.Protocol, item.Tag}] = item
	}
	return len(local) == len(remote) && !slices.ContainsFunc(local, func(item marzban.Inbound) bool {
		return remote[inboundIdentity{item.Protocol, item.Tag}] != item
	}), nil
}

func mergePanelInbounds(ctx context.Context, db *gorm.DB, panelID snowflake.ID, items []marzban.Inbound, actor, dept snowflake.ID, now time.Time) error {
	var saved []panelInbound
	if err := panelInbounds(ctx, db, panelID).Find(&saved).Error; err != nil {
		return err
	}
	remaining := make(map[inboundIdentity]panelInbound, len(saved))
	for _, item := range saved {
		remaining[inboundIdentity{item.Protocol, item.Tag}] = item
	}
	for _, item := range items {
		key := inboundIdentity{item.Protocol, item.Tag}
		old, found := remaining[key]
		delete(remaining, key)
		if !found {
			row := panelInbound{
				PanelID: panelID, Protocol: item.Protocol, Tag: item.Tag, Transport: item.Transport, Security: item.Security,
				BaseEntity: database.BaseEntity{
					ID: snowflake.NextID(), CreateUser: actor, CreateDept: dept, CreateTime: now,
					UpdateUser: actor, UpdateTime: now, Status: inboundDiscovered,
				},
			}
			if err := db.WithContext(database.WithSensitiveSQL(ctx)).Create(&row).Error; err != nil {
				return err
			}
			continue
		}
		if old.Missing || old.Transport != item.Transport || old.Security != item.Security {
			if err := panelInbounds(ctx, db, panelID).Where("id = ?", old.ID).Updates(map[string]any{
				"missing": false, "reappeared": old.Missing || old.Reappeared, "transport": item.Transport,
				"security": item.Security, "status": inboundQuarantined, "update_user": actor, "update_time": now,
			}).Error; err != nil {
				return err
			}
		}
	}
	for _, item := range remaining {
		if !item.Missing {
			if err := panelInbounds(ctx, db, panelID).Where("id = ?", item.ID).Updates(missingInboundUpdates(actor, now)).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

func markPanelInboundsMissing(ctx context.Context, db *gorm.DB, panelID, actor snowflake.ID, now time.Time) error {
	return panelInbounds(ctx, db, panelID).Where("missing = ?", false).Updates(missingInboundUpdates(actor, now)).Error
}

func missingInboundUpdates(actor snowflake.ID, now time.Time) map[string]any {
	return map[string]any{"missing": true, "status": inboundDiscovered, "update_user": actor, "update_time": now}
}

func panelCatalogError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, "面板入站目录暂不可用")
}
