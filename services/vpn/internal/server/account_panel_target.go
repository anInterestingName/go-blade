package server

import (
	"context"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func (s *Server) selectedPanelKey(ctx context.Context, id *int64) (string, error) {
	if id == nil {
		return panelKey, nil
	}
	if *id <= 0 {
		return "", status.Error(codes.InvalidArgument, "面板 ID 无效")
	}
	if _, err := s.panelAccess(ctx, v1.PermissionPanelView); err != nil {
		return "", err
	}
	// 已删除面板仍可标识历史请求。任何新写入在锁定目标时重新检查活跃记录。
	var row struct{ PanelKey string }
	err := s.db.WithContext(database.WithSensitiveSQL(ctx)).Table("blade_vpn_panel").
		Select("panel_key").Where("id = ?", *id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", status.Error(codes.NotFound, "面板不存在")
	}
	if err != nil {
		return "", status.Error(codes.Unavailable, "面板配置暂不可用")
	}
	return row.PanelKey, nil
}

func (s *Server) bindingPanel(ctx context.Context, id *int64) (panelRow, Panel, error) {
	key, err := s.selectedPanelKey(ctx, id)
	if err != nil {
		return panelRow{}, nil, err
	}
	if s.panels == nil {
		panel, err := s.readPanel(ctx, key)
		return panelRow{PanelKey: key}, panel, err
	}
	row, err := loadPanel(ctx, s.db, 0, key, false)
	if err != nil {
		return row, nil, err
	}
	if row.Status != 1 {
		return row, nil, status.Error(codes.FailedPrecondition, "面板已停用")
	}
	panel, err := s.panels.client(row)
	return row, panel, err
}

func previewTarget(req *v1.BindAccountRequest) string {
	return strings.Join([]string{req.GetUsername(), req.GetTenantId(), strconv.FormatInt(req.GetOwnerUserId(), 10)}, ":") + ":"
}

func (s *Server) previewVersion(row panelRow, req *v1.BindAccountRequest, createdAt string) (string, error) {
	if req.PanelId == nil {
		return createdAt, nil
	}
	sealed, err := s.panels.keys.seal(row.ID, "account-preview:"+row.Origin, previewTarget(req)+createdAt)
	if err != nil {
		return "", status.Error(codes.Internal, "无法生成账户预览")
	}
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

func (s *Server) verifyPreviewVersion(row panelRow, req *v1.BindAccountRequest) (string, error) {
	version := req.GetPreviewVersion()
	invalid := status.Error(codes.InvalidArgument, "请重新预览目标面板的账户")
	if len(version) > 256 {
		return "", invalid
	}
	if req.PanelId != nil {
		sealed, err := base64.RawURLEncoding.DecodeString(version)
		if err != nil {
			return "", invalid
		}
		clear, err := s.panels.keys.open(row.ID, "account-preview:"+row.Origin, sealed)
		if err != nil {
			return "", invalid
		}
		stamp, matches := strings.CutPrefix(clear, previewTarget(req))
		if !matches {
			return "", invalid
		}
		version = stamp
	}
	if _, err := time.Parse(time.RFC3339Nano, version); err != nil {
		return "", invalid
	}
	return version, nil
}

func selectedPanelError(ctx context.Context, err error) error {
	if errors.Is(err, marzban.ErrUnavailable) {
		return panelAccountError(ctx, err)
	}
	return err
}
