// Package server 查询面板上可被平台认领的账户。
package server

import (
	"context"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ListClaimableAccounts 经平台权限复核后列出面板上可认领的用户名。
func (s *Server) ListClaimableAccounts(ctx context.Context, req *v1.ListClaimableAccountsRequest) (*v1.ListClaimableAccountsResponse, error) {
	keyword := strings.TrimSpace(req.GetKeyword())
	if req == nil || !marzban.ValidUsernameSearch(keyword) || req.GetOffset() < 0 {
		return nil, status.Error(codes.InvalidArgument, "用户名搜索词或分页参数无效")
	}
	if _, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{
		Permission: v1.PermissionAccountBind, CheckPermissionOnly: true,
	}); err != nil {
		return nil, err
	}
	target, panel, err := s.bindingPanel(ctx, req.PanelId)
	if err != nil {
		return nil, selectedPanelError(ctx, err)
	}
	remoteCtx, cancel := accountSnapshotContext(ctx)
	defer cancel()
	names, next, err := panel.SearchUsernames(remoteCtx, keyword, req.GetOffset())
	if err != nil {
		return nil, status.Error(codes.Unavailable, "面板用户名列表暂不可用")
	}
	names, err = s.unclaimedUsernames(ctx, target.PanelKey, names)
	if err != nil {
		return nil, err
	}
	return &v1.ListClaimableAccountsResponse{Usernames: names, NextOffset: next}, nil
}

func (s *Server) unclaimedUsernames(ctx context.Context, panel string, names []string) ([]string, error) {
	candidates := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		key := strings.ToLower(name)
		if _, exists := seen[key]; exists || !marzban.ValidUsername(name) || managedUsernamePattern.MatchString(key) {
			continue
		}
		seen[key] = struct{}{}
		candidates = append(candidates, name)
	}
	if len(candidates) == 0 {
		return candidates, nil
	}
	// 面板用户名全局永久占用。这里只查本批候选的占用键，包含停用和已删除绑定。
	var claimed []string
	err := s.db.WithContext(database.WithSensitiveSQL(ctx)).Raw(
		"SELECT username FROM blade_vpn_account WHERE panel_key = ? AND username IN ?", panel, candidates,
	).Scan(&claimed).Error
	if err != nil {
		return nil, status.Error(codes.Unavailable, "账户归属暂不可查询")
	}
	for _, name := range claimed {
		delete(seen, strings.ToLower(name))
	}
	out := candidates[:0]
	for _, name := range candidates {
		if _, available := seen[strings.ToLower(name)]; available {
			out = append(out, name)
		}
	}
	return out, nil
}
