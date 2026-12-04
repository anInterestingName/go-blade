// Package server 提供业务记录引用的最小用户名称投影。
package server

import (
	"context"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ResolveReferencedUserLabels 将受控内网业务服务提供的已授权引用解析为同租户用户摘要。
func (s *SystemServer) ResolveReferencedUserLabels(ctx context.Context, req *v1.ResolveReferencedUserLabelsRequest) (*v1.ResolveReferencedUserLabelsResponse, error) {
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	if req.GetPurpose() != v1.ReferencedUserPurpose_REFERENCED_USER_PURPOSE_COMMERCE_ORDER_BUYER {
		return nil, status.Error(codes.InvalidArgument, "用户名称查询用途无效")
	}
	if len(req.GetUserIds()) == 0 || len(req.GetUserIds()) > 100 || utf8.RuneCountInString(req.GetKeyword()) > 254 {
		return nil, status.Error(codes.InvalidArgument, "用户名称查询参数无效")
	}
	ids := make([]int64, 0, len(req.GetUserIds()))
	for _, raw := range req.GetUserIds() {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
			return nil, status.Error(codes.InvalidArgument, "用户名称查询参数无效")
		}
		ids = append(ids, id)
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "用户名称暂不可用")
	}
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	// 业务服务已按主记录的数据范围筛选引用，名称来源只按租户和实际引用读取。
	ctx = database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}))
	q := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Select("id", "account", "name").
		Where("tenant_id = ? AND is_deleted = 0 AND id IN ?", tenant.FromTenant(ctx), ids)
	keyword := strings.ToLower(strings.TrimSpace(req.GetKeyword()))
	if keyword != "" {
		namePrefix := vpnOptionEscape.Replace(keyword) + "%"
		if strings.Contains(keyword, "@") {
			q = q.Where("(LOWER(name) LIKE ? ESCAPE '!' OR LOWER(TRIM(account)) = ?)", namePrefix, keyword)
		} else {
			q = q.Where("(LOWER(name) LIKE ? ESCAPE '!' OR (LOWER(account) LIKE ? ESCAPE '!' AND account NOT LIKE '%@%'))", namePrefix, namePrefix)
		}
	}
	var users []model.User
	if err := q.Order("id ASC").Find(&users).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "用户名称暂不可用")
	}
	out := &v1.ResolveReferencedUserLabelsResponse{}
	for _, user := range users {
		account := user.Account
		if strings.Contains(account, "@") {
			account = crypto.MaskEmail(account)
		}
		out.Users = append(out.Users, &v1.ReferencedUserLabel{Id: user.ID.String(), Name: user.Name, Account: account})
	}
	return out, nil
}
