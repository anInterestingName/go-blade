// Package handler 实现协同工作台 (service-desk) 相关的网关 HTTP 路由处理器。
package handler

import (
	"context"
	"net/http"
	"time"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

func toNoticeInfoVO(n *deskv1.NoticeInfo) *NoticeInfoVO {
	if n == nil {
		return nil
	}
	return &NoticeInfoVO{
		ID:          snowflake.ID(n.GetId()),
		TenantID:    n.GetTenantId(),
		Title:       n.GetTitle(),
		Category:    n.GetCategory(),
		ReleaseTime: n.GetReleaseTime(),
		Content:     n.GetContent(),
		Status:      n.GetStatus(),
		CreateUser:  snowflake.ID(n.GetCreateUser()),
		CreateDept:  snowflake.ID(n.GetCreateDept()),
		CreateTime:  n.GetCreateTime(),
	}
}

func toListNoticesVO(rpcResp *deskv1.ListNoticesResponse) *response.IPage[*NoticeInfoVO] {
	records := make([]*NoticeInfoVO, 0, len(rpcResp.GetRecords()))
	for _, n := range rpcResp.GetRecords() {
		if n == nil {
			continue
		}
		records = append(records, toNoticeInfoVO(n))
	}
	return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
}

// handleNoticeSSEStream 提供多租户隔离的 Server-Sent Events 通知公告实时流。
func handleNoticeSSEStream(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if svcCtx == nil || svcCtx.SSEHub == nil {
			response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.ServiceUnavailable, "实时通知未启用，请通过公告列表查询"))
			return
		}
		// 流到期或最多五分钟后重连，重新执行网关鉴权；不让旧访问令牌无限续存。
		deadline := time.Now().Add(5 * time.Minute)
		if claims := jwt.FromClaims(r.Context()); claims != nil && claims.ExpiresAt != nil && claims.ExpiresAt.Time.Before(deadline) {
			deadline = claims.ExpiresAt.Time
		}
		ctx, cancel := context.WithDeadline(r.Context(), deadline)
		defer cancel()
		svcCtx.SSEHub.StreamHandler()(w, r.WithContext(ctx))
	}
}
