// Package handler 实现协同工作台 (service-desk) 相关的网关 HTTP 路由处理器。
package handler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"time"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/sse"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

const maxSSEStreamLifetime = 30 * time.Minute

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
		IsRead:      n.GetIsRead(),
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

// sessionTokenDigest 返回令牌去除 Bearer 前缀后的 SHA-256 前 16 字节十六进制摘要（32 字符），用于 SSE 精准踢线且绝不保留原文。
func sessionTokenDigest(rawToken string) string {
	trimmed := strings.TrimSpace(rawToken)
	if len(trimmed) >= 7 && strings.EqualFold(trimmed[:7], "bearer ") {
		trimmed = strings.TrimSpace(trimmed[7:])
	}
	if trimmed == "" || strings.EqualFold(trimmed, "bearer") {
		return ""
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:16])
}

func extractRequestToken(r *http.Request) string {
	if r == nil {
		return ""
	}
	if tok := strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderBladeAuth)); tok != "" {
		return tok
	}
	return strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderAuthorization))
}

func resolveSSESessionKey(r *http.Request, claims *jwt.BladeClaims) string {
	if claims != nil && strings.TrimSpace(claims.SessionID) != "" {
		return strings.TrimSpace(claims.SessionID)
	}
	return sessionTokenDigest(extractRequestToken(r))
}

// handleNoticeSSEStream 提供多租户隔离的 Server-Sent Events 统一实时推送流（同时服务 /blade-realtime/stream 与兼容路径 /blade-desk/notice/stream）。
func handleNoticeSSEStream(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if svcCtx == nil || svcCtx.SSEHub == nil {
			response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.ServiceUnavailable, "实时通知未启用，请通过公告列表查询"))
			return
		}
		claims := jwt.FromClaims(r.Context())
		// 单流寿命为 min(claims.ExpiresAt, now + 30m)，既消除 5 分钟高频重连又防止旧令牌无限续存。
		deadline := time.Now().Add(maxSSEStreamLifetime)
		if claims != nil && claims.ExpiresAt != nil && claims.ExpiresAt.Time.Before(deadline) {
			deadline = claims.ExpiresAt.Time
		}
		ctx := sse.WithSessionKey(r.Context(), resolveSSESessionKey(r, claims))
		ctx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		svcCtx.SSEHub.StreamHandler()(w, r.WithContext(ctx))
	}
}
