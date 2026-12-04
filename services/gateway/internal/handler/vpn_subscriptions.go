package handler

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const vpnSubscriptionsPath = "/blade-vpn/subscriptions"

type vpnGrantInput struct {
	RequestID   string `json:"requestId" validate:"required" label_en:"Request ID"`
	OwnerUserID string `json:"ownerUserId" validate:"required" label_en:"Owner user ID"`
	VersionID   string `json:"versionId" validate:"required" label_en:"Version ID"`
	PanelID     string `json:"panelId" validate:"required" label_en:"Panel ID"`
}

func (*vpnGrantInput) strictJSON() {}

type vpnSubscriptionView struct {
	ID               snowflake.ID `json:"id"`
	PlanID           snowflake.ID `json:"planId,omitempty"`
	VersionID        snowflake.ID `json:"versionId"`
	VersionNo        int32        `json:"versionNo,omitempty"`
	PlanName         string       `json:"planName,omitempty"`
	DurationDays     int32        `json:"durationDays,omitempty"`
	QuotaBytes       string       `json:"quotaBytes"`
	State            string       `json:"state"`
	FailureCode      string       `json:"failureCode,omitempty"`
	StartsAt         int64        `json:"startsAt,omitempty"`
	ExpiresAt        int64        `json:"expiresAt,omitempty"`
	ServiceExpiresAt int64        `json:"serviceExpiresAt,omitempty"`
	UsedBytes        *string      `json:"usedBytes,omitempty"`
	UsageState       string       `json:"usageState,omitempty"`
}

type vpnSubscriptionSummary struct {
	CurrentPeriod       *vpnSubscriptionView `json:"currentPeriod,omitempty"`
	CurrentPeriodEndsAt int64                `json:"currentPeriodEndsAt,omitempty"`
	PurchasedUntil      int64                `json:"purchasedUntil,omitempty"`
	ServiceExpiresAt    int64                `json:"serviceExpiresAt,omitempty"`
	NextTrafficResetAt  int64                `json:"nextTrafficResetAt,omitempty"`
	TrafficResetPending bool                 `json:"trafficResetPending,omitempty"`
}

type vpnSubscriptionPage struct {
	*response.IPage[vpnSubscriptionView]
	Summary *vpnSubscriptionSummary `json:"summary,omitempty"`
}

type vpnSubscriptionLink struct {
	URL string `json:"url"`
}

func handleGrantSubscription(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionSubscriptionGrant, false, "无 VPN 订阅操作权限",
		HandleJSONToGRPC(nil, "", vpnGrantSubscriptionRequest,
			vpnSubscriptionRPC(s, true, v1.VPNServiceClient.GrantSubscription), vpnSubscriptionVO))
}

func handleListMySubscriptions(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionSubscriptionView, false, "无 VPN 订阅操作权限",
		HandleQueryToGRPC(nil, "", vpnMySubscriptionsRequest,
			vpnSubscriptionRPC(s, false, v1.VPNServiceClient.ListMySubscriptions), vpnSubscriptionPageVO))
}

func handleGetMySubscriptionLink(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionSubscriptionLink, false, "无 VPN 订阅操作权限",
		HandleQueryToGRPC(nil, "", vpnSubscriptionIDRequest,
			vpnSubscriptionRPC(s, false, v1.VPNServiceClient.GetMySubscriptionLink),
			func(out *v1.SubscriptionLink) vpnSubscriptionLink { return vpnSubscriptionLink{URL: out.GetUrl()} }))
}

func vpnSubscriptionPageVO(out *v1.ListMySubscriptionsResponse) vpnSubscriptionPage {
	rows := make([]vpnSubscriptionView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnSubscriptionVO(row))
	}
	page := vpnSubscriptionPage{IPage: response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))}
	if summary := out.GetSummary(); summary != nil {
		page.Summary = &vpnSubscriptionSummary{
			CurrentPeriodEndsAt: summary.GetCurrentPeriodEndsAt(),
			PurchasedUntil:      summary.GetPurchasedUntil(),
			ServiceExpiresAt:    summary.GetServiceExpiresAt(),
			NextTrafficResetAt:  summary.GetNextTrafficResetAt(),
			TrafficResetPending: summary.GetTrafficResetPending(),
		}
		if current := summary.GetCurrentPeriod(); current != nil {
			view := vpnSubscriptionVO(current)
			page.Summary.CurrentPeriod = &view
		}
	}
	return page
}

func vpnSubscriptionRPC[Req, Resp any](s *svc.ServiceContext, write bool, call func(v1.VPNServiceClient, context.Context, *Req, ...grpc.CallOption) (*Resp, error)) func(context.Context, *Req, ...grpc.CallOption) (*Resp, error) {
	return func(ctx context.Context, req *Req, opts ...grpc.CallOption) (*Resp, error) {
		if write {
			opts = append(opts, rpc.WithoutRetry())
		}
		out, err := call(s.VPNClient, ctx, req, opts...)
		if err == nil && isClientNil(out) {
			err = status.Error(codes.Unavailable, "empty upstream")
		}
		if err != nil {
			if bizCode, bizMsg, ok := xerr.ParseGrpcBizError(status.Convert(err).Message()); ok {
				if bizMsg == "" {
					bizMsg = xerr.MapErrMsg(bizCode)
				}
				return nil, xerr.NewCodeError(bizCode, bizMsg)
			}
		}
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Unknown, codes.DataLoss:
			return nil, xerr.NewCodeError(xerr.ServiceUnavailable, "VPN 订阅服务暂不可用")
		case codes.FailedPrecondition, codes.AlreadyExists:
			return nil, xerr.NewCodeError(xerr.RequestParamError, status.Convert(err).Message())
		default:
			return out, err
		}
	}
}

func vpnGrantSubscriptionRequest(ctx context.Context, in *vpnGrantInput) (*v1.GrantSubscriptionRequest, error) {
	if strings.TrimSpace(in.RequestID) == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请求标识不能为空")
	}
	ownerUserID, err := parseCanonicalPositiveID(in.OwnerUserID, "目标用户 ID")
	if err != nil {
		return nil, err
	}
	versionID, err := parseCanonicalPositiveID(in.VersionID, "套餐版本 ID")
	if err != nil {
		return nil, err
	}
	panelID, err := parseCanonicalPositiveID(in.PanelID, "面板 ID")
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(ctx, in.OwnerUserID, "")
	return &v1.GrantSubscriptionRequest{
		RequestId:   in.RequestID,
		OwnerUserId: ownerUserID,
		VersionId:   versionID,
		PanelId:     panelID,
	}, nil
}

func parseCanonicalPositiveID(raw, label string) (int64, error) {
	if raw == "" {
		return 0, xerr.NewCodeError(xerr.RequestParamError, label+"不能为空")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, xerr.NewCodeError(xerr.RequestParamError, label+"必须为正整数")
		}
	}
	if raw[0] == '0' {
		return 0, xerr.NewCodeError(xerr.RequestParamError, label+"不能为 0 或包含前导零")
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
		return 0, xerr.NewCodeError(xerr.RequestParamError, label+"格式无效")
	}
	return id, nil
}

func vpnMySubscriptionsRequest(r *http.Request) (*v1.ListMySubscriptionsRequest, error) {
	query, err := vpnQuery(r, "current", "size")
	if err != nil {
		return nil, err
	}
	current, size, err := vpnPlanPage(query.Get("current"), query.Get("size"))
	return &v1.ListMySubscriptionsRequest{Current: current, Size: size}, err
}

func vpnSubscriptionIDRequest(r *http.Request) (*v1.SubscriptionIDRequest, error) {
	query, err := vpnQuery(r, "id")
	if err != nil {
		return nil, err
	}
	id, err := vpnPlanID(query.Get("id"))
	return &v1.SubscriptionIDRequest{Id: id}, err
}

func vpnSubscriptionVO(row *v1.SubscriptionView) vpnSubscriptionView {
	return vpnSubscriptionView{
		ID: snowflake.ID(row.GetId()), PlanID: snowflake.ID(row.GetPlanId()), VersionID: snowflake.ID(row.GetVersionId()),
		VersionNo: row.GetVersionNo(), PlanName: row.GetPlanName(), DurationDays: row.GetDurationDays(),
		QuotaBytes: strconv.FormatInt(row.GetQuotaBytes(), 10), State: row.GetState(), FailureCode: row.GetFailureCode(),
		StartsAt: row.GetStartsAt(), ExpiresAt: row.GetExpiresAt(), ServiceExpiresAt: row.GetServiceExpiresAt(),
		UsedBytes: vpnOptionalInt64(row.UsedBytes), UsageState: row.GetUsageState(),
	}
}

func vpnOptionalInt64(value *int64) *string {
	if value == nil {
		return nil
	}
	formatted := strconv.FormatInt(*value, 10)
	return &formatted
}
