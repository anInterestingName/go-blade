package handler

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
)

const vpnSubscriptionsPath = "/blade-vpn/subscriptions"

type vpnSubscriptionView struct {
	ID                   snowflake.ID `json:"id"`
	PlanID               snowflake.ID `json:"planId,omitempty"`
	VersionID            snowflake.ID `json:"versionId"`
	VersionNo            int32        `json:"versionNo,omitempty"`
	PlanName             string       `json:"planName,omitempty"`
	DurationDays         int32        `json:"durationDays,omitempty"`
	QuotaBytes           string       `json:"quotaBytes"`
	State                string       `json:"state"`
	FailureCode          string       `json:"failureCode,omitempty"`
	StartsAt             int64        `json:"startsAt,omitempty"`
	ExpiresAt            int64        `json:"expiresAt,omitempty"`
	ServiceExpiresAt     int64        `json:"serviceExpiresAt,omitempty"`
	UsedBytes            *string      `json:"usedBytes,omitempty"`
	UsageState           string       `json:"usageState,omitempty"`
	PlanTier             int32        `json:"planTier,omitempty"`
	ChangeType           string       `json:"changeType,omitempty"`
	SourceSubscriptionID snowflake.ID `json:"sourceSubscriptionId,omitempty"`
	SupersededByID       snowflake.ID `json:"supersededById,omitempty"`
	SupersededAt         int64        `json:"supersededAt,omitempty"`
	CancelState          string       `json:"cancelState,omitempty"`
	CancelledAt          int64        `json:"cancelledAt,omitempty"`
	OrderID              snowflake.ID `json:"orderId,omitempty"`
	FreezeReason         string       `json:"freezeReason,omitempty"`
	CancelReason         string       `json:"cancelReason,omitempty"`
	NodeNames            []string     `json:"nodeNames,omitempty"`
	NodeState            string       `json:"nodeState,omitempty"`
}

type vpnSubscriptionSummary struct {
	CurrentPeriod         *vpnSubscriptionView `json:"currentPeriod,omitempty"`
	CurrentPeriodEndsAt   int64                `json:"currentPeriodEndsAt,omitempty"`
	PurchasedUntil        int64                `json:"purchasedUntil,omitempty"`
	ServiceExpiresAt      int64                `json:"serviceExpiresAt,omitempty"`
	NextTrafficResetAt    int64                `json:"nextTrafficResetAt,omitempty"`
	TrafficResetPending   bool                 `json:"trafficResetPending,omitempty"`
	PendingDowngrade      *vpnSubscriptionView `json:"pendingDowngrade,omitempty"`
	PendingRenewalCount   int32                `json:"pendingRenewalCount,omitempty"`
	HasPendingChange      bool                 `json:"hasPendingChange,omitempty"`
	NodeChangeFailureCode string               `json:"nodeChangeFailureCode,omitempty"`
}

type vpnSubscriptionPage struct {
	*response.IPage[vpnSubscriptionView]
	Summary *vpnSubscriptionSummary `json:"summary,omitempty"`
}

type vpnSubscriptionLink struct {
	URL string `json:"url"`
}

func grantSubscriptionBeforeInvoke(_ context.Context, _ *http.Request, req *v1.GrantSubscriptionRequest) error {
	if strings.TrimSpace(req.GetRequestId()) == "" {
		return xerr.NewCodeError(xerr.RequestParamError, "请求标识不能为空")
	}
	if req.GetOwnerUserId() <= 0 || req.GetVersionId() <= 0 || req.GetPanelId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "用户、套餐版本或面板 ID 无效")
	}
	return nil
}

func vpnSubscriptionVO(row *v1.SubscriptionView) any {
	return vpnSubscriptionViewFromProto(row)
}

func listMySubscriptionsBeforeInvoke(_ context.Context, r *http.Request, req *v1.ListMySubscriptionsRequest) error {
	current, size, err := vpnPlanPageApply(r, req.GetCurrent(), req.GetSize())
	if err != nil {
		return err
	}
	req.Current = current
	req.Size = size
	return nil
}

func getMySubscriptionLinkBeforeInvoke(_ context.Context, _ *http.Request, req *v1.SubscriptionIDRequest) error {
	if req.GetId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "订阅 ID 无效")
	}
	return nil
}

func cancelMyPendingDowngradeBeforeInvoke(_ context.Context, _ *http.Request, req *v1.CancelMyDowngradeRequest) error {
	if req.GetId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "订阅 ID 无效")
	}
	return nil
}

func vpnSubscriptionPageVO(out *v1.ListMySubscriptionsResponse) any {
	rows := make([]vpnSubscriptionView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnSubscriptionViewFromProto(row))
	}
	page := vpnSubscriptionPage{IPage: response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))}
	if summary := out.GetSummary(); summary != nil {
		page.Summary = &vpnSubscriptionSummary{
			CurrentPeriodEndsAt:   summary.GetCurrentPeriodEndsAt(),
			PurchasedUntil:        summary.GetPurchasedUntil(),
			ServiceExpiresAt:      summary.GetServiceExpiresAt(),
			NextTrafficResetAt:    summary.GetNextTrafficResetAt(),
			TrafficResetPending:   summary.GetTrafficResetPending(),
			PendingRenewalCount:   summary.GetPendingRenewalCount(),
			HasPendingChange:      summary.GetHasPendingChange(),
			NodeChangeFailureCode: summary.GetNodeChangeFailureCode(),
		}
		if current := summary.GetCurrentPeriod(); current != nil {
			view := vpnSubscriptionViewFromProto(current)
			page.Summary.CurrentPeriod = &view
		}
		if pendingDown := summary.GetPendingDowngrade(); pendingDown != nil {
			view := vpnSubscriptionViewFromProto(pendingDown)
			page.Summary.PendingDowngrade = &view
		}
	}
	return page
}

func vpnSubscriptionViewFromProto(row *v1.SubscriptionView) vpnSubscriptionView {
	return vpnSubscriptionView{
		ID: snowflake.ID(row.GetId()), PlanID: snowflake.ID(row.GetPlanId()), VersionID: snowflake.ID(row.GetVersionId()),
		VersionNo: row.GetVersionNo(), PlanName: row.GetPlanName(), DurationDays: row.GetDurationDays(),
		QuotaBytes: strconv.FormatInt(row.GetQuotaBytes(), 10), State: row.GetState(), FailureCode: row.GetFailureCode(),
		StartsAt: row.GetStartsAt(), ExpiresAt: row.GetExpiresAt(), ServiceExpiresAt: row.GetServiceExpiresAt(),
		UsedBytes: vpnOptionalInt64(row.UsedBytes), UsageState: row.GetUsageState(),
		PlanTier: row.GetPlanTier(), ChangeType: row.GetChangeType(),
		SourceSubscriptionID: snowflake.ID(row.GetSourceSubscriptionId()),
		SupersededByID:       snowflake.ID(row.GetSupersededById()),
		SupersededAt:         row.GetSupersededAt(),
		CancelState:          row.GetCancelState(),
		CancelledAt:          row.GetCancelledAt(),
		OrderID:              snowflake.ID(row.GetOrderId()),
		FreezeReason:         row.GetFreezeReason(),
		CancelReason:         row.GetCancelReason(),
		NodeNames:            row.GetNodeNames(),
		NodeState:            row.GetNodeState(),
	}
}

func vpnOptionalInt64(value *int64) *string {
	if value == nil {
		return nil
	}
	formatted := strconv.FormatInt(*value, 10)
	return &formatted
}
