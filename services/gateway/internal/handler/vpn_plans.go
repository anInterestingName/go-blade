package handler

import (
	"context"
	"net/http"
	"strconv"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

const vpnPlansPath = "/blade-vpn/plans"

type vpnPlanTerms struct {
	Name             string                   `json:"name" validate:"required" label_en:"Name"`
	DurationDays     int32                    `json:"durationDays" validate:"min=1,max=3650" label_en:"Duration days"`
	QuotaBytes       string                   `json:"quotaBytes" validate:"required,max=19" label_en:"Quota in bytes"`
	PoolKey          string                   `json:"poolKey" validate:"oneof=hk" label_en:"Pool key"`
	Tier             int32                    `json:"tier,omitempty" validate:"min=0,max=1000000" label_en:"Tier"`
	InboundSelection *vpnPlanInboundSelection `json:"inboundSelection,omitempty"`
}

type vpnPlanInboundSelection struct {
	PanelID    string   `json:"panelId"`
	InboundIDs []string `json:"inboundIds"`
}

func (in vpnPlanTerms) rpcTerms() (*v1.PlanTerms, error) {
	if in.Tier < 0 || in.Tier > 1000000 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "套餐等级必须在 0 至 1000000 之间")
	}
	quota, err := snowflake.ParseStrictID(in.QuotaBytes)
	if err != nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "流量必须为正整数字节数")
	}
	return &v1.PlanTerms{Name: in.Name, DurationDays: in.DurationDays, QuotaBytes: quota.Int64(), PoolKey: in.PoolKey, Tier: in.Tier}, nil
}

func (in *vpnPlanInboundSelection) rpcSelection() (*v1.PlanInboundSelection, error) {
	if in == nil {
		return nil, nil
	}
	panelID, err := snowflake.ParseStrictID(in.PanelID)
	if err != nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
	}
	selection := &v1.PlanInboundSelection{PanelId: panelID.Int64()}
	for _, raw := range in.InboundIDs {
		id, err := snowflake.ParseStrictID(raw)
		if err != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "入站 ID 无效")
		}
		selection.InboundIds = append(selection.InboundIds, id.Int64())
	}
	return selection, nil
}

type vpnCreatePlan struct {
	vpnPlanTerms
	Code string `json:"code" validate:"required,min=2,max=32" label_en:"Code"`
}

func (*vpnCreatePlan) strictJSON() {}

type vpnPlanRevision struct {
	ID       snowflake.ID `json:"id" validate:"required" label_en:"ID"`
	Revision string       `json:"revision" validate:"required,max=19" label_en:"Revision"`
}

func (*vpnPlanRevision) strictJSON() {}

func (in vpnPlanRevision) rpcRevision() (*v1.PlanRevisionRequest, error) {
	revision, err := snowflake.ParseStrictID(in.Revision)
	if err != nil || in.ID <= 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "套餐 ID 或修订无效")
	}
	return &v1.PlanRevisionRequest{Id: in.ID.Int64(), Revision: revision.Int64()}, nil
}

type vpnSaveDraft struct {
	vpnPlanTerms
	vpnPlanRevision
}

func (*vpnSaveDraft) strictJSON() {}

type vpnPlanVersionView struct {
	vpnPlanTerms
	ID           snowflake.ID         `json:"id"`
	Number       int32                `json:"number"`
	PublishedAt  string               `json:"publishedAt,omitempty"`
	InboundScope *vpnPlanInboundScope `json:"inboundScope,omitempty"`
}

type vpnPlanInboundNode struct {
	ID  snowflake.ID `json:"id"`
	Tag string       `json:"tag"`
}

type vpnPlanInboundScope struct {
	PanelID  snowflake.ID         `json:"panelId"`
	Protocol string               `json:"protocol"`
	Nodes    []vpnPlanInboundNode `json:"nodes"`
}

type vpnPlanStatusCountsVO struct {
	All       int64 `json:"all"`
	Published int64 `json:"published"`
	HasDraft  int64 `json:"hasDraft"`
	Retired   int64 `json:"retired"`
}

type vpnPlanPageVO struct {
	Records      []vpnPlanView          `json:"records"`
	Total        int64                  `json:"total"`
	Size         int64                  `json:"size"`
	Current      int64                  `json:"current"`
	Pages        int64                  `json:"pages"`
	StatusCounts *vpnPlanStatusCountsVO `json:"statusCounts,omitempty"`
}

type vpnPlanView struct {
	ID        snowflake.ID        `json:"id"`
	Code      string              `json:"code"`
	State     string              `json:"state"`
	Revision  string              `json:"revision"`
	Tier      int32               `json:"tier,omitempty"`
	Published *vpnPlanVersionView `json:"published,omitempty"`
	Draft     *vpnPlanVersionView `json:"draft,omitempty"`
}

func listPlansBeforeInvoke(_ context.Context, r *http.Request, req *v1.ListPlansRequest) error {
	current, size, err := vpnPlanPageApply(r, req.GetCurrent(), req.GetSize())
	if err != nil {
		return err
	}
	req.Current = current
	req.Size = size
	return nil
}

func getPlanBeforeInvoke(_ context.Context, _ *http.Request, req *v1.PlanIDRequest) error {
	if req.GetId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "套餐 ID 无效")
	}
	return nil
}

func listPlanVersionsBeforeInvoke(_ context.Context, r *http.Request, req *v1.ListPlanVersionsRequest) error {
	if req.GetId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "套餐 ID 无效")
	}
	current, size, err := vpnPlanPageApply(r, req.GetCurrent(), req.GetSize())
	if err != nil {
		return err
	}
	req.Current = current
	req.Size = size
	return nil
}

func handleCreatePlan(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, "", false, "无 VPN 套餐操作权限",
		HandleJSONToGRPC(nil, "",
			func(_ context.Context, in *vpnCreatePlan) (*v1.CreatePlanRequest, error) {
				if in.InboundSelection != nil {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "创建草稿并启用面板绑定后可选择入站")
				}
				terms, err := in.rpcTerms()
				return &v1.CreatePlanRequest{Code: in.Code, Terms: terms}, err
			}, callVPNRPC(s, true, vpnPlanRPCErrOpts, v1.VPNServiceClient.CreatePlan), vpnPlanViewFromProto))
}

func handleSavePlanDraft(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, "", false, "无 VPN 套餐操作权限",
		HandleJSONToGRPC(nil, "",
			func(_ context.Context, in *vpnSaveDraft) (*v1.SavePlanDraftRequest, error) {
				plan, err := in.rpcRevision()
				if err != nil {
					return nil, err
				}
				terms, err := in.rpcTerms()
				if err != nil {
					return nil, err
				}
				selection, err := in.InboundSelection.rpcSelection()
				return &v1.SavePlanDraftRequest{Plan: plan, Terms: terms, InboundSelection: selection}, err
			}, callVPNRPC(s, true, vpnPlanRPCErrOpts, v1.VPNServiceClient.SavePlanDraft), vpnPlanViewFromProto))
}

func planRevisionBeforeInvoke(_ context.Context, _ *http.Request, req *v1.PlanRevisionRequest) error {
	if req.GetId() <= 0 || req.GetRevision() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "套餐 ID 或修订无效")
	}
	return nil
}

func vpnPlanVersionsPageVO(out *v1.ListPlanVersionsResponse) any {
	rows := make([]*vpnPlanVersionView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnPlanVersionVO(row))
	}
	return response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))
}

func vpnPlanPageApply(r *http.Request, cur, sz int32) (int32, int32, error) {
	cParsed := int64(cur)
	sParsed := int64(sz)
	if !r.URL.Query().Has("current") {
		cParsed = 1
	}
	if !r.URL.Query().Has("size") {
		sParsed = 10
	}
	c, s, err := database.ValidatePage(cParsed, sParsed, 50)
	if err != nil || c > 100000 {
		return 0, 0, xerr.NewCodeError(xerr.RequestParamError, "分页参数无效")
	}
	return int32(c), int32(s), nil
}

func vpnPlanVersionVO(in *v1.PlanVersion) *vpnPlanVersionView {
	if in == nil {
		return nil
	}
	terms := in.GetTerms()
	var inboundScope *vpnPlanInboundScope
	if scope := in.GetInboundScope(); scope != nil {
		inboundScope = &vpnPlanInboundScope{PanelID: snowflake.ID(scope.GetPanelId()), Protocol: scope.GetProtocol()}
		for _, node := range scope.GetNodes() {
			inboundScope.Nodes = append(inboundScope.Nodes, vpnPlanInboundNode{ID: snowflake.ID(node.GetId()), Tag: node.GetTag()})
		}
	}
	return &vpnPlanVersionView{
		ID: snowflake.ID(in.GetId()), Number: in.GetNumber(), PublishedAt: in.GetPublishedAt(), InboundScope: inboundScope,
		vpnPlanTerms: vpnPlanTerms{Name: terms.GetName(), DurationDays: terms.GetDurationDays(), QuotaBytes: strconv.FormatInt(terms.GetQuotaBytes(), 10), PoolKey: terms.GetPoolKey(), Tier: terms.GetTier()},
	}
}

func vpnPlanVO(in *v1.PlanView) any {
	return vpnPlanViewFromProto(in)
}

func vpnPlanViewFromProto(in *v1.PlanView) vpnPlanView {
	return vpnPlanView{
		ID: snowflake.ID(in.GetId()), Code: in.GetCode(), State: in.GetState(), Revision: strconv.FormatInt(in.GetRevision(), 10), Tier: in.GetTier(),
		Published: vpnPlanVersionVO(in.GetPublished()), Draft: vpnPlanVersionVO(in.GetDraft()),
	}
}

func vpnPlansPageVO(out *v1.ListPlansResponse) any {
	rows := make([]vpnPlanView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnPlanViewFromProto(row))
	}
	size := int64(out.GetSize())
	var pages int64
	if size > 0 {
		pages = (out.GetTotal() + size - 1) / size
	}
	page := &vpnPlanPageVO{
		Records: rows,
		Total:   out.GetTotal(),
		Size:    size,
		Current: int64(out.GetCurrent()),
		Pages:   pages,
	}
	if sc := out.GetStatusCounts(); sc != nil {
		page.StatusCounts = &vpnPlanStatusCountsVO{
			All:       sc.GetAll(),
			Published: sc.GetPublished(),
			HasDraft:  sc.GetHasDraft(),
			Retired:   sc.GetRetired(),
		}
	}
	return page
}
