// Package handler 实现网关层标签分类与多级标签树的泛型 HTTP-gRPC 桥接处理器（工单 24–25）。
package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"google.golang.org/grpc"
	"net/http"
	"strconv"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

func parseLockVersion(raw string) (int64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, xerr.NewCodeError(xerr.RequestParamError, "lockVersion 不能为空")
	}
	v, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || v < 0 {
		return 0, xerr.NewCodeError(xerr.RequestParamError, "lockVersion 必须为非负整数字符串")
	}
	return v, nil
}

func parseParentTagID(raw string) (int64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "0" {
		return 0, nil
	}
	v, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || v < 0 {
		return 0, xerr.NewCodeError(xerr.TagParentInvalid, xerr.MapErrMsg(xerr.TagParentInvalid))
	}
	return v, nil
}

func toTagCategoryVO(c *systemv1.TagCategoryInfo) *TagCategoryVO {
	if c == nil {
		return nil
	}
	return &TagCategoryVO{
		ID:                snowflake.ID(c.GetId()),
		CategoryCode:      c.GetCategoryCode(),
		CategoryName:      c.GetCategoryName(),
		SelectionMode:     c.GetSelectionMode(),
		SelectionModeName: c.GetSelectionModeName(),
		MaxSelectCount:    c.GetMaxSelectCount(),
		Sort:              c.GetSort(),
		Remark:            c.GetRemark(),
		Status:            c.GetStatus(),
		StatusName:        c.GetStatusName(),
		TagCount:          c.GetTagCount(),
		CreateTime:        c.GetCreateTime(),
		UpdateTime:        c.GetUpdateTime(),
		LockVersion:       strconv.FormatInt(c.GetLockVersion(), 10),
	}
}

func toTagMutationVO(m *systemv1.TagMutationResponse) *TagMutationVO {
	if m == nil {
		return nil
	}
	return &TagMutationVO{
		ID:          snowflake.ID(m.GetId()),
		Status:      m.GetStatus(),
		LockVersion: strconv.FormatInt(m.GetLockVersion(), 10),
	}
}

func toTagVO(t *systemv1.TagInfo) *TagVO {
	if t == nil {
		return nil
	}
	vo := &TagVO{
		ID:          snowflake.ID(t.GetId()),
		CategoryID:  snowflake.ID(t.GetCategoryId()),
		ParentID:    strconv.FormatInt(t.GetParentId(), 10),
		TagCode:     t.GetTagCode(),
		TagName:     t.GetTagName(),
		Ancestors:   t.GetAncestors(),
		Depth:       t.GetDepth(),
		Sort:        t.GetSort(),
		Remark:      t.GetRemark(),
		Status:      t.GetStatus(),
		StatusName:  t.GetStatusName(),
		CreateTime:  t.GetCreateTime(),
		UpdateTime:  t.GetUpdateTime(),
		LockVersion: strconv.FormatInt(t.GetLockVersion(), 10),
	}
	if len(t.GetChildren()) > 0 {
		vo.Children = make([]*TagVO, 0, len(t.GetChildren()))
		for _, ch := range t.GetChildren() {
			vo.Children = append(vo.Children, toTagVO(ch))
		}
	}
	return vo
}

type tagCategoryCreateReq struct {
	CategoryCode   string `json:"categoryCode" validate:"required,max=64" label:"分类编码" label_en:"Category code"`
	CategoryName   string `json:"categoryName" validate:"required,max=100" label:"分类名称" label_en:"Category name"`
	SelectionMode  int32  `json:"selectionMode" validate:"required" label:"选择模式" label_en:"Selection mode"`
	MaxSelectCount int32  `json:"maxSelectCount" validate:"required" label:"最大可选数量" label_en:"Maximum selections"`
	Sort           int32  `json:"sort" label:"排序"`
	Remark         string `json:"remark" validate:"max=500" label:"说明" label_en:"Notes"`
}

func (p *tagCategoryCreateReq) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	for _, forbidden := range []string{"tenantId", "tenant_id"} {
		if _, ok := raw[forbidden]; ok {
			return fmt.Errorf("immutable field: %s", forbidden)
		}
	}
	type plain tagCategoryCreateReq
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	*p = tagCategoryCreateReq(target)
	return nil
}

type tagCategoryUpdateReq struct {
	ID             snowflake.ID `json:"id" validate:"required" label:"分类ID" label_en:"Category ID"`
	CategoryName   string       `json:"categoryName" validate:"required,max=100" label:"分类名称" label_en:"Category name"`
	SelectionMode  int32        `json:"selectionMode" validate:"required" label:"选择模式" label_en:"Selection mode"`
	MaxSelectCount int32        `json:"maxSelectCount" validate:"required" label:"最大可选数量" label_en:"Maximum selections"`
	Sort           int32        `json:"sort" label:"排序"`
	Remark         string       `json:"remark" validate:"max=500" label:"说明" label_en:"Notes"`
	LockVersion    string       `json:"lockVersion" validate:"required" label:"并发版本" label_en:"Record version"`
	immutableTried bool
}

func (p *tagCategoryUpdateReq) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	immutable := false
	for _, k := range []string{"categoryCode", "category_code", "tenantId", "tenant_id"} {
		if _, ok := raw[k]; ok {
			immutable = true
		}
	}
	type plain tagCategoryUpdateReq
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	target.immutableTried = immutable
	*p = tagCategoryUpdateReq(target)
	return nil
}

type tagStatusReq struct {
	ID          snowflake.ID `json:"id" validate:"required" label:"资源ID" label_en:"Storage ID"`
	Status      *int32       `json:"status" label:"状态"`
	LockVersion string       `json:"lockVersion" validate:"required" label:"并发版本" label_en:"Record version"`
}

type tagCreateReq struct {
	CategoryID snowflake.ID `json:"categoryId" validate:"required" label:"分类ID" label_en:"Category ID"`
	ParentID   string       `json:"parentId" label:"父标签ID"`
	TagCode    string       `json:"tagCode" validate:"required,max=64" label:"标签编码" label_en:"Tag code"`
	TagName    string       `json:"tagName" validate:"required,max=100" label:"标签名称" label_en:"Tag name"`
	Sort       int32        `json:"sort" label:"排序"`
	Remark     string       `json:"remark" validate:"max=500" label:"说明" label_en:"Notes"`
}

func (p *tagCreateReq) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	for _, forbidden := range []string{"tenantId", "tenant_id", "ancestors", "depth"} {
		if _, ok := raw[forbidden]; ok {
			return fmt.Errorf("immutable field: %s", forbidden)
		}
	}
	type plain tagCreateReq
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	*p = tagCreateReq(target)
	return nil
}

type tagUpdateReq struct {
	ID             snowflake.ID `json:"id" validate:"required" label:"标签ID" label_en:"Tag ID"`
	ParentID       string       `json:"parentId" validate:"required" label:"父标签ID" label_en:"Parent tag ID"`
	TagName        string       `json:"tagName" validate:"required,max=100" label:"标签名称" label_en:"Tag name"`
	Sort           int32        `json:"sort" label:"排序"`
	Remark         string       `json:"remark" validate:"max=500" label:"说明" label_en:"Notes"`
	LockVersion    string       `json:"lockVersion" validate:"required" label:"并发版本" label_en:"Record version"`
	immutableTried bool
}

func (p *tagUpdateReq) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	immutable := false
	for _, k := range []string{"tagCode", "tag_code", "categoryId", "category_id", "tenantId", "tenant_id", "ancestors", "depth"} {
		if _, ok := raw[k]; ok {
			immutable = true
		}
	}
	type plain tagUpdateReq
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	target.immutableTried = immutable
	*p = tagUpdateReq(target)
	return nil
}

func handleListTagCategories(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListTagCategoriesRequest, error) {
			q := r.URL.Query()
			if q.Has("tenantId") || q.Has("tenant_id") {
				return nil, xerr.NewCodeError(xerr.TagImmutableField, xerr.MapErrMsg(xerr.TagImmutableField))
			}
			req := &systemv1.ListTagCategoriesRequest{
				Current: parseQueryInt64(r, "current", 1),
				Size:    parseQueryInt64(r, "size", 10),
				Name:    strings.TrimSpace(q.Get("name")),
				Code:    strings.ToLower(strings.TrimSpace(q.Get("code"))),
			}
			if rawSt := strings.TrimSpace(q.Get("status")); rawSt != "" {
				st, err := strconv.ParseInt(rawSt, 10, 32)
				if err != nil {
					return nil, xerr.NewCodeError(xerr.TagStatusInvalid, xerr.MapErrMsg(xerr.TagStatusInvalid))
				}
				req.HasStatus = true
				req.Status = int32(st)
			}
			return req, nil
		},
		func(ctx context.Context, req *systemv1.ListTagCategoriesRequest, opts ...grpc.CallOption) (*systemv1.ListTagCategoriesResponse, error) {
			return svcCtx.SystemClient.ListTagCategories(ctx, req, opts...)
		},
		func(rpcResp *systemv1.ListTagCategoriesResponse) *response.IPage[*TagCategoryVO] {
			records := make([]*TagCategoryVO, 0, len(rpcResp.GetRecords()))
			for _, item := range rpcResp.GetRecords() {
				records = append(records, toTagCategoryVO(item))
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

func handleCreateTagCategory(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *tagCategoryCreateReq) (*systemv1.CreateTagCategoryRequest, error) {
			return &systemv1.CreateTagCategoryRequest{
				CategoryCode:   req.CategoryCode,
				CategoryName:   req.CategoryName,
				SelectionMode:  req.SelectionMode,
				MaxSelectCount: req.MaxSelectCount,
				Sort:           req.Sort,
				Remark:         req.Remark,
			}, nil
		},
		func(ctx context.Context, req *systemv1.CreateTagCategoryRequest, opts ...grpc.CallOption) (*systemv1.TagMutationResponse, error) {
			return svcCtx.SystemClient.CreateTagCategory(ctx, req, opts...)
		},
		toTagMutationVO,
	)
}

func handleUpdateTagCategory(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *tagCategoryUpdateReq) (*systemv1.UpdateTagCategoryRequest, error) {
			if req.immutableTried {
				return nil, xerr.NewCodeError(xerr.TagImmutableField, xerr.MapErrMsg(xerr.TagImmutableField))
			}
			if req.ID.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "分类ID必须为正整数")
			}
			lv, err := parseLockVersion(req.LockVersion)
			if err != nil {
				return nil, err
			}
			return &systemv1.UpdateTagCategoryRequest{
				Id:             req.ID.Int64(),
				CategoryName:   req.CategoryName,
				SelectionMode:  req.SelectionMode,
				MaxSelectCount: req.MaxSelectCount,
				Sort:           req.Sort,
				Remark:         req.Remark,
				LockVersion:    lv,
			}, nil
		},
		func(ctx context.Context, req *systemv1.UpdateTagCategoryRequest, opts ...grpc.CallOption) (*systemv1.TagMutationResponse, error) {
			return svcCtx.SystemClient.UpdateTagCategory(ctx, req, opts...)
		},
		toTagMutationVO,
	)
}

func handleChangeTagCategoryStatus(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *tagStatusReq) (*systemv1.ChangeTagCategoryStatusRequest, error) {
			if req.ID.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "分类ID必须为正整数")
			}
			if req.Status == nil {
				return nil, xerr.NewCodeError(xerr.TagStatusInvalid, xerr.MapErrMsg(xerr.TagStatusInvalid))
			}
			lv, err := parseLockVersion(req.LockVersion)
			if err != nil {
				return nil, err
			}
			return &systemv1.ChangeTagCategoryStatusRequest{
				Id:          req.ID.Int64(),
				Status:      *req.Status,
				LockVersion: lv,
			}, nil
		},
		func(ctx context.Context, req *systemv1.ChangeTagCategoryStatusRequest, opts ...grpc.CallOption) (*systemv1.TagMutationResponse, error) {
			return svcCtx.SystemClient.ChangeTagCategoryStatus(ctx, req, opts...)
		},
		toTagMutationVO,
	)
}

func handleListTags(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListTagsRequest, error) {
			q := r.URL.Query()
			req := &systemv1.ListTagsRequest{
				Current:    parseQueryInt64(r, "current", 1),
				Size:       parseQueryInt64(r, "size", 10),
				CategoryId: parseQueryInt64(r, "categoryId", 0),
				Name:       strings.TrimSpace(q.Get("name")),
				Code:       strings.ToLower(strings.TrimSpace(q.Get("code"))),
			}
			if rawParent := strings.TrimSpace(q.Get("parentId")); rawParent != "" {
				pid, err := parseParentTagID(rawParent)
				if err != nil {
					return nil, err
				}
				req.HasParentId = true
				req.ParentId = pid
			}
			if rawSt := strings.TrimSpace(q.Get("status")); rawSt != "" {
				st, err := strconv.ParseInt(rawSt, 10, 32)
				if err != nil {
					return nil, xerr.NewCodeError(xerr.TagStatusInvalid, xerr.MapErrMsg(xerr.TagStatusInvalid))
				}
				req.HasStatus = true
				req.Status = int32(st)
			}
			return req, nil
		},
		func(ctx context.Context, req *systemv1.ListTagsRequest, opts ...grpc.CallOption) (*systemv1.ListTagsResponse, error) {
			return svcCtx.SystemClient.ListTags(ctx, req, opts...)
		},
		func(rpcResp *systemv1.ListTagsResponse) *response.IPage[*TagVO] {
			records := make([]*TagVO, 0, len(rpcResp.GetRecords()))
			for _, item := range rpcResp.GetRecords() {
				vo := toTagVO(item)
				vo.Ancestors = ""
				vo.Remark = ""
				records = append(records, vo)
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

func toTagTreeVO(rpcResp *systemv1.GetTagTreeResponse) []*TagVO {
	out := make([]*TagVO, 0, len(rpcResp.GetTree()))
	for _, item := range rpcResp.GetTree() {
		out = append(out, toTagVO(item))
	}
	return out
}

func toTagOptionsVO(rpcResp *systemv1.GetTagOptionsResponse) []*TagOptionVO {
	out := make([]*TagOptionVO, 0, len(rpcResp.GetOptions()))
	for _, opt := range rpcResp.GetOptions() {
		out = append(out, &TagOptionVO{
			ID:       snowflake.ID(opt.GetId()),
			TagCode:  opt.GetTagCode(),
			TagName:  opt.GetTagName(),
			ParentID: strconv.FormatInt(opt.GetParentId(), 10),
			Depth:    opt.GetDepth(),
			Sort:     opt.GetSort(),
		})
	}
	return out
}

func handleCreateTag(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *tagCreateReq) (*systemv1.CreateTagRequest, error) {
			if req.CategoryID.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "categoryId 必须为正整数")
			}
			pid, err := parseParentTagID(req.ParentID)
			if err != nil {
				return nil, err
			}
			return &systemv1.CreateTagRequest{
				CategoryId: req.CategoryID.Int64(),
				ParentId:   pid,
				TagCode:    req.TagCode,
				TagName:    req.TagName,
				Sort:       req.Sort,
				Remark:     req.Remark,
			}, nil
		},
		func(ctx context.Context, req *systemv1.CreateTagRequest, opts ...grpc.CallOption) (*systemv1.TagMutationResponse, error) {
			return svcCtx.SystemClient.CreateTag(ctx, req, opts...)
		},
		toTagMutationVO,
	)
}

func handleUpdateTag(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *tagUpdateReq) (*systemv1.UpdateTagRequest, error) {
			if req.immutableTried {
				return nil, xerr.NewCodeError(xerr.TagImmutableField, xerr.MapErrMsg(xerr.TagImmutableField))
			}
			if req.ID.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "标签ID必须为正整数")
			}
			pid, err := parseParentTagID(req.ParentID)
			if err != nil {
				return nil, err
			}
			lv, err := parseLockVersion(req.LockVersion)
			if err != nil {
				return nil, err
			}
			return &systemv1.UpdateTagRequest{
				Id:          req.ID.Int64(),
				ParentId:    pid,
				TagName:     req.TagName,
				Sort:        req.Sort,
				Remark:      req.Remark,
				LockVersion: lv,
			}, nil
		},
		func(ctx context.Context, req *systemv1.UpdateTagRequest, opts ...grpc.CallOption) (*systemv1.TagMutationResponse, error) {
			return svcCtx.SystemClient.UpdateTag(ctx, req, opts...)
		},
		toTagMutationVO,
	)
}

func handleChangeTagStatus(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *tagStatusReq) (*systemv1.ChangeTagStatusRequest, error) {
			if req.ID.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "标签ID必须为正整数")
			}
			if req.Status == nil {
				return nil, xerr.NewCodeError(xerr.TagStatusInvalid, xerr.MapErrMsg(xerr.TagStatusInvalid))
			}
			lv, err := parseLockVersion(req.LockVersion)
			if err != nil {
				return nil, err
			}
			return &systemv1.ChangeTagStatusRequest{
				Id:          req.ID.Int64(),
				Status:      *req.Status,
				LockVersion: lv,
			}, nil
		},
		func(ctx context.Context, req *systemv1.ChangeTagStatusRequest, opts ...grpc.CallOption) (*systemv1.TagMutationResponse, error) {
			return svcCtx.SystemClient.ChangeTagStatus(ctx, req, opts...)
		},
		toTagMutationVO,
	)
}
