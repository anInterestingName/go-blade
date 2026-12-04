// Package handler 实现网关层 AI 提示词管理与预览的 VO 适配与逃生舱处理器（工单 26–28）。
package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

const errAIUnavailable = "提示词微服务不可用"

func formatOptionalInt64(v int64) string {
	if v <= 0 {
		return ""
	}
	return strconv.FormatInt(v, 10)
}

func normalizeRawJSONArray(raw string) json.RawMessage {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "null" {
		return json.RawMessage("[]")
	}
	return json.RawMessage(trimmed)
}

func rawJSONOrEmptyArray(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return "[]"
	}
	return trimmed
}

func rawJSONOrEmptyObject(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return "{}"
	}
	return trimmed
}

func toPromptActionsVO(a *aiv1.PromptActionState) PromptActionStateVO {
	if a == nil {
		return PromptActionStateVO{}
	}
	return PromptActionStateVO{
		Editable:     a.GetEditable(),
		Removable:    a.GetRemovable(),
		Publishable:  a.GetPublishable(),
		Disableable:  a.GetDisableable(),
		Rollbackable: a.GetRollbackable(),
	}
}

func toPromptIssuesVO(issues []*aiv1.PromptValidationIssue) []PromptValidationIssueVO {
	out := make([]PromptValidationIssueVO, 0, len(issues))
	for _, it := range issues {
		out = append(out, PromptValidationIssueVO{
			Field:        it.GetField(),
			VariableName: it.GetVariableName(),
			Message:      it.GetMessage(),
		})
	}
	return out
}

func toPromptVersionVO(v *aiv1.PromptVersionInfo) *PromptVersionVO {
	if v == nil {
		return nil
	}
	return &PromptVersionVO{
		ID:                  snowflake.ID(v.GetId()),
		PromptID:            snowflake.ID(v.GetPromptId()),
		VersionNo:           v.GetVersionNo(),
		PromptCode:          v.GetPromptCode(),
		PromptName:          v.GetPromptName(),
		PromptType:          v.GetPromptType(),
		PromptTypeName:      v.GetPromptTypeName(),
		FixedInstruction:    v.GetFixedInstruction(),
		UserTemplate:        v.GetUserTemplate(),
		Variables:           normalizeRawJSONArray(v.GetVariablesJson()),
		SourceType:          v.GetSourceType(),
		SourceTypeName:      v.GetSourceTypeName(),
		SourceVersionID:     formatOptionalInt64(v.GetSourceVersionId()),
		SourceDraftRevision: strconv.FormatInt(v.GetSourceDraftRevision(), 10),
		ContentHash:         v.GetContentHash(),
		ChangeNote:          v.GetChangeNote(),
		PublishUser:         formatOptionalInt64(v.GetPublishUser()),
		PublishTime:         v.GetPublishTime(),
	}
}

func toPromptMutationVO(m *aiv1.PromptMutationResponse) *PromptMutationVO {
	if m == nil {
		return nil
	}
	return &PromptMutationVO{
		ID:              snowflake.ID(m.GetId()),
		PromptType:      m.GetPromptType(),
		PromptTypeName:  m.GetPromptTypeName(),
		PublishMode:     m.GetPublishMode(),
		PublishModeName: m.GetPublishModeName(),
		Status:          m.GetStatus(),
		LockVersion:     strconv.FormatInt(m.GetLockVersion(), 10),
		DraftRevision:   strconv.FormatInt(m.GetDraftRevision(), 10),
		VersionID:       formatOptionalInt64(m.GetVersionId()),
		VersionNo:       m.GetVersionNo(),
		Warnings:        toPromptIssuesVO(m.GetWarnings()),
	}
}

func toListPromptsVO(rpcResp *aiv1.ListPromptsResponse) *response.IPage[*PromptListItemVO] {
	records := make([]*PromptListItemVO, 0, len(rpcResp.GetRecords()))
	for _, item := range rpcResp.GetRecords() {
		records = append(records, &PromptListItemVO{
			ID:               snowflake.ID(item.GetId()),
			PromptCode:       item.GetPromptCode(),
			PromptName:       item.GetPromptName(),
			PromptType:       item.GetPromptType(),
			PromptTypeName:   item.GetPromptTypeName(),
			PublishMode:      item.GetPublishMode(),
			PublishModeName:  item.GetPublishModeName(),
			Status:           item.GetStatus(),
			StatusName:       item.GetStatusName(),
			CurrentVersionNo: item.GetCurrentVersionNo(),
			DraftDirty:       item.GetDraftDirty(),
			LockVersion:      strconv.FormatInt(item.GetLockVersion(), 10),
			CreateUser:       formatOptionalInt64(item.GetCreateUser()),
			UpdateUser:       formatOptionalInt64(item.GetUpdateUser()),
			CreateTime:       item.GetCreateTime(),
			UpdateTime:       item.GetUpdateTime(),
			Actions:          toPromptActionsVO(item.GetActions()),
		})
	}
	return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
}

func toPromptDetailVO(rpcResp *aiv1.GetPromptDetailResponse) *PromptDetailVO {
	p := rpcResp.GetPrompt()
	if p == nil {
		return nil
	}
	return &PromptDetailVO{
		ID:               snowflake.ID(p.GetId()),
		PromptCode:       p.GetPromptCode(),
		PromptName:       p.GetPromptName(),
		PromptType:       p.GetPromptType(),
		PromptTypeName:   p.GetPromptTypeName(),
		PublishMode:      p.GetPublishMode(),
		PublishModeName:  p.GetPublishModeName(),
		FixedInstruction: p.GetFixedInstruction(),
		UserTemplate:     p.GetUserTemplate(),
		Variables:        normalizeRawJSONArray(p.GetVariablesJson()),
		DraftRevision:    strconv.FormatInt(p.GetDraftRevision(), 10),
		DraftDirty:       p.GetDraftDirty(),
		Status:           p.GetStatus(),
		StatusName:       p.GetStatusName(),
		CurrentVersionID: formatOptionalInt64(p.GetCurrentVersionId()),
		CurrentVersionNo: p.GetCurrentVersionNo(),
		LockVersion:      strconv.FormatInt(p.GetLockVersion(), 10),
		CreateTime:       p.GetCreateTime(),
		UpdateTime:       p.GetUpdateTime(),
		CurrentVersion:   toPromptVersionVO(p.GetCurrentVersion()),
		Actions:          toPromptActionsVO(p.GetActions()),
		Warnings:         toPromptIssuesVO(p.GetWarnings()),
	}
}

func toPromptVersionsPageVO(rpcResp *aiv1.ListPromptVersionsResponse) *response.IPage[*PromptVersionVO] {
	records := make([]*PromptVersionVO, 0, len(rpcResp.GetRecords()))
	for _, item := range rpcResp.GetRecords() {
		records = append(records, toPromptVersionVO(item))
	}
	return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
}

func listPromptsBeforeInvoke(_ context.Context, r *http.Request, req *aiv1.ListPromptsRequest) error {
	if strings.TrimSpace(r.URL.Query().Get("status")) != "" {
		req.HasStatus = true
	}
	req.Code = strings.ToLower(strings.TrimSpace(req.Code))
	return nil
}

func rejectSpoofedTenant(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	for _, k := range []string{"tenantId", "tenant_id", "createUser", "create_user", "publishUser", "publish_user"} {
		if _, ok := raw[k]; ok {
			return fmt.Errorf("forbidden field: %s", k)
		}
	}
	return nil
}

type promptCreateReq struct {
	PromptName       string          `json:"promptName" validate:"required,max=100" label:"提示词名称" label_en:"Prompt name"`
	PromptCode       string          `json:"promptCode" validate:"required,max=64" label:"提示词编码" label_en:"Prompt code"`
	PromptType       string          `json:"promptType" validate:"required" label:"提示词类型" label_en:"Prompt type"`
	PublishMode      int32           `json:"publishMode" validate:"required" label:"发布方式" label_en:"Publishing mode"`
	FixedInstruction string          `json:"fixedInstruction" label:"固定指令"`
	UserTemplate     string          `json:"userTemplate" label:"用户模板"`
	Variables        json.RawMessage `json:"variables"`
	ChangeNote       string          `json:"changeNote" validate:"max=500" label:"变更说明" label_en:"Change note"`
}

func (p *promptCreateReq) UnmarshalJSON(data []byte) error {
	if err := rejectSpoofedTenant(data); err != nil {
		return err
	}
	type plain promptCreateReq
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	*p = promptCreateReq(target)
	return nil
}

type promptUpdateReq struct {
	ID               snowflake.ID    `json:"id" validate:"required" label:"提示词ID" label_en:"Prompt ID"`
	LockVersion      string          `json:"lockVersion" validate:"required" label:"并发版本" label_en:"Record version"`
	PromptName       string          `json:"promptName" validate:"required,max=100" label:"提示词名称" label_en:"Prompt name"`
	PromptCode       string          `json:"promptCode" validate:"required,max=64" label:"提示词编码" label_en:"Prompt code"`
	PromptType       string          `json:"promptType" validate:"required" label:"提示词类型" label_en:"Prompt type"`
	PublishMode      int32           `json:"publishMode" validate:"required" label:"发布方式" label_en:"Publishing mode"`
	FixedInstruction string          `json:"fixedInstruction" label:"固定指令"`
	UserTemplate     string          `json:"userTemplate" label:"用户模板"`
	Variables        json.RawMessage `json:"variables"`
	ChangeNote       string          `json:"changeNote" validate:"max=500" label:"变更说明" label_en:"Change note"`
}

func (p *promptUpdateReq) UnmarshalJSON(data []byte) error {
	if err := rejectSpoofedTenant(data); err != nil {
		return err
	}
	type plain promptUpdateReq
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	*p = promptUpdateReq(target)
	return nil
}

type promptPreviewReq struct {
	PromptType       string          `json:"promptType" validate:"required" label:"提示词类型" label_en:"Prompt type"`
	FixedInstruction string          `json:"fixedInstruction" label:"固定指令"`
	UserTemplate     string          `json:"userTemplate" label:"用户模板"`
	Variables        json.RawMessage `json:"variables"`
	TestVariables    json.RawMessage `json:"testVariables"`
}

func (p *promptPreviewReq) UnmarshalJSON(data []byte) error {
	if err := rejectSpoofedTenant(data); err != nil {
		return err
	}
	type plain promptPreviewReq
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	*p = promptPreviewReq(target)
	return nil
}

func handleCreatePrompt(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.AIClient },
		errAIUnavailable,
		func(ctx context.Context, req *promptCreateReq) (*aiv1.CreatePromptRequest, error) {
			return &aiv1.CreatePromptRequest{
				PromptName:       req.PromptName,
				PromptCode:       req.PromptCode,
				PromptType:       req.PromptType,
				PublishMode:      req.PublishMode,
				FixedInstruction: req.FixedInstruction,
				UserTemplate:     req.UserTemplate,
				VariablesJson:    rawJSONOrEmptyArray(req.Variables),
				ChangeNote:       req.ChangeNote,
			}, nil
		},
		func(ctx context.Context, req *aiv1.CreatePromptRequest, opts ...grpc.CallOption) (*aiv1.PromptMutationResponse, error) {
			return svcCtx.AIClient.CreatePrompt(ctx, req, opts...)
		},
		toPromptMutationVO,
	)
}

func handleUpdatePrompt(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.AIClient },
		errAIUnavailable,
		func(ctx context.Context, req *promptUpdateReq) (*aiv1.UpdatePromptRequest, error) {
			if req.ID.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "提示词ID必须为正整数")
			}
			lv, err := parseLockVersion(req.LockVersion)
			if err != nil {
				return nil, err
			}
			return &aiv1.UpdatePromptRequest{
				Id:               req.ID.Int64(),
				LockVersion:      lv,
				PromptName:       req.PromptName,
				PromptCode:       req.PromptCode,
				PromptType:       req.PromptType,
				PublishMode:      req.PublishMode,
				FixedInstruction: req.FixedInstruction,
				UserTemplate:     req.UserTemplate,
				VariablesJson:    rawJSONOrEmptyArray(req.Variables),
				ChangeNote:       req.ChangeNote,
			}, nil
		},
		func(ctx context.Context, req *aiv1.UpdatePromptRequest, opts ...grpc.CallOption) (*aiv1.PromptMutationResponse, error) {
			return svcCtx.AIClient.UpdatePrompt(ctx, req, opts...)
		},
		toPromptMutationVO,
	)
}

func handlePreviewPrompt(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.AIClient },
		errAIUnavailable,
		func(ctx context.Context, req *promptPreviewReq) (*aiv1.PreviewPromptRequest, error) {
			return &aiv1.PreviewPromptRequest{
				PromptType:        req.PromptType,
				FixedInstruction:  req.FixedInstruction,
				UserTemplate:      req.UserTemplate,
				VariablesJson:     rawJSONOrEmptyArray(req.Variables),
				TestVariablesJson: rawJSONOrEmptyObject(req.TestVariables),
			}, nil
		},
		func(ctx context.Context, req *aiv1.PreviewPromptRequest, opts ...grpc.CallOption) (*aiv1.PromptRenderResponse, error) {
			return svcCtx.AIClient.PreviewPrompt(ctx, req, opts...)
		},
		func(rpcResp *aiv1.PromptRenderResponse) *PromptRenderResultVO {
			msgs := make([]PromptMessageVO, 0, len(rpcResp.GetMessages()))
			for _, m := range rpcResp.GetMessages() {
				msgs = append(msgs, PromptMessageVO{
					Role:    m.GetRole(),
					Content: m.GetContent(),
				})
			}
			refs := rpcResp.GetReferencedVariables()
			if refs == nil {
				refs = []string{}
			}
			unresolved := rpcResp.GetUnresolvedVariables()
			if unresolved == nil {
				unresolved = []string{}
			}
			return &PromptRenderResultVO{
				Valid:               rpcResp.GetValid(),
				PromptCode:          rpcResp.GetPromptCode(),
				PromptType:          rpcResp.GetPromptType(),
				PromptTypeName:      rpcResp.GetPromptTypeName(),
				VersionID:           formatOptionalInt64(rpcResp.GetVersionId()),
				VersionNo:           rpcResp.GetVersionNo(),
				FixedInstruction:    rpcResp.GetFixedInstruction(),
				UserMessage:         rpcResp.GetUserMessage(),
				Messages:            msgs,
				ReferencedVariables: refs,
				UnresolvedVariables: unresolved,
				Errors:              toPromptIssuesVO(rpcResp.GetErrors()),
				Warnings:            toPromptIssuesVO(rpcResp.GetWarnings()),
			}
		},
	)
}
