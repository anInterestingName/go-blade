// Package handler 实现 Batch 4A 网关层扩展路由桥接处理器（自助资料编辑、账号解封、通用业务日志与上报、顶部导航菜单分组与授权）。
package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/validator"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

const maxUsualReportBodyBytes = 64 * 1024

var usualReportLimiter = ratelimit.NewLimiter(ratelimit.Config{
	Rate:      10,
	Window:    10 * time.Second,
	KeyPrefix: "blade:ratelimit:usual_report:",
})

type updateUserInfoPayload struct {
	Name          string `json:"name" validate:"required" label:"用户昵称" label_en:"Display name"`
	RealName      string `json:"real_name" label:"真实姓名"`
	RealNameCamel string `json:"realName" label:"真实姓名"`
	Avatar        string `json:"avatar" label:"用户头像"`
	Email         string `json:"email" validate:"email" label:"电子邮箱" label_en:"Email"`
	Phone         string `json:"phone" validate:"phone" label:"手机号码" label_en:"Phone number"`
}

func (p *updateUserInfoPayload) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	forbidden := []string{
		"role_id", "roleId", "roles",
		"dept_id", "deptId",
		"post_id", "postId",
		"status", "password", "account", "tenant_id", "tenantId",
	}
	for _, key := range forbidden {
		if _, exists := raw[key]; exists {
			return fmt.Errorf("forbidden field: %s", key)
		}
	}
	type plain updateUserInfoPayload
	var target plain
	if err := json.Unmarshal(data, &target); err != nil {
		return err
	}
	if strings.TrimSpace(target.RealName) == "" {
		target.RealName = target.RealNameCamel
	}
	*p = updateUserInfoPayload(target)
	return nil
}

// handleUpdateUserInfo 代理已登录用户自助更新白名单个人资料与头像（严禁提交角色、部门、岗位、状态或密码）。
func handleUpdateUserInfo(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if isClientNil(svcCtx.SystemClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		claims := pkgmiddleware.FromClaims(ctx)
		if claims == nil || claims.UserID <= 0 {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.Unauthorized, "未通过身份认证"))
			return
		}

		var payload updateUserInfoPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			if strings.Contains(err.Error(), "forbidden field:") {
				response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.Forbidden, "个人资料接口严禁提交角色、部门、岗位、状态或账号等受控管理字段"))
				return
			}
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误"))
			return
		}
		if err := validator.ValidateStruct(ctx, &payload); err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}

		rpcResp, err := svcCtx.SystemClient.UpdateUserInfo(ctx, &systemv1.UpdateUserInfoRequest{
			UserId:   claims.UserID,
			Name:     strings.TrimSpace(payload.Name),
			RealName: strings.TrimSpace(payload.RealName),
			Avatar:   strings.TrimSpace(payload.Avatar),
			Email:    strings.TrimSpace(payload.Email),
			Phone:    strings.TrimSpace(payload.Phone),
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		u := rpcResp.GetUser()
		if u == nil {
			response.ResultResponse(ctx, w, nil, nil)
			return
		}
		response.ResultResponse(ctx, w, &UserInfoVO{
			ID:       snowflake.ID(u.GetId()),
			TenantID: u.GetTenantId(),
			Account:  u.GetAccount(),
			Name:     u.GetName(),
			RealName: u.GetRealName(),
			Email:    u.GetEmail(),
			Phone:    u.GetPhone(),
			DeptID:   snowflake.ID(u.GetDeptId()),
			PostID:   u.GetPostId(),
			RoleID:   u.GetRoleId(),
			Status:   u.GetStatus(),
			Avatar:   u.GetAvatar(),
		}, nil)
	}
}

// handleUnlockUsers 代理管理员解除指定用户的认证失败临时锁定（联动 System 校验权限/DataScope 与 Auth 清除 LoginProtector 锁）。
func handleUnlockUsers(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if isClientNil(svcCtx.SystemClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		if isClientNil(svcCtx.AuthClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errAuthUnavailable))
			return
		}

		ids, err := extractUnlockIDList(r)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}

		resolveResp, err := svcCtx.SystemClient.ResolveUnlockUsers(ctx, &systemv1.ResolveUnlockUsersRequest{
			UserIds: ids,
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}

		unlockResp, err := svcCtx.AuthClient.UnlockAccounts(ctx, &authv1.UnlockAccountsRequest{
			TenantId: resolveResp.GetTenantId(),
			Accounts: resolveResp.GetAccounts(),
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}

		frozenIDs := make([]snowflake.ID, 0, len(resolveResp.GetFrozenUserIds()))
		for _, fid := range resolveResp.GetFrozenUserIds() {
			frozenIDs = append(frozenIDs, snowflake.ID(fid))
		}
		response.ResultResponse(ctx, w, map[string]any{
			"affected":   int64(len(resolveResp.GetAccounts())),
			"unlocked":   unlockResp.GetUnlocked(),
			"frozen_ids": frozenIDs,
		}, nil)
	}
}

func extractUnlockIDList(r *http.Request) ([]int64, error) {
	if rawQuery := strings.TrimSpace(r.URL.Query().Get("ids")); rawQuery != "" {
		return splitIDString(rawQuery)
	}
	if rawQuery := strings.TrimSpace(r.URL.Query().Get("userIds")); rawQuery != "" {
		return splitIDString(rawQuery)
	}
	var payload struct {
		IDs        []snowflake.ID `json:"ids"`
		UserIDs    []snowflake.ID `json:"user_ids"`
		UserIDsCml []snowflake.ID `json:"userIds"`
		IDsStr     string         `json:"ids_str"`
	}
	if r.Body == nil || json.NewDecoder(r.Body).Decode(&payload) != nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误或用户 ID 列表无效")
	}
	list := payload.IDs
	if len(list) == 0 {
		list = payload.UserIDs
	}
	if len(list) == 0 {
		list = payload.UserIDsCml
	}
	if len(list) > 0 {
		out := make([]int64, 0, len(list))
		for _, id := range list {
			if id.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "用户 ID 必须为正整数")
			}
			out = append(out, id.Int64())
		}
		return out, nil
	}
	if payload.IDsStr != "" {
		return splitIDString(payload.IDsStr)
	}
	return nil, xerr.NewCodeError(xerr.RequestParamError, "用户 ID 列表不能为空")
}

// handleListUsualLogs 代理分页查询通用业务日志列表。
func handleListUsualLogs(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListUsualLogsRequest, error) {
			serviceID := strings.TrimSpace(r.URL.Query().Get("service_id"))
			if serviceID == "" {
				serviceID = strings.TrimSpace(r.URL.Query().Get("serviceId"))
			}
			serverHost := strings.TrimSpace(r.URL.Query().Get("server_host"))
			if serverHost == "" {
				serverHost = strings.TrimSpace(r.URL.Query().Get("serverHost"))
			}
			logLevel := strings.TrimSpace(r.URL.Query().Get("log_level"))
			if logLevel == "" {
				logLevel = strings.TrimSpace(r.URL.Query().Get("logLevel"))
			}
			logID := strings.TrimSpace(r.URL.Query().Get("log_id"))
			if logID == "" {
				logID = strings.TrimSpace(r.URL.Query().Get("logId"))
			}
			requestURI := strings.TrimSpace(r.URL.Query().Get("request_uri"))
			if requestURI == "" {
				requestURI = strings.TrimSpace(r.URL.Query().Get("requestUri"))
			}
			return &systemv1.ListUsualLogsRequest{
				Current:    parseQueryInt64(r, "current", 1),
				Size:       parseQueryInt64(r, "size", 10),
				ServiceId:  serviceID,
				ServerHost: serverHost,
				LogLevel:   logLevel,
				LogId:      logID,
				RequestUri: requestURI,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListUsualLogsRequest, opts ...grpc.CallOption) (*systemv1.ListUsualLogsResponse, error) {
			return svcCtx.SystemClient.ListUsualLogs(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListUsualLogsResponse) *response.IPage[*UsualLogInfoVO] {
			records := make([]*UsualLogInfoVO, 0, len(rpcResp.GetRecords()))
			for _, item := range rpcResp.GetRecords() {
				if item == nil {
					continue
				}
				records = append(records, toUsualLogInfoVO(item))
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// toUsualLogDetailVO 将下游 GetUsualLogResponse 转换为通用业务日志详情视图。
func toUsualLogDetailVO(rpcResp *systemv1.GetUsualLogResponse) *UsualLogInfoVO {
	if rpcResp.GetLog() == nil {
		return nil
	}
	return toUsualLogInfoVO(rpcResp.GetLog())
}

func toUsualLogInfoVO(item *systemv1.UsualLogInfo) *UsualLogInfoVO {
	return &UsualLogInfoVO{
		ID:         snowflake.ID(item.GetId()),
		TenantID:   item.GetTenantId(),
		ServiceID:  item.GetServiceId(),
		ServerHost: item.GetServerHost(),
		ServerIP:   item.GetServerIp(),
		Env:        item.GetEnv(),
		LogLevel:   item.GetLogLevel(),
		LogID:      item.GetLogId(),
		LogData:    item.GetLogData(),
		Method:     item.GetMethod(),
		RequestURI: item.GetRequestUri(),
		UserAgent:  item.GetUserAgent(),
		Params:     item.GetParams(),
		CreateUser: snowflake.ID(item.GetCreateUser()),
		Account:    item.GetAccount(),
		CreateTime: item.GetCreateTime(),
	}
}

// handleReportUsualLogs 代理已认证前端受控上报通用/错误日志，内置独立窗口限流与请求体大小守卫。
func handleReportUsualLogs(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type rawClientLog struct {
		Type    string `json:"type"`
		Message string `json:"message"`
		Stack   string `json:"stack"`
		Info    any    `json:"info"`
		URL     string `json:"url"`
		Time    string `json:"time"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if isClientNil(svcCtx.SystemClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		claims := pkgmiddleware.FromClaims(ctx)
		if claims == nil || claims.UserID <= 0 {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.Unauthorized, "未通过身份认证"))
			return
		}

		limitKey := fmt.Sprintf("%s:%d", tenant.FromTenant(ctx), claims.UserID)
		if allowed, err := usualReportLimiter.Allow(ctx, limitKey); err != nil || !allowed {
			response.FailJsonWithStatus(ctx, w, http.StatusTooManyRequests, http.StatusTooManyRequests, "日志上报过于频繁，请稍后再试")
			return
		}

		limitedReader := io.LimitReader(r.Body, maxUsualReportBodyBytes+1)
		bodyBytes, err := io.ReadAll(limitedReader)
		if err != nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "读取上报日志失败"))
			return
		}
		if len(bodyBytes) > maxUsualReportBodyBytes {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "上报日志体积超出 64KB 限制"))
			return
		}

		var items []rawClientLog
		trimmed := strings.TrimSpace(string(bodyBytes))
		if strings.HasPrefix(trimmed, "[") {
			if err := json.Unmarshal(bodyBytes, &items); err != nil {
				response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "上报日志格式错误"))
				return
			}
		} else {
			var wrapper struct {
				Logs []rawClientLog `json:"logs"`
				List []rawClientLog `json:"list"`
			}
			if err := json.Unmarshal(bodyBytes, &wrapper); err != nil {
				response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "上报日志格式错误"))
				return
			}
			items = wrapper.Logs
			if len(items) == 0 {
				items = wrapper.List
			}
		}

		if len(items) == 0 {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "上报日志列表不能为空"))
			return
		}
		if len(items) > 50 {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "单次最多上报 50 条日志记录"))
			return
		}

		entries := make([]*systemv1.ClientLogEntry, 0, len(items))
		for _, item := range items {
			infoStr := ""
			switch v := item.Info.(type) {
			case nil:
			case string:
				infoStr = v
			default:
				if b, mErr := json.Marshal(v); mErr == nil {
					infoStr = string(b)
				}
			}
			entries = append(entries, &systemv1.ClientLogEntry{
				Type:    item.Type,
				Message: item.Message,
				Stack:   item.Stack,
				Info:    infoStr,
				Url:     item.URL,
				Time:    item.Time,
			})
		}

		clientIP := strings.TrimSpace(r.Header.Get("X-Forwarded-For"))
		if clientIP != "" {
			clientIP = strings.TrimSpace(strings.Split(clientIP, ",")[0])
		} else {
			clientIP = strings.TrimSpace(r.RemoteAddr)
		}

		rpcResp, err := svcCtx.SystemClient.ReportUsualLogs(ctx, &systemv1.ReportUsualLogsRequest{
			Logs:      entries,
			ClientIp:  clientIP,
			UserAgent: r.Header.Get("User-Agent"),
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		response.ResultResponse(ctx, w, map[string]int64{
			"accepted": rpcResp.GetAccepted(),
		}, nil)
	}
}

// toTopMenusPageVO 将下游 ListTopMenusResponse 转换为顶部菜单分页视图对象。
func toTopMenusPageVO(rpcResp *systemv1.ListTopMenusResponse) *response.IPage[*TopMenuInfoVO] {
	records := make([]*TopMenuInfoVO, 0, len(rpcResp.GetRecords()))
	for _, item := range rpcResp.GetRecords() {
		if item == nil {
			continue
		}
		records = append(records, toTopMenuInfoVO(item))
	}
	return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
}

// toTopMenuDetailVO 将下游 GetTopMenuDetailResponse 转换为顶部菜单详情视图对象。
func toTopMenuDetailVO(rpcResp *systemv1.GetTopMenuDetailResponse) *TopMenuInfoVO {
	if rpcResp.GetTopMenu() == nil {
		return nil
	}
	return toTopMenuInfoVO(rpcResp.GetTopMenu())
}

// handleSaveTopMenu 代理新增或修改顶部菜单分组。
func handleSaveTopMenu(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type saveTopMenuReq struct {
		ID     snowflake.ID `json:"id"`
		Code   string       `json:"code" validate:"required" label:"菜单编号" label_en:"Menu code"`
		Name   string       `json:"name" validate:"required" label:"菜单名" label_en:"Menu name"`
		Source string       `json:"source" validate:"required" label:"菜单图标" label_en:"Menu icon"`
		Path   string       `json:"path"`
		Sort   int32        `json:"sort"`
	}
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *saveTopMenuReq) (*systemv1.SaveTopMenuRequest, error) {
			perm := "topmenu:add"
			if req.ID.Int64() > 0 {
				perm = "topmenu:edit"
			}
			if !hasRequestPermission(ctx, perm) {
				return nil, xerr.NewCodeError(xerr.Forbidden, "权限不足，拒绝访问")
			}
			return &systemv1.SaveTopMenuRequest{
				Id:     req.ID.Int64(),
				Code:   req.Code,
				Name:   req.Name,
				Source: req.Source,
				Path:   req.Path,
				Sort:   req.Sort,
			}, nil
		},
		func(ctx context.Context, in *systemv1.SaveTopMenuRequest, opts ...grpc.CallOption) (*systemv1.SaveTopMenuResponse, error) {
			return svcCtx.SystemClient.SaveTopMenu(ctx, in, opts...)
		},
		func(rpcResp *systemv1.SaveTopMenuResponse) map[string]any {
			return map[string]any{"id": snowflake.ID(rpcResp.GetId())}
		},
	)
}

// toTopMenuGrantTreeVO 将下游 GetTopMenuGrantTreeResponse 转换为可分配给顶部菜单分组的候选菜单视图。
func toTopMenuGrantTreeVO(rpcResp *systemv1.GetTopMenuGrantTreeResponse) map[string]any {
	menus := make([]*MenuInfoVO, 0, len(rpcResp.GetMenu()))
	for _, m := range rpcResp.GetMenu() {
		if m == nil {
			continue
		}
		menus = append(menus, &MenuInfoVO{
			ID:        snowflake.ID(m.GetId()),
			ParentID:  snowflake.ID(m.GetParentId()),
			Code:      m.GetCode(),
			Name:      m.GetName(),
			Path:      m.GetPath(),
			Component: m.GetComponent(),
			Icon:      m.GetIcon(),
			Sort:      m.GetSort(),
			Category:  m.GetCategory(),
			Action:    m.GetAction(),
		})
	}
	return map[string]any{"menu": menus}
}

// handleGetTopMenuKeys 代理查询顶部菜单分组已关联的菜单 ID 列表。
func handleGetTopMenuKeys(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.GetTopMenuMenuIdsRequest, error) {
			raw := strings.TrimSpace(r.URL.Query().Get("topMenuIds"))
			if raw == "" {
				raw = strings.TrimSpace(r.URL.Query().Get("top_menu_ids"))
			}
			if raw == "" {
				raw = strings.TrimSpace(r.URL.Query().Get("id"))
			}
			if raw == "" {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "顶部菜单ID不能为空")
			}
			ids, err := splitIDString(raw)
			if err != nil {
				return nil, err
			}
			return &systemv1.GetTopMenuMenuIdsRequest{TopMenuIds: ids}, nil
		},
		func(ctx context.Context, in *systemv1.GetTopMenuMenuIdsRequest, opts ...grpc.CallOption) (*systemv1.GetTopMenuMenuIdsResponse, error) {
			return svcCtx.SystemClient.GetTopMenuMenuIds(ctx, in, opts...)
		},
		func(rpcResp *systemv1.GetTopMenuMenuIdsResponse) map[string]any {
			menuIDs := make([]snowflake.ID, 0, len(rpcResp.GetMenuIds()))
			for _, id := range rpcResp.GetMenuIds() {
				menuIDs = append(menuIDs, snowflake.ID(id))
			}
			return map[string]any{
				"menu":     menuIDs,
				"menu_ids": menuIDs,
			}
		},
	)
}

// handleGrantTopMenus 代理为顶部菜单分组配置关联菜单。
func handleGrantTopMenus(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type grantTopMenuReq struct {
		TopMenuIDs      []snowflake.ID `json:"top_menu_ids"`
		TopMenuIDsCamel []snowflake.ID `json:"topMenuIds"`
		MenuIDs         []snowflake.ID `json:"menu_ids"`
		MenuIDsCamel    []snowflake.ID `json:"menuIds"`
	}
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *grantTopMenuReq) (*systemv1.GrantTopMenusRequest, error) {
			topList := req.TopMenuIDs
			if len(topList) == 0 {
				topList = req.TopMenuIDsCamel
			}
			if len(topList) == 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "顶部菜单ID列表不能为空")
			}
			topIDs := make([]int64, 0, len(topList))
			for _, id := range topList {
				if id.Int64() <= 0 {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "顶部菜单ID必须为正整数")
				}
				topIDs = append(topIDs, id.Int64())
			}

			menuList := req.MenuIDs
			if len(menuList) == 0 {
				menuList = req.MenuIDsCamel
			}
			menuIDs := make([]int64, 0, len(menuList))
			for _, id := range menuList {
				if id.Int64() <= 0 {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "菜单ID必须为正整数")
				}
				menuIDs = append(menuIDs, id.Int64())
			}
			return &systemv1.GrantTopMenusRequest{
				TopMenuIds: topIDs,
				MenuIds:    menuIDs,
			}, nil
		},
		func(ctx context.Context, in *systemv1.GrantTopMenusRequest, opts ...grpc.CallOption) (*systemv1.GrantTopMenusResponse, error) {
			return svcCtx.SystemClient.GrantTopMenus(ctx, in, opts...)
		},
		func(rpcResp *systemv1.GrantTopMenusResponse) map[string]bool {
			return map[string]bool{"success": rpcResp.GetSuccess()}
		},
	)
}

// toUserTopMenusVO 将下游 GetUserTopMenusResponse 转换为当前登录用户可见的顶部导航菜单分组列表。
func toUserTopMenusVO(rpcResp *systemv1.GetUserTopMenusResponse) []*TopMenuInfoVO {
	out := make([]*TopMenuInfoVO, 0, len(rpcResp.GetList()))
	for _, item := range rpcResp.GetList() {
		if item == nil {
			continue
		}
		out = append(out, toTopMenuInfoVO(item))
	}
	return out
}

func toTopMenuInfoVO(item *systemv1.TopMenuInfo) *TopMenuInfoVO {
	return &TopMenuInfoVO{
		ID:       snowflake.ID(item.GetId()),
		TenantID: item.GetTenantId(),
		Code:     item.GetCode(),
		Name:     item.GetName(),
		Source:   item.GetSource(),
		Path:     item.GetPath(),
		Sort:     item.GetSort(),
	}
}
