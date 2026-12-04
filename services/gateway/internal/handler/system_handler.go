// Package handler 实现系统管理微服务 (service-system) 相关的网关 HTTP 路由处理器。
package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/excel"
	"github.com/go-blade/pkg/i18n"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

const errSystemUnavailable = "下游 System 系统服务不可用"

// handleGetTenant 代理查询租户信息请求。
func handleGetTenant(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.GetTenantRequest, error) {
			tenantID := strings.TrimSpace(r.URL.Query().Get("tenantId"))
			if tenantID == "" {
				tenantID = strings.TrimSpace(r.URL.Query().Get("tenant_id"))
			}
			if tenantID == "" {
				tenantID = tenant.FromTenant(r.Context())
			}
			if tenantID != tenant.FromTenant(r.Context()) && !hasRequestPermission(r.Context(), "tenant:list") {
				return nil, xerr.NewCodeError(xerr.Forbidden, "无权查询其他租户信息")
			}
			return &systemv1.GetTenantRequest{TenantId: tenantID}, nil
		},
		func(ctx context.Context, in *systemv1.GetTenantRequest, opts ...grpc.CallOption) (*systemv1.GetTenantResponse, error) {
			return svcCtx.SystemClient.GetTenant(ctx, in, opts...)
		},
		func(rpcResp *systemv1.GetTenantResponse) *TenantInfoVO {
			t := rpcResp.GetTenant()
			if t == nil {
				return nil
			}
			return &TenantInfoVO{
				ID:            snowflake.ID(t.GetId()),
				TenantID:      t.GetTenantId(),
				TenantName:    t.GetTenantName(),
				Linkman:       t.GetLinkman(),
				ContactNumber: t.GetContactNumber(),
				Address:       t.GetAddress(),
				Status:        t.GetStatus(),
			}
		},
	)
}

// handleListTenants 代理分页查询系统租户列表。
func handleListTenants(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListTenantsRequest, error) {
			tenantID := strings.TrimSpace(r.URL.Query().Get("tenantId"))
			if tenantID == "" {
				tenantID = strings.TrimSpace(r.URL.Query().Get("tenant_id"))
			}
			tenantName := strings.TrimSpace(r.URL.Query().Get("tenantName"))
			if tenantName == "" {
				tenantName = strings.TrimSpace(r.URL.Query().Get("tenant_name"))
			}
			return &systemv1.ListTenantsRequest{
				Current:    parseQueryInt64(r, "current", 1),
				Size:       parseQueryInt64(r, "size", 10),
				TenantId:   tenantID,
				TenantName: tenantName,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListTenantsRequest, opts ...grpc.CallOption) (*systemv1.ListTenantsResponse, error) {
			return svcCtx.SystemClient.ListTenants(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListTenantsResponse) *response.IPage[*TenantInfoVO] {
			records := make([]*TenantInfoVO, 0, len(rpcResp.GetRecords()))
			for _, t := range rpcResp.GetRecords() {
				if t == nil {
					continue
				}
				records = append(records, &TenantInfoVO{
					ID:            snowflake.ID(t.GetId()),
					TenantID:      t.GetTenantId(),
					TenantName:    t.GetTenantName(),
					Linkman:       t.GetLinkman(),
					ContactNumber: t.GetContactNumber(),
					Address:       t.GetAddress(),
					Status:        t.GetStatus(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// toGetUserVO 将下游 GetUserResponse 转换为当前登录用户信息与权限视图。
func toGetUserVO(rpcResp *systemv1.GetUserResponse) map[string]any {
	var userVO *UserInfoVO
	if u := rpcResp.GetUser(); u != nil {
		userVO = &UserInfoVO{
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
		}
	}
	roles := rpcResp.GetRoles()
	if roles == nil {
		roles = make([]string, 0)
	}
	permissions := rpcResp.GetPermissions()
	if permissions == nil {
		permissions = make([]string, 0)
	}
	return map[string]any{
		"user":        userVO,
		"roles":       roles,
		"permissions": commerceButtonAliases(permissions),
	}
}

// handleGetRoutes 代理获取用户动态路由树与权限按钮。
func handleGetRoutes(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.GetUserRoutesRequest, error) {
			claims := pkgmiddleware.FromClaims(r.Context())
			if claims == nil || claims.UserID <= 0 {
				return nil, xerr.NewCodeError(xerr.Unauthorized, "未通过身份认证")
			}
			return &systemv1.GetUserRoutesRequest{
				UserId:    claims.UserID,
				RoleIds:   claims.RoleID,
				TopMenuId: parseQueryInt64(r, "topMenuId", parseQueryInt64(r, "top_menu_id", 0)),
			}, nil
		},
		func(ctx context.Context, in *systemv1.GetUserRoutesRequest, opts ...grpc.CallOption) (*systemv1.GetUserRoutesResponse, error) {
			return svcCtx.SystemClient.GetUserRoutes(ctx, in, opts...)
		},
		func(rpcResp *systemv1.GetUserRoutesResponse) map[string]any {
			routes := make([]*MenuInfoVO, 0, len(rpcResp.GetRoutes()))
			for _, m := range rpcResp.GetRoutes() {
				if m == nil {
					continue
				}
				routes = append(routes, &MenuInfoVO{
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
			buttons := rpcResp.GetButtons()
			if buttons == nil {
				buttons = make([]string, 0)
			}
			return map[string]any{
				"routes":  routes,
				"buttons": commerceButtonAliases(buttons),
			}
		},
	)
}

// handleListUsers 代理分页查询系统用户列表。
func handleListUsers(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListUsersRequest, error) {
			realName := strings.TrimSpace(r.URL.Query().Get("realName"))
			if realName == "" {
				realName = strings.TrimSpace(r.URL.Query().Get("real_name"))
			}
			return &systemv1.ListUsersRequest{
				Current:             parseQueryInt64(r, "current", 1),
				Size:                parseQueryInt64(r, "size", 10),
				Account:             strings.TrimSpace(r.URL.Query().Get("account")),
				RealName:            realName,
				DeptId:              parseQueryInt64(r, "deptId", parseQueryInt64(r, "dept_id", 0)),
				IncludeTranslations: true,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListUsersRequest, opts ...grpc.CallOption) (*systemv1.ListUsersResponse, error) {
			return svcCtx.SystemClient.ListUsers(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListUsersResponse) *response.IPage[*UserInfoVO] {
			records := make([]*UserInfoVO, 0, len(rpcResp.GetRecords()))
			for _, u := range rpcResp.GetRecords() {
				if user := toManagedUserVO(u); user != nil {
					records = append(records, user)
				}
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// handleSaveUser 代理新增或修改系统用户。
func handleSaveUser(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *userSaveRequest) (*systemv1.SaveUserRequest, error) {
			permission := "user:add"
			if req.ID.Int64() != 0 {
				permission = "user:edit"
			}
			if !hasRequestPermission(ctx, permission) {
				return nil, xerr.NewCodeError(xerr.Forbidden, "权限不足，拒绝访问")
			}
			if req.ID.Int64() > 0 && !req.complete {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "更新用户前必须读取完整资料，禁止部分字段覆盖")
			}
			if req.ID.Int64() == 0 && strings.TrimSpace(req.Email) == "" && strings.TrimSpace(req.Account) == "" {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "电子邮箱不能为空")
			}
			return &systemv1.SaveUserRequest{
				Id:       req.ID.Int64(),
				Account:  req.Account,
				Password: req.Password,
				Name:     req.Name,
				RealName: req.RealName,
				Email:    req.Email,
				Phone:    req.Phone,
				DeptId:   req.DeptID.Int64(),
				PostId:   req.PostID,
				RoleId:   req.RoleID,
				Status:   req.Status,
				Avatar:   req.Avatar,
			}, nil
		},
		func(ctx context.Context, in *systemv1.SaveUserRequest, opts ...grpc.CallOption) (*systemv1.SaveUserResponse, error) {
			return svcCtx.SystemClient.SaveUser(ctx, in, opts...)
		},
		func(rpcResp *systemv1.SaveUserResponse) map[string]any {
			return map[string]any{"id": snowflake.ID(rpcResp.GetId())}
		},
	)
}

// handleUpdatePassword 代理已登录用户自助修改个人登录密码。
func handleUpdatePassword(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type updatePasswordReq struct {
		OldPassword      string `json:"old_password"`
		OldPasswordCamel string `json:"oldPassword"`
		NewPassword      string `json:"new_password"`
		NewPasswordCamel string `json:"newPassword"`
	}
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *updatePasswordReq) (*systemv1.UpdatePasswordRequest, error) {
			claims := pkgmiddleware.FromClaims(ctx)
			if claims == nil || claims.UserID <= 0 {
				return nil, xerr.NewCodeError(xerr.Unauthorized, "登录态无效，请重新登录")
			}
			oldPwd := strings.TrimSpace(req.OldPassword)
			if oldPwd == "" {
				oldPwd = strings.TrimSpace(req.OldPasswordCamel)
			}
			newPwd := strings.TrimSpace(req.NewPassword)
			if newPwd == "" {
				newPwd = strings.TrimSpace(req.NewPasswordCamel)
			}
			return &systemv1.UpdatePasswordRequest{
				UserId:      claims.UserID,
				OldPassword: oldPwd,
				NewPassword: newPwd,
			}, nil
		},
		func(ctx context.Context, in *systemv1.UpdatePasswordRequest, opts ...grpc.CallOption) (*systemv1.UpdatePasswordResponse, error) {
			return svcCtx.SystemClient.UpdatePassword(ctx, in, opts...)
		},
		func(rpcResp *systemv1.UpdatePasswordResponse) map[string]bool {
			return map[string]bool{"success": rpcResp.GetSuccess()}
		},
	)
}

// handleResetPassword 代理管理员按当前租户初始密码参数批量重置用户密码。
func handleResetPassword(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleIDListToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ids []int64) *systemv1.ResetPasswordRequest {
			return &systemv1.ResetPasswordRequest{UserIds: ids}
		},
		func(ctx context.Context, in *systemv1.ResetPasswordRequest, opts ...grpc.CallOption) (*systemv1.ResetPasswordResponse, error) {
			return svcCtx.SystemClient.ResetPassword(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ResetPasswordResponse) int64 {
			return rpcResp.GetAffected()
		},
	)
}

// handleExportUsers 代理导出当前租户及当前登录用户五级 DataScope 可见的系统用户列表为标准 CSV/Excel 表格。
func handleExportUsers(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if svcCtx.SystemClient == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		realName := strings.TrimSpace(r.URL.Query().Get("realName"))
		if realName == "" {
			realName = strings.TrimSpace(r.URL.Query().Get("real_name"))
		}
		shouldMask := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("mask")), "true") || strings.TrimSpace(r.URL.Query().Get("mask")) == "1"

		rpcReq := &systemv1.ListUsersRequest{
			Current:  1,
			Size:     500,
			Account:  strings.TrimSpace(r.URL.Query().Get("account")),
			RealName: realName,
			DeptId:   parseQueryInt64(r, "deptId", parseQueryInt64(r, "dept_id", 0)),
		}
		records := make([]UserInfoVO, 0)
		for {
			rpcResp, err := svcCtx.SystemClient.ListUsers(ctx, rpcReq)
			if err != nil {
				response.ResultResponse(ctx, w, nil, err)
				return
			}
			for _, u := range rpcResp.GetRecords() {
				if u == nil {
					continue
				}
				vo := UserInfoVO{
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
				}
				if shouldMask {
					vo.Phone = crypto.MaskByRule("phone", vo.Phone)
					vo.Email = crypto.MaskByRule("email", vo.Email)
				}
				records = append(records, vo)
			}
			if len(rpcResp.GetRecords()) == 0 || rpcReq.Current*rpcResp.GetSize() >= rpcResp.GetTotal() {
				break
			}
			rpcReq.Current++
		}

		if traceID := trace.TraceIDFromContext(ctx); traceID != "" {
			w.Header().Set("X-Trace-Id", traceID)
		}
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="blade_users.csv"`)
		w.WriteHeader(http.StatusOK)
		_ = excel.ExportCtx(ctx, w, records)
	}
}

// handleImportUsers 代理批量导入系统用户表格（逐行执行校验，通过后自动应用租户初始密码批量落库）。
func handleImportUsers(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type userImportRow struct {
		Account  string       `excel:"column:登录账号;column_en:Account;index:0" validate:"max=254" label:"登录账号" label_en:"Account"`
		Name     string       `excel:"column:用户姓名;column_en:User name;index:1" validate:"required,max=20" label:"用户姓名" label_en:"User name"`
		RealName string       `excel:"column:真实姓名;column_en:Full name;index:2" label:"真实姓名" label_en:"Full name"`
		Email    string       `excel:"column:电子邮箱;column_en:Email;index:3" validate:"required,email,max=254" label:"电子邮箱" label_en:"Email"`
		Phone    string       `excel:"column:手机号码;column_en:Phone number;index:4" validate:"phone" label:"手机号码" label_en:"Phone number"`
		DeptID   snowflake.ID `excel:"column:部门ID;column_en:Department ID;index:5" label:"部门ID" label_en:"Department ID"`
		PostID   string       `excel:"column:岗位ID;column_en:Position ID;index:6" label:"岗位ID" label_en:"Position ID"`
		RoleID   string       `excel:"column:角色ID;column_en:Role ID;index:7" label:"角色ID" label_en:"Role ID"`
		Password string       `excel:"column:密码;column_en:Password;index:8" label:"密码" label_en:"Password"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if svcCtx.SystemClient == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, oss.DefaultMaxFileSize)

		var reader io.Reader
		ct := strings.ToLower(r.Header.Get("Content-Type"))
		if strings.Contains(ct, "multipart/form-data") {
			if err := r.ParseMultipartForm(oss.DefaultMaxFileSize); err != nil {
				response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "解析上传表格表单失败", "Could not read the CSV upload form"))
				return
			}
			if r.MultipartForm != nil {
				defer func() {
					_ = r.MultipartForm.RemoveAll()
				}()
			}
			file, _, err := r.FormFile("file")
			if err != nil {
				response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "未找到上传文件字段 file", "The upload form must include a file field"))
				return
			}
			defer func() {
				_ = file.Close()
			}()
			reader = file
		} else {
			reader = r.Body
		}

		impRes, err := excel.ImportCtx[userImportRow](ctx, reader)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		if impRes.HasErrors() {
			response.ResultResponse(ctx, w, map[string]any{
				"imported": 0,
				"ids":      []snowflake.ID{},
				"errors":   impRes.Errors,
			}, xerr.NewCodeError(xerr.RequestParamError, impRes.ErrorSummary()))
			return
		}
		if len(impRes.Records) == 0 {
			response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导入表格不包含有效用户数据行", "The CSV file contains no valid user records"))
			return
		}

		importedIDs := make([]snowflake.ID, 0, len(impRes.Records))
		rowErrors := make([]excel.RowError, 0)
		var firstErr error
		for idx, row := range impRes.Records {
			rpcResp, saveErr := svcCtx.SystemClient.SaveUser(ctx, &systemv1.SaveUserRequest{
				Account:  row.Account,
				Password: row.Password,
				Name:     row.Name,
				RealName: row.RealName,
				Email:    row.Email,
				Phone:    row.Phone,
				DeptId:   row.DeptID.Int64(),
				PostId:   row.PostID,
				RoleId:   row.RoleID,
				Status:   1,
			})
			if saveErr != nil {
				if firstErr == nil {
					firstErr = saveErr
				}
				rowErrors = append(rowErrors, excel.RowError{Row: impRes.RecordRows[idx], Message: i18n.Text(ctx, "用户保存失败", "Could not save the user")})
				continue
			}
			importedIDs = append(importedIDs, snowflake.ID(rpcResp.GetId()))
		}

		response.ResultResponse(ctx, w, map[string]any{
			"imported": len(importedIDs),
			"ids":      importedIDs,
			"errors":   rowErrors,
		}, firstErr)
	}
}

// convertDeptTree 将下游部门信息递归转换为网关部门树视图对象。
func convertDeptTree(nodes []*systemv1.DeptInfo) []*DeptInfoVO {
	out := make([]*DeptInfoVO, 0, len(nodes))
	for _, n := range nodes {
		if n == nil {
			continue
		}
		vo := &DeptInfoVO{
			ID:       snowflake.ID(n.GetId()),
			TenantID: n.GetTenantId(),
			ParentID: snowflake.ID(n.GetParentId()),
			DeptName: n.GetDeptName(),
			FullName: n.GetFullName(),
			Sort:     n.GetSort(),
			Remark:   n.GetRemark(),
		}
		if len(n.GetChildren()) > 0 {
			vo.Children = convertDeptTree(n.GetChildren())
		}
		out = append(out, vo)
	}
	return out
}

// handleGetDeptTree 代理查询部门树。
func handleGetDeptTree(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.GetDeptTreeRequest, error) {
			deptName := strings.TrimSpace(r.URL.Query().Get("deptName"))
			if deptName == "" {
				deptName = strings.TrimSpace(r.URL.Query().Get("dept_name"))
			}
			return &systemv1.GetDeptTreeRequest{DeptName: deptName}, nil
		},
		func(ctx context.Context, in *systemv1.GetDeptTreeRequest, opts ...grpc.CallOption) (*systemv1.GetDeptTreeResponse, error) {
			return svcCtx.SystemClient.GetDeptTree(ctx, in, opts...)
		},
		func(rpcResp *systemv1.GetDeptTreeResponse) []*DeptInfoVO {
			return convertDeptTree(rpcResp.GetTree())
		},
	)
}

// handleListRoles 代理分页查询角色列表。
func handleListRoles(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListRolesRequest, error) {
			roleName := strings.TrimSpace(r.URL.Query().Get("roleName"))
			if roleName == "" {
				roleName = strings.TrimSpace(r.URL.Query().Get("role_name"))
			}
			roleAlias := strings.TrimSpace(r.URL.Query().Get("roleAlias"))
			if roleAlias == "" {
				roleAlias = strings.TrimSpace(r.URL.Query().Get("role_alias"))
			}
			return &systemv1.ListRolesRequest{
				Current:   parseQueryInt64(r, "current", 1),
				Size:      parseQueryInt64(r, "size", 10),
				RoleName:  roleName,
				RoleAlias: roleAlias,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListRolesRequest, opts ...grpc.CallOption) (*systemv1.ListRolesResponse, error) {
			return svcCtx.SystemClient.ListRoles(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListRolesResponse) *response.IPage[*RoleInfoVO] {
			records := make([]*RoleInfoVO, 0, len(rpcResp.GetRecords()))
			for _, item := range rpcResp.GetRecords() {
				if item == nil {
					continue
				}
				records = append(records, &RoleInfoVO{
					ID:               snowflake.ID(item.GetId()),
					TenantID:         item.GetTenantId(),
					ParentID:         snowflake.ID(item.GetParentId()),
					RoleName:         item.GetRoleName(),
					RoleAlias:        item.GetRoleAlias(),
					Sort:             item.GetSort(),
					DataScopeType:    item.GetDataScopeType(),
					DataScopeDeptIDs: item.GetDataScopeDeptIds(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// handleGetRoleMenuKeys 代理查询指定角色已授权的菜单与按钮主键 ID 列表。
func handleGetRoleMenuKeys(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.GetRoleMenuIdsRequest, error) {
			raw := strings.TrimSpace(r.URL.Query().Get("role_id"))
			if raw == "" {
				raw = strings.TrimSpace(r.URL.Query().Get("roleId"))
			}
			if raw == "" {
				raw = strings.TrimSpace(r.URL.Query().Get("roleIds"))
			}
			if raw == "" || strings.Contains(raw, ",") {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "角色ID格式错误")
			}
			roleID, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || roleID <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "角色ID格式错误")
			}
			return &systemv1.GetRoleMenuIdsRequest{RoleId: roleID}, nil
		},
		func(ctx context.Context, in *systemv1.GetRoleMenuIdsRequest, opts ...grpc.CallOption) (*systemv1.GetRoleMenuIdsResponse, error) {
			return svcCtx.SystemClient.GetRoleMenuIds(ctx, in, opts...)
		},
		func(rpcResp *systemv1.GetRoleMenuIdsResponse) *RoleMenuKeysVO {
			ids := make([]snowflake.ID, 0, len(rpcResp.GetMenuIds()))
			for _, id := range rpcResp.GetMenuIds() {
				if id > 0 {
					ids = append(ids, snowflake.ID(id))
				}
			}
			return &RoleMenuKeysVO{MenuIDs: ids}
		},
	)
}

// handleGrantRoleMenus 代理为角色分配菜单与按钮权限（成功后清理本实例权限缓存）。
func handleGrantRoleMenus(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type grantReq struct {
		RoleID  snowflake.ID   `json:"role_id"`
		RoleIDs []snowflake.ID `json:"role_ids" label:"角色ID列表"`
		MenuIDs []snowflake.ID `json:"menu_ids" label:"菜单ID列表"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if svcCtx.SystemClient == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		var req grantReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误"))
			return
		}
		if len(req.RoleIDs) == 0 && req.RoleID.Int64() > 0 {
			req.RoleIDs = []snowflake.ID{req.RoleID}
		}
		if len(req.RoleIDs) == 0 {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "角色ID列表不能为空"))
			return
		}
		roleIDs := make([]int64, 0, len(req.RoleIDs))
		for _, id := range req.RoleIDs {
			roleIDs = append(roleIDs, id.Int64())
		}
		menuIDs := make([]int64, 0, len(req.MenuIDs))
		for _, id := range req.MenuIDs {
			menuIDs = append(menuIDs, id.Int64())
		}
		rpcResp, err := svcCtx.SystemClient.GrantRoleMenus(ctx, &systemv1.GrantRoleMenusRequest{
			RoleIds: roleIDs,
			MenuIds: menuIDs,
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		if svcCtx.PermCache != nil {
			_ = svcCtx.PermCache.DeleteByPrefix(ctx, "")
		}
		response.ResultResponse(ctx, w, map[string]bool{"success": rpcResp.GetSuccess()}, nil)
	}
}

// handleGrantRoleDataScope 代理为角色分配行级数据权限类型与自定义部门集合（成功后清理本实例权限缓存）。
func handleGrantRoleDataScope(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type grantDataScopeReq struct {
		RoleID        snowflake.ID   `json:"role_id" validate:"required" label:"角色ID" label_en:"Role ID"`
		DataScopeType int32          `json:"data_scope_type" validate:"required" label:"数据权限类型" label_en:"Data scope type"`
		DeptIDs       []snowflake.ID `json:"dept_ids" label:"自定义部门ID列表"`
	}
	return HandleJSONToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(ctx context.Context, req *grantDataScopeReq) (*systemv1.GrantRoleDataScopeRequest, error) {
			deptIDs := make([]int64, 0, len(req.DeptIDs))
			for _, id := range req.DeptIDs {
				if req.DataScopeType == 2 && id.Int64() <= 0 {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "自定义部门ID无效")
				}
				if id.Int64() > 0 {
					deptIDs = append(deptIDs, id.Int64())
				}
			}
			return &systemv1.GrantRoleDataScopeRequest{
				RoleId:        req.RoleID.Int64(),
				DataScopeType: req.DataScopeType,
				DeptIds:       deptIDs,
			}, nil
		},
		func(ctx context.Context, in *systemv1.GrantRoleDataScopeRequest, opts ...grpc.CallOption) (*systemv1.GrantRoleDataScopeResponse, error) {
			resp, err := svcCtx.SystemClient.GrantRoleDataScope(ctx, in, opts...)
			if err != nil {
				return nil, err
			}
			if svcCtx.PermCache != nil {
				_ = svcCtx.PermCache.DeleteByPrefix(ctx, "")
			}
			return resp, nil
		},
		func(rpcResp *systemv1.GrantRoleDataScopeResponse) map[string]bool {
			return map[string]bool{"success": rpcResp.GetSuccess()}
		},
	)
}

// toMenuTreeVO 将下游 GetMenuTreeResponse 转换为网关平铺菜单列表视图对象。
func toMenuTreeVO(rpcResp *systemv1.GetMenuTreeResponse) []*MenuInfoVO {
	list := make([]*MenuInfoVO, 0, len(rpcResp.GetList()))
	for _, m := range rpcResp.GetList() {
		if m == nil {
			continue
		}
		list = append(list, &MenuInfoVO{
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
	return list
}

// handleListDicts 代理分页查询字典列表。
func handleListDicts(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListDictsRequest, error) {
			query := r.URL.Query()
			code := strings.TrimSpace(query.Get("code"))
			var exact bool
			if query.Has("exact_code") {
				var err error
				exact, err = strconv.ParseBool(query.Get("exact_code"))
				if err != nil || exact && code == "" {
					return nil, xerr.NewCode(xerr.RequestParamError)
				}
			}
			dictVal := strings.TrimSpace(query.Get("dictValue"))
			if dictVal == "" {
				dictVal = strings.TrimSpace(query.Get("dict_value"))
			}
			return &systemv1.ListDictsRequest{
				Current:   parseQueryInt64(r, "current", 1),
				Size:      parseQueryInt64(r, "size", 10),
				Code:      code,
				DictValue: dictVal,
				ParentId:  parseQueryInt64(r, "parentId", parseQueryInt64(r, "parent_id", -1)),
				ExactCode: exact,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListDictsRequest, opts ...grpc.CallOption) (*systemv1.ListDictsResponse, error) {
			return svcCtx.SystemClient.ListDicts(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListDictsResponse) *response.IPage[*DictInfoVO] {
			records := make([]*DictInfoVO, 0, len(rpcResp.GetRecords()))
			for _, d := range rpcResp.GetRecords() {
				if d == nil {
					continue
				}
				records = append(records, &DictInfoVO{
					ID:          snowflake.ID(d.GetId()),
					ParentID:    snowflake.ID(d.GetParentId()),
					Code:        d.GetCode(),
					DictKey:     d.GetDictKey(),
					DictValue:   d.GetDictValue(),
					DictValueEn: d.GetDictValueEn(),
					Sort:        d.GetSort(),
					Remark:      d.GetRemark(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// handleListParams 代理分页查询系统动态参数列表。
func handleListParams(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListParamsRequest, error) {
			paramName := strings.TrimSpace(r.URL.Query().Get("paramName"))
			if paramName == "" {
				paramName = strings.TrimSpace(r.URL.Query().Get("param_name"))
			}
			paramKey := strings.TrimSpace(r.URL.Query().Get("paramKey"))
			if paramKey == "" {
				paramKey = strings.TrimSpace(r.URL.Query().Get("param_key"))
			}
			return &systemv1.ListParamsRequest{
				Current:   parseQueryInt64(r, "current", 1),
				Size:      parseQueryInt64(r, "size", 10),
				ParamName: paramName,
				ParamKey:  paramKey,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListParamsRequest, opts ...grpc.CallOption) (*systemv1.ListParamsResponse, error) {
			return svcCtx.SystemClient.ListParams(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListParamsResponse) *response.IPage[*ParamInfoVO] {
			records := make([]*ParamInfoVO, 0, len(rpcResp.GetRecords()))
			for _, p := range rpcResp.GetRecords() {
				if p == nil {
					continue
				}
				records = append(records, &ParamInfoVO{
					ID:         snowflake.ID(p.GetId()),
					TenantID:   p.GetTenantId(),
					ParamName:  p.GetParamName(),
					ParamKey:   p.GetParamKey(),
					ParamValue: p.GetParamValue(),
					Remark:     p.GetRemark(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// handleListPosts 代理分页查询系统岗位列表。
func handleListPosts(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListPostsRequest, error) {
			postCode := strings.TrimSpace(r.URL.Query().Get("postCode"))
			if postCode == "" {
				postCode = strings.TrimSpace(r.URL.Query().Get("post_code"))
			}
			postName := strings.TrimSpace(r.URL.Query().Get("postName"))
			if postName == "" {
				postName = strings.TrimSpace(r.URL.Query().Get("post_name"))
			}
			return &systemv1.ListPostsRequest{
				Current:  parseQueryInt64(r, "current", 1),
				Size:     parseQueryInt64(r, "size", 10),
				PostCode: postCode,
				PostName: postName,
				Category: int32(parseQueryInt64(r, "category", 0)),
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListPostsRequest, opts ...grpc.CallOption) (*systemv1.ListPostsResponse, error) {
			return svcCtx.SystemClient.ListPosts(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListPostsResponse) *response.IPage[*PostInfoVO] {
			records := make([]*PostInfoVO, 0, len(rpcResp.GetRecords()))
			for _, p := range rpcResp.GetRecords() {
				if p == nil {
					continue
				}
				records = append(records, &PostInfoVO{
					ID:       snowflake.ID(p.GetId()),
					TenantID: p.GetTenantId(),
					Category: p.GetCategory(),
					PostCode: p.GetPostCode(),
					PostName: p.GetPostName(),
					Sort:     p.GetSort(),
					Remark:   p.GetRemark(),
					Status:   p.GetStatus(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// handleGetRegionTree 代理查询国家/省/市/区县多级行政区划树。
func handleGetRegionTree(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.GetRegionTreeRequest, error) {
			parentCode := strings.TrimSpace(r.URL.Query().Get("parentCode"))
			if parentCode == "" {
				parentCode = strings.TrimSpace(r.URL.Query().Get("parent_code"))
			}
			return &systemv1.GetRegionTreeRequest{
				ParentCode: parentCode,
				Name:       strings.TrimSpace(r.URL.Query().Get("name")),
			}, nil
		},
		func(ctx context.Context, in *systemv1.GetRegionTreeRequest, opts ...grpc.CallOption) (*systemv1.GetRegionTreeResponse, error) {
			return svcCtx.SystemClient.GetRegionTree(ctx, in, opts...)
		},
		func(rpcResp *systemv1.GetRegionTreeResponse) []*RegionInfoVO {
			return toRegionVOList(rpcResp.GetTree())
		},
	)
}

// handleListRegions 代理查询行政区划平铺列表或按父编码懒加载列表。
func handleListRegions(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListRegionsRequest, error) {
			parentCode := strings.TrimSpace(r.URL.Query().Get("parentCode"))
			if parentCode == "" {
				parentCode = strings.TrimSpace(r.URL.Query().Get("parent_code"))
			}
			return &systemv1.ListRegionsRequest{
				ParentCode:  parentCode,
				Code:        strings.TrimSpace(r.URL.Query().Get("code")),
				Name:        strings.TrimSpace(r.URL.Query().Get("name")),
				RegionLevel: int32(parseQueryInt64(r, "regionLevel", parseQueryInt64(r, "region_level", 0))),
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListRegionsRequest, opts ...grpc.CallOption) (*systemv1.ListRegionsResponse, error) {
			return svcCtx.SystemClient.ListRegions(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListRegionsResponse) []*RegionInfoVO {
			return toRegionVOList(rpcResp.GetRecords())
		},
	)
}

// handleDeleteRegions 代理批量逻辑删除行政区划节点（以区划编码而非雪花 ID 作为删除键）。
func handleDeleteRegions(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type delRegionReq struct {
		Codes string   `json:"codes"`
		Code  string   `json:"code"`
		IDs   string   `json:"ids"`
		List  []string `json:"list"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if svcCtx.SystemClient == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		var codes []string
		rawQuery := strings.TrimSpace(r.URL.Query().Get("codes"))
		if rawQuery == "" {
			rawQuery = strings.TrimSpace(r.URL.Query().Get("code"))
		}
		if rawQuery == "" {
			rawQuery = strings.TrimSpace(r.URL.Query().Get("ids"))
		}
		if rawQuery != "" {
			for _, p := range strings.Split(rawQuery, ",") {
				if trimmed := strings.TrimSpace(p); trimmed != "" {
					codes = append(codes, trimmed)
				}
			}
		} else {
			var body delRegionReq
			_ = json.NewDecoder(r.Body).Decode(&body)
			raw := body.Codes
			if raw == "" {
				raw = body.Code
			}
			if raw == "" {
				raw = body.IDs
			}
			for _, p := range strings.Split(raw, ",") {
				if trimmed := strings.TrimSpace(p); trimmed != "" {
					codes = append(codes, trimmed)
				}
			}
			codes = append(codes, body.List...)
		}

		rpcResp, err := svcCtx.SystemClient.DeleteRegions(ctx, &systemv1.DeleteRegionsRequest{Codes: codes})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		response.ResultResponse(ctx, w, map[string]int64{"affected": rpcResp.GetAffected()}, nil)
	}
}

// toRegionVOList 将下游行政区划信息递归转换为网关行政区划树视图对象。
func toRegionVOList(items []*systemv1.RegionInfo) []*RegionInfoVO {
	if len(items) == 0 {
		return []*RegionInfoVO{}
	}
	out := make([]*RegionInfoVO, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		vo := &RegionInfoVO{
			Code:         item.GetCode(),
			ParentCode:   item.GetParentCode(),
			Ancestors:    item.GetAncestors(),
			Name:         item.GetName(),
			ProvinceCode: item.GetProvinceCode(),
			ProvinceName: item.GetProvinceName(),
			CityCode:     item.GetCityCode(),
			CityName:     item.GetCityName(),
			DistrictCode: item.GetDistrictCode(),
			DistrictName: item.GetDistrictName(),
			RegionLevel:  item.GetRegionLevel(),
			Sort:         item.GetSort(),
			Remark:       item.GetRemark(),
		}
		if len(item.GetChildren()) > 0 {
			vo.Children = toRegionVOList(item.GetChildren())
		}
		out = append(out, vo)
	}
	return out
}

// handleListAuditLogs 代理分页查询 API 操作审计日志列表。
func handleListAuditLogs(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListAuditLogsRequest, error) {
			traceID := strings.TrimSpace(r.URL.Query().Get("traceId"))
			if traceID == "" {
				traceID = strings.TrimSpace(r.URL.Query().Get("trace_id"))
			}
			return &systemv1.ListAuditLogsRequest{
				Current:    parseQueryInt64(r, "current", 1),
				Size:       parseQueryInt64(r, "size", 10),
				Account:    strings.TrimSpace(r.URL.Query().Get("account")),
				Method:     strings.TrimSpace(r.URL.Query().Get("method")),
				Path:       strings.TrimSpace(r.URL.Query().Get("path")),
				StatusCode: int32(parseQueryInt64(r, "statusCode", parseQueryInt64(r, "status_code", 0))),
				TraceId:    traceID,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListAuditLogsRequest, opts ...grpc.CallOption) (*systemv1.ListAuditLogsResponse, error) {
			return svcCtx.SystemClient.ListAuditLogs(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListAuditLogsResponse) *response.IPage[*AuditLogInfoVO] {
			records := make([]*AuditLogInfoVO, 0, len(rpcResp.GetRecords()))
			for _, item := range rpcResp.GetRecords() {
				if item == nil {
					continue
				}
				records = append(records, &AuditLogInfoVO{
					ID:          snowflake.ID(item.GetId()),
					TenantID:    item.GetTenantId(),
					ServiceName: item.GetServiceName(),
					UserID:      snowflake.ID(item.GetUserId()),
					Account:     item.GetAccount(),
					Method:      item.GetMethod(),
					Path:        item.GetPath(),
					QueryParams: item.GetQueryParams(),
					RequestBody: item.GetRequestBody(),
					StatusCode:  item.GetStatusCode(),
					DurationMs:  item.GetDurationMs(),
					ClientIP:    item.GetClientIp(),
					TraceID:     item.GetTraceId(),
					CreatedAt:   item.GetCreatedAt(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// handleListErrorLogs 代理分页查询系统全局异常日志列表。
func handleListErrorLogs(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.SystemClient },
		errSystemUnavailable,
		func(r *http.Request) (*systemv1.ListErrorLogsRequest, error) {
			serviceName := strings.TrimSpace(r.URL.Query().Get("serviceName"))
			if serviceName == "" {
				serviceName = strings.TrimSpace(r.URL.Query().Get("service_name"))
			}
			traceID := strings.TrimSpace(r.URL.Query().Get("traceId"))
			if traceID == "" {
				traceID = strings.TrimSpace(r.URL.Query().Get("trace_id"))
			}
			return &systemv1.ListErrorLogsRequest{
				Current:     parseQueryInt64(r, "current", 1),
				Size:        parseQueryInt64(r, "size", 10),
				ServiceName: serviceName,
				Method:      strings.TrimSpace(r.URL.Query().Get("method")),
				Path:        strings.TrimSpace(r.URL.Query().Get("path")),
				TraceId:     traceID,
			}, nil
		},
		func(ctx context.Context, in *systemv1.ListErrorLogsRequest, opts ...grpc.CallOption) (*systemv1.ListErrorLogsResponse, error) {
			return svcCtx.SystemClient.ListErrorLogs(ctx, in, opts...)
		},
		func(rpcResp *systemv1.ListErrorLogsResponse) *response.IPage[*ErrorLogInfoVO] {
			records := make([]*ErrorLogInfoVO, 0, len(rpcResp.GetRecords()))
			for _, item := range rpcResp.GetRecords() {
				if item == nil {
					continue
				}
				records = append(records, &ErrorLogInfoVO{
					ID:          snowflake.ID(item.GetId()),
					TenantID:    item.GetTenantId(),
					ServiceName: item.GetServiceName(),
					UserID:      snowflake.ID(item.GetUserId()),
					Account:     item.GetAccount(),
					Method:      item.GetMethod(),
					Path:        item.GetPath(),
					QueryParams: item.GetQueryParams(),
					RequestBody: item.GetRequestBody(),
					StatusCode:  item.GetStatusCode(),
					ErrorType:   item.GetErrorType(),
					ErrorMsg:    item.GetErrorMsg(),
					StackTrace:  item.GetStackTrace(),
					ClientIP:    item.GetClientIp(),
					TraceID:     item.GetTraceId(),
					CreatedAt:   item.GetCreatedAt(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}
