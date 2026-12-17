// Package handler 实现系统管理微服务 (service-system) 相关的网关 HTTP 路由处理器。
package handler

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/excel"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/validator"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

const (
	errSystemUnavailable = "下游 System 系统服务不可用"
	// userImportMaxFileSize 限制网关系统用户 CSV 批量导入请求的最大字节数（20 MiB）。
	userImportMaxFileSize int64 = 20 * 1024 * 1024
)

// getTenantBeforeInvoke 兜底当前租户并校验跨租户读取权限。
func getTenantBeforeInvoke(ctx context.Context, _ *http.Request, req *systemv1.GetTenantRequest) error {
	req.TenantId = strings.TrimSpace(req.TenantId)
	if req.TenantId == "" {
		req.TenantId = tenant.FromTenant(ctx)
	}
	if req.TenantId != tenant.FromTenant(ctx) && (tenant.FromTenant(ctx) != tenant.DefaultTenantID || !hasRequestPermission(ctx, "tenant:list")) {
		return xerr.NewCodeError(xerr.Forbidden, "无权查询其他租户信息")
	}
	return nil
}

// toGetTenantVO 将下游租户详情响应转换为兼容 VO。
func toGetTenantVO(rpcResp *systemv1.GetTenantResponse) *TenantInfoVO {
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
}

// listTenantsBeforeInvoke 补齐租户列表默认分页并规整筛选条件。
func listTenantsBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListTenantsRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.TenantId = strings.TrimSpace(req.TenantId)
	req.TenantName = strings.TrimSpace(req.TenantName)
	return nil
}

// toListTenantsVO 将下游租户分页响应转换为兼容分页 VO。
func toListTenantsVO(rpcResp *systemv1.ListTenantsResponse) *response.IPage[*TenantInfoVO] {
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

// getUserRoutesBeforeInvoke 注入当前登录用户与角色列表。
func getUserRoutesBeforeInvoke(ctx context.Context, _ *http.Request, req *systemv1.GetUserRoutesRequest) error {
	claims := pkgmiddleware.FromClaims(ctx)
	if claims == nil || claims.UserID <= 0 {
		return xerr.NewCodeError(xerr.Unauthorized, "未通过身份认证")
	}
	req.UserId = claims.UserID
	req.RoleIds = claims.RoleID
	return nil
}

// toUserRoutesVO 将下游用户动态路由与按钮响应转换为网关视图。
func toUserRoutesVO(rpcResp *systemv1.GetUserRoutesResponse) map[string]any {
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
}

// listUsersBeforeInvoke 补齐用户列表默认分页并开启管理翻译字段。
func listUsersBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListUsersRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.Account = strings.TrimSpace(req.Account)
	req.RealName = strings.TrimSpace(req.RealName)
	req.IncludeTranslations = true
	return nil
}

// toListUsersVO 将用户分页响应转换为网关管理视图。
func toListUsersVO(rpcResp *systemv1.ListUsersResponse) *response.IPage[*UserInfoVO] {
	records := make([]*UserInfoVO, 0, len(rpcResp.GetRecords()))
	for _, u := range rpcResp.GetRecords() {
		if user := toManagedUserVO(u); user != nil {
			records = append(records, user)
		}
	}
	return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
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

const (
	userExportPageSize        = 500
	userImportSaveConcurrency = 8
)

var errImportFileTooLarge = errors.New("import file exceeds size limit")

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

type validatedUserImportRow struct {
	row  int
	item userImportRow
}

type maxBytesStreamReader struct {
	r     io.Reader
	limit int64
	read  int64
}

func (m *maxBytesStreamReader) Read(p []byte) (int, error) {
	if m.limit > 0 && m.read > m.limit {
		return 0, errImportFileTooLarge
	}
	if m.limit > 0 {
		maxRead := (m.limit + 1) - m.read
		if int64(len(p)) > maxRead {
			p = p[:maxRead]
		}
	}
	n, err := m.r.Read(p)
	m.read += int64(n)
	if m.limit > 0 && m.read > m.limit {
		return n, errImportFileTooLarge
	}
	return n, err
}

func userExportCSVHeaders(ctx context.Context) []string {
	if i18n.IsEnglish(ctx) {
		return []string{"User ID", "Tenant ID", "Account", "User name", "Full name", "Email", "Phone number", "Department ID", "Position ID", "Role ID", "Status"}
	}
	return []string{"用户ID", "租户编号", "登录账号", "用户姓名", "真实姓名", "电子邮箱", "手机号码", "部门ID", "岗位ID", "角色ID", "状态"}
}

func writeUserExportRow(cw *csv.Writer, row []string, u *systemv1.UserInfo, shouldMask bool) error {
	email := u.GetEmail()
	phone := u.GetPhone()
	if shouldMask {
		phone = crypto.MaskByRule("phone", phone)
		email = crypto.MaskByRule("email", email)
	}
	row[0] = strconv.FormatInt(u.GetId(), 10)
	row[1] = u.GetTenantId()
	row[2] = u.GetAccount()
	row[3] = u.GetName()
	row[4] = u.GetRealName()
	row[5] = email
	row[6] = phone
	row[7] = strconv.FormatInt(u.GetDeptId(), 10)
	row[8] = u.GetPostId()
	row[9] = u.GetRoleId()
	row[10] = strconv.FormatInt(int64(u.GetStatus()), 10)
	return cw.Write(row)
}

// handleExportUsers 代理导出当前租户及当前登录用户五级 DataScope 可见的系统用户列表为标准 CSV/Excel 表格。
func handleExportUsers(svcCtx *svc.ServiceContext) http.HandlerFunc {
	exportLog := logger.Component("gateway.user_export")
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
			Size:     userExportPageSize,
			Account:  strings.TrimSpace(r.URL.Query().Get("account")),
			RealName: realName,
			DeptId:   parseQueryInt64(r, "deptId", parseQueryInt64(r, "dept_id", 0)),
		}

		// 首页在响应头与流未写出前失败，仍按标准 JSON 错误响应返回。
		rpcResp, err := svcCtx.SystemClient.ListUsers(ctx, rpcReq)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}

		if traceID := trace.TraceIDFromContext(ctx); traceID != "" {
			w.Header().Set("X-Trace-Id", traceID)
		}
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="blade_users.csv"`)
		w.WriteHeader(http.StatusOK)

		if _, writeErr := w.Write(excel.UTF8BOM); writeErr != nil {
			exportLog.Error(ctx, "write csv utf8 bom failed",
				logger.Event("gateway.user_export.stream_write_failed"),
				logger.Int64("page", rpcReq.Current),
				logger.Err(writeErr),
			)
			return
		}

		cw := csv.NewWriter(w)
		if writeErr := cw.Write(userExportCSVHeaders(ctx)); writeErr != nil {
			exportLog.Error(ctx, "write csv header failed",
				logger.Event("gateway.user_export.stream_write_failed"),
				logger.Int64("page", rpcReq.Current),
				logger.Err(writeErr),
			)
			return
		}

		rc := http.NewResponseController(w)
		row := make([]string, 11)
		for {
			for _, u := range rpcResp.GetRecords() {
				if u == nil {
					continue
				}
				if writeErr := writeUserExportRow(cw, row, u, shouldMask); writeErr != nil {
					exportLog.Error(ctx, "write csv row failed",
						logger.Event("gateway.user_export.stream_write_failed"),
						logger.Int64("page", rpcReq.Current),
						logger.Err(writeErr),
					)
					return
				}
			}
			cw.Flush()
			if flushErr := cw.Error(); flushErr != nil {
				exportLog.Error(ctx, "flush csv page failed",
					logger.Event("gateway.user_export.stream_write_failed"),
					logger.Int64("page", rpcReq.Current),
					logger.Err(flushErr),
				)
				return
			}
			_ = rc.Flush()

			pageSize := rpcResp.GetSize()
			if pageSize <= 0 {
				pageSize = rpcReq.Size
			}
			if len(rpcResp.GetRecords()) == 0 || rpcReq.Current*pageSize >= rpcResp.GetTotal() {
				break
			}
			rpcReq.Current++
			rpcResp, err = svcCtx.SystemClient.ListUsers(ctx, rpcReq)
			if err != nil {
				// 流式输出已启动后后续分页失败不得污染 CSV 流，记录结构化错误并干净终止。
				exportLog.Error(ctx, "fetch user export page failed after streaming started",
					logger.Event("gateway.user_export.page_failed"),
					logger.Int64("page", rpcReq.Current),
					logger.Err(err),
				)
				return
			}
		}
	}
}

type userImportColumnDef struct {
	fieldIdx int
	cnName   string
	enName   string
	fieldKey string
}

var userImportColumns = []userImportColumnDef{
	{fieldIdx: 0, cnName: "登录账号", enName: "Account", fieldKey: "account"},
	{fieldIdx: 1, cnName: "用户姓名", enName: "User name", fieldKey: "name"},
	{fieldIdx: 2, cnName: "真实姓名", enName: "Full name", fieldKey: "realname"},
	{fieldIdx: 3, cnName: "电子邮箱", enName: "Email", fieldKey: "email"},
	{fieldIdx: 4, cnName: "手机号码", enName: "Phone number", fieldKey: "phone"},
	{fieldIdx: 5, cnName: "部门ID", enName: "Department ID", fieldKey: "deptid"},
	{fieldIdx: 6, cnName: "岗位ID", enName: "Position ID", fieldKey: "postid"},
	{fieldIdx: 7, cnName: "角色ID", enName: "Role ID", fieldKey: "roleid"},
	{fieldIdx: 8, cnName: "密码", enName: "Password", fieldKey: "password"},
}

func buildUserImportColumnMap(headers []string) map[int]userImportColumnDef {
	byName := make(map[string]userImportColumnDef, len(userImportColumns)*3)
	for _, col := range userImportColumns {
		byName[strings.ToLower(col.cnName)] = col
		byName[col.fieldKey] = col
	}
	for _, col := range userImportColumns {
		enKey := strings.ToLower(col.enName)
		if _, exists := byName[enKey]; !exists {
			byName[enKey] = col
		}
	}

	mapping := make(map[int]userImportColumnDef, len(headers))
	matchedAny := false
	for idx, h := range headers {
		clean := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(h, string(excel.UTF8BOM))))
		if col, ok := byName[clean]; ok {
			mapping[idx] = col
			matchedAny = true
		}
	}
	if !matchedAny {
		for idx := range headers {
			if idx < len(userImportColumns) {
				mapping[idx] = userImportColumns[idx]
			}
		}
	}
	return mapping
}

func isCSVRowEmpty(cells []string) bool {
	for _, c := range cells {
		if strings.TrimSpace(c) != "" {
			return false
		}
	}
	return true
}

func classifyImportReadError(ctx context.Context, err error) error {
	var maxBytesErr *http.MaxBytesError
	if errors.Is(err, errImportFileTooLarge) || errors.As(err, &maxBytesErr) {
		return xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导入文件大小超出限制", "The import file exceeds the maximum allowed size")
	}
	if errors.Is(err, csv.ErrQuote) || errors.Is(err, csv.ErrFieldCount) || errors.Is(err, csv.ErrBareQuote) {
		return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "解析表格格式失败: %v", "Invalid CSV format: %v"), err))
	}
	var csvParseErr *csv.ParseError
	if errors.As(err, &csvParseErr) {
		return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "解析表格格式失败: %v", "Invalid CSV format: %v"), err))
	}
	return xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "读取导入文件失败", "Could not read the import file")
}

func formatImportRowErrorsSummary(ctx context.Context, errs []excel.RowError) string {
	if len(errs) == 0 {
		return ""
	}
	english := i18n.IsEnglish(ctx)
	parts := make([]string, 0, len(errs))
	for _, e := range errs {
		if english {
			parts = append(parts, fmt.Sprintf("Row %d: %s", e.Row, e.Message))
		} else {
			parts = append(parts, fmt.Sprintf("第 %d 行: %s", e.Row, e.Message))
		}
	}
	if english {
		return strings.Join(parts, "; ")
	}
	return strings.Join(parts, "；")
}

func parseUserImportCSV(ctx context.Context, r io.Reader, maxBytes int64) ([]validatedUserImportRow, []excel.RowError, error) {
	if r == nil {
		return nil, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导入输入流不能为空", "An import input stream is required")
	}

	br := bufio.NewReader(&maxBytesStreamReader{r: r, limit: maxBytes})
	bom, peekErr := br.Peek(len(excel.UTF8BOM))
	if peekErr != nil && !errors.Is(peekErr, io.EOF) {
		return nil, nil, classifyImportReadError(ctx, peekErr)
	}
	if len(bom) == len(excel.UTF8BOM) && bytes.Equal(bom, excel.UTF8BOM) {
		_, _ = br.Discard(len(excel.UTF8BOM))
	}

	cr := csv.NewReader(br)
	cr.FieldsPerRecord = -1
	cr.TrimLeadingSpace = true

	var headerRow []string
	for {
		row, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			return nil, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导入文件内容不能为空", "The import file is empty")
		}
		if readErr != nil {
			return nil, nil, classifyImportReadError(ctx, readErr)
		}
		if isCSVRowEmpty(row) {
			continue
		}
		headerRow = row
		break
	}

	colMap := buildUserImportColumnMap(headerRow)
	english := i18n.IsEnglish(ctx)
	var validRows []validatedUserImportRow
	var validationErrors []excel.RowError

	for {
		cells, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, nil, classifyImportReadError(ctx, readErr)
		}
		if isCSVRowEmpty(cells) {
			continue
		}
		lineNum, _ := cr.FieldPos(0)

		var item userImportRow
		var parseErr error
		for cellIdx, rawCell := range cells {
			col, ok := colMap[cellIdx]
			if !ok {
				continue
			}
			cellVal := strings.TrimSpace(rawCell)
			if cellVal == "" {
				continue
			}
			switch col.fieldIdx {
			case 0:
				item.Account = cellVal
			case 1:
				item.Name = cellVal
			case 2:
				item.RealName = cellVal
			case 3:
				item.Email = cellVal
			case 4:
				item.Phone = cellVal
			case 5:
				deptID, err := strconv.ParseInt(cellVal, 10, 64)
				if err != nil {
					colLabel := col.cnName
					if english {
						colLabel = col.enName
					}
					parseErr = fmt.Errorf(i18n.Text(ctx, "%s必须是整数", "%s must be an integer in the allowed range"), colLabel)
				} else {
					item.DeptID = snowflake.ID(deptID)
				}
			case 6:
				item.PostID = cellVal
			case 7:
				item.RoleID = cellVal
			case 8:
				item.Password = cellVal
			}
			if parseErr != nil {
				break
			}
		}

		if parseErr != nil {
			validationErrors = append(validationErrors, excel.RowError{Row: lineNum, Message: parseErr.Error()})
			validRows = nil
			continue
		}
		if valErr := validator.ValidateStruct(ctx, &item); valErr != nil {
			msg := valErr.Error()
			var codeErr *xerr.CodeError
			if errors.As(valErr, &codeErr) {
				msg = codeErr.GetMsg()
			}
			validationErrors = append(validationErrors, excel.RowError{Row: lineNum, Message: msg})
			validRows = nil
			continue
		}
		if len(validationErrors) == 0 {
			validRows = append(validRows, validatedUserImportRow{row: lineNum, item: item})
		}
	}

	if len(validationErrors) > 0 {
		return nil, validationErrors, nil
	}
	if len(validRows) == 0 {
		return nil, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导入表格不包含有效用户数据行", "The CSV file contains no valid user records")
	}
	return validRows, nil, nil
}

// handleImportUsers 代理批量导入系统用户表格（流式逐行校验，全部通过后以有界并发落库）。
func handleImportUsers(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if svcCtx.SystemClient == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, errSystemUnavailable))
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, userImportMaxFileSize)

		var reader io.Reader
		ct := strings.ToLower(r.Header.Get("Content-Type"))
		if strings.Contains(ct, "multipart/form-data") {
			mr, err := r.MultipartReader()
			if err != nil {
				var maxBytesErr *http.MaxBytesError
				if errors.As(err, &maxBytesErr) {
					response.ResultResponse(ctx, w, nil, classifyImportReadError(ctx, err))
					return
				}
				response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "解析上传表格表单失败", "Could not read the CSV upload form"))
				return
			}
			var file io.ReadCloser
			for {
				part, partErr := mr.NextPart()
				if errors.Is(partErr, io.EOF) {
					break
				}
				if partErr != nil {
					var maxBytesErr *http.MaxBytesError
					if errors.As(partErr, &maxBytesErr) {
						response.ResultResponse(ctx, w, nil, classifyImportReadError(ctx, partErr))
						return
					}
					response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "解析上传表格表单失败", "Could not read the CSV upload form"))
					return
				}
				if part.FormName() == "file" {
					file = part
					break
				}
				_ = part.Close()
			}
			if file == nil {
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

		validRows, validationErrors, err := parseUserImportCSV(ctx, reader, userImportMaxFileSize)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		if len(validationErrors) > 0 {
			response.ResultResponse(ctx, w, map[string]any{
				"imported": 0,
				"ids":      []snowflake.ID{},
				"errors":   validationErrors,
			}, xerr.NewCodeError(xerr.RequestParamError, formatImportRowErrorsSummary(ctx, validationErrors)))
			return
		}

		type userImportSaveResult struct {
			id  snowflake.ID
			err error
		}

		results := make([]userImportSaveResult, len(validRows))
		workerCount := userImportSaveConcurrency
		if len(validRows) < workerCount {
			workerCount = len(validRows)
		}

		var nextIdx atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workerCount)
		for i := 0; i < workerCount; i++ {
			go func() {
				defer wg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(validRows) {
						return
					}
					if ctxErr := ctx.Err(); ctxErr != nil {
						results[idx] = userImportSaveResult{err: ctxErr}
						continue
					}
					row := validRows[idx].item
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
						results[idx] = userImportSaveResult{err: saveErr}
						continue
					}
					results[idx] = userImportSaveResult{id: snowflake.ID(rpcResp.GetId())}
				}
			}()
		}
		wg.Wait()

		importedIDs := make([]snowflake.ID, 0, len(validRows))
		rowErrors := make([]excel.RowError, 0)
		var firstErr error
		for idx, res := range results {
			if res.err != nil {
				if firstErr == nil {
					firstErr = res.err
				}
				rowErrors = append(rowErrors, excel.RowError{
					Row:     validRows[idx].row,
					Message: i18n.Text(ctx, "用户保存失败", "Could not save the user"),
				})
				continue
			}
			importedIDs = append(importedIDs, res.id)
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

// getDeptTreeBeforeInvoke 规整部门名称查询条件。
func getDeptTreeBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.GetDeptTreeRequest) error {
	req.DeptName = strings.TrimSpace(req.DeptName)
	return nil
}

// listRolesBeforeInvoke 补齐角色列表默认分页并规整查询参数。
func listRolesBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListRolesRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.RoleName = strings.TrimSpace(req.RoleName)
	req.RoleAlias = strings.TrimSpace(req.RoleAlias)
	return nil
}

// toListRolesVO 将下游角色列表响应转换为兼容分页 VO。
func toListRolesVO(rpcResp *systemv1.ListRolesResponse) *response.IPage[*RoleInfoVO] {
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
}

// getRoleMenuIdsBeforeInvoke 校验角色 ID 必须为正整数。
func getRoleMenuIdsBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.GetRoleMenuIdsRequest) error {
	if req.GetRoleId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "角色ID格式错误")
	}
	return nil
}

// toRoleMenuKeysVO 将角色已授权菜单主键响应转换为兼容 VO。
func toRoleMenuKeysVO(rpcResp *systemv1.GetRoleMenuIdsResponse) *RoleMenuKeysVO {
	ids := make([]snowflake.ID, 0, len(rpcResp.GetMenuIds()))
	for _, id := range rpcResp.GetMenuIds() {
		if id > 0 {
			ids = append(ids, snowflake.ID(id))
		}
	}
	return &RoleMenuKeysVO{MenuIDs: ids}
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
		_ = svcCtx.InvalidateRBACCaches(ctx, resolveRBACCacheTenantID(ctx))
		response.ResultResponse(ctx, w, map[string]bool{"success": rpcResp.GetSuccess()}, nil)
	}
}

// handleGrantRoleDataScope 代理为角色分配行级数据权限类型与自定义部门集合（成功后通过 O(1) Epoch 失效租户权限缓存）。
func resolveRBACCacheTenantID(ctx context.Context) string {
	if claims := pkgmiddleware.FromClaims(ctx); claims != nil {
		if tid := strings.TrimSpace(claims.TenantID); tid != "" {
			return tid
		}
	}
	if tid, ok := tenant.ExplicitFromTenant(ctx); ok {
		return tid
	}
	return ""
}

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
			_ = svcCtx.InvalidateRBACCaches(ctx, resolveRBACCacheTenantID(ctx))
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

// listDictsBeforeInvoke 补齐字典分页与未传 parentId 时的 -1 默认值并校验 exact_code。
func listDictsBeforeInvoke(_ context.Context, r *http.Request, req *systemv1.ListDictsRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.Code = strings.TrimSpace(req.Code)
	req.DictValue = strings.TrimSpace(req.DictValue)
	if req.ExactCode && req.Code == "" {
		return xerr.NewCode(xerr.RequestParamError)
	}
	if strings.TrimSpace(r.URL.Query().Get("parentId")) == "" && strings.TrimSpace(r.URL.Query().Get("parent_id")) == "" {
		req.ParentId = -1
	}
	return nil
}

// toListDictsVO 将下游字典分页响应转换为兼容分页 VO。
func toListDictsVO(rpcResp *systemv1.ListDictsResponse) *response.IPage[*DictInfoVO] {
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
}

// listParamsBeforeInvoke 补齐动态参数分页并规整查询参数。
func listParamsBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListParamsRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.ParamName = strings.TrimSpace(req.ParamName)
	req.ParamKey = strings.TrimSpace(req.ParamKey)
	return nil
}

// toListParamsVO 将下游动态参数响应转换为兼容分页 VO。
func toListParamsVO(rpcResp *systemv1.ListParamsResponse) *response.IPage[*ParamInfoVO] {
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
}

// listPostsBeforeInvoke 补齐岗位分页并规整查询参数。
func listPostsBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListPostsRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.PostCode = strings.TrimSpace(req.PostCode)
	req.PostName = strings.TrimSpace(req.PostName)
	return nil
}

// toListPostsVO 将下游岗位列表响应转换为兼容分页 VO。
func toListPostsVO(rpcResp *systemv1.ListPostsResponse) *response.IPage[*PostInfoVO] {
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
}

// getRegionTreeBeforeInvoke 规整行政区划树查询参数。
func getRegionTreeBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.GetRegionTreeRequest) error {
	req.ParentCode = strings.TrimSpace(req.ParentCode)
	req.Name = strings.TrimSpace(req.Name)
	return nil
}

// listRegionsBeforeInvoke 规整行政区划列表查询参数。
func listRegionsBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListRegionsRequest) error {
	req.ParentCode = strings.TrimSpace(req.ParentCode)
	req.Code = strings.TrimSpace(req.Code)
	req.Name = strings.TrimSpace(req.Name)
	return nil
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

// listAuditLogsBeforeInvoke 补齐操作审计日志分页并规整查询参数。
func listAuditLogsBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListAuditLogsRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.ServiceName = strings.TrimSpace(req.ServiceName)
	req.Account = strings.TrimSpace(req.Account)
	req.Method = strings.TrimSpace(req.Method)
	req.Path = strings.TrimSpace(req.Path)
	req.TraceId = strings.TrimSpace(req.TraceId)
	req.StartTime = strings.TrimSpace(req.StartTime)
	req.EndTime = strings.TrimSpace(req.EndTime)
	return nil
}

// toListAuditLogsVO 将下游操作审计日志响应转换为兼容分页 VO。
func toListAuditLogsVO(rpcResp *systemv1.ListAuditLogsResponse) *response.IPage[*AuditLogInfoVO] {
	records := make([]*AuditLogInfoVO, 0, len(rpcResp.GetRecords()))
	for _, item := range rpcResp.GetRecords() {
		if item == nil {
			continue
		}
		records = append(records, toAuditLogInfoVO(item))
	}
	return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
}

// toAuditLogDetailVO 将下游 GetAuditLogResponse 转换为操作审计日志详情视图。
func toAuditLogDetailVO(rpcResp *systemv1.GetAuditLogResponse) *AuditLogInfoVO {
	if rpcResp.GetLog() == nil {
		return nil
	}
	return toAuditLogInfoVO(rpcResp.GetLog())
}

func toAuditLogInfoVO(item *systemv1.AuditLogInfo) *AuditLogInfoVO {
	return &AuditLogInfoVO{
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
	}
}

// listErrorLogsBeforeInvoke 补齐异常日志分页并规整查询参数。
func listErrorLogsBeforeInvoke(_ context.Context, _ *http.Request, req *systemv1.ListErrorLogsRequest) error {
	if req.Current == 0 {
		req.Current = 1
	}
	if req.Size == 0 {
		req.Size = 10
	}
	req.ServiceName = strings.TrimSpace(req.ServiceName)
	req.Account = strings.TrimSpace(req.Account)
	req.Method = strings.TrimSpace(req.Method)
	req.Path = strings.TrimSpace(req.Path)
	req.ErrorType = strings.TrimSpace(req.ErrorType)
	req.TraceId = strings.TrimSpace(req.TraceId)
	req.StartTime = strings.TrimSpace(req.StartTime)
	req.EndTime = strings.TrimSpace(req.EndTime)
	return nil
}

// toListErrorLogsVO 将下游系统全局异常日志响应转换为兼容分页 VO。
func toListErrorLogsVO(rpcResp *systemv1.ListErrorLogsResponse) *response.IPage[*ErrorLogInfoVO] {
	records := make([]*ErrorLogInfoVO, 0, len(rpcResp.GetRecords()))
	for _, item := range rpcResp.GetRecords() {
		if item == nil {
			continue
		}
		records = append(records, toErrorLogInfoVO(item))
	}
	return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
}

// toErrorLogDetailVO 将下游 GetErrorLogResponse 转换为系统全局异常日志详情视图。
func toErrorLogDetailVO(rpcResp *systemv1.GetErrorLogResponse) *ErrorLogInfoVO {
	if rpcResp.GetLog() == nil {
		return nil
	}
	return toErrorLogInfoVO(rpcResp.GetLog())
}

func toErrorLogInfoVO(item *systemv1.ErrorLogInfo) *ErrorLogInfoVO {
	return &ErrorLogInfoVO{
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
	}
}
