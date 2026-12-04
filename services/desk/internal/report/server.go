// Package report 实现租户目录、故障恢复、短效设计会话与受权HTML预览。
package report

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"

	reportv1 "github.com/go-blade/api/proto/report/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// Server 实现独立ReportService，首期托管于Desk进程。
type Server struct {
	reportv1.UnimplementedReportServiceServer
	// DB 报表域持久化连接。
	DB *gorm.DB
	// System 实时身份、权限和受控数据集RPC。
	System systemv1.SystemServiceClient
	// Engine 受控私有报表渲染适配。
	Engine Engine
	// Enabled 是否显式启用可选能力。
	Enabled bool
}

func (s *Server) actor(ctx context.Context, action string) (*jwt.BladeClaims, error) {
	c := jwt.FromClaims(ctx)
	if c == nil || c.UserID <= 0 || c.TenantID != tenant.FromTenant(ctx) {
		return nil, status.Error(codes.Unauthenticated, "缺少有效身份")
	}
	if !s.Enabled {
		return nil, status.Error(codes.FailedPrecondition, "报表功能未启用")
	}
	if s.DB == nil || s.System == nil {
		return nil, status.Error(codes.Unavailable, "报表目录依赖未配置")
	}
	actor, err := s.System.GetUser(ctx, &systemv1.GetUserRequest{UserId: c.UserID})
	if err != nil {
		return nil, err
	}
	if actor == nil || actor.User == nil || actor.User.TenantId != c.TenantID || actor.User.Status != 1 {
		return nil, status.Error(codes.PermissionDenied, "账号不可用")
	}
	allowed := slices.Contains(actor.Roles, "admin") || slices.Contains(actor.Roles, "administrator")
	for _, p := range actor.Permissions {
		if p == "report:"+action || p == "*" || p == "*:*:*" {
			allowed = true
		}
	}
	if !allowed {
		return nil, status.Error(codes.PermissionDenied, "缺少报表操作权限")
	}
	return c, nil
}
func info(row Record) *reportv1.ReportInfo {
	return &reportv1.ReportInfo{Id: row.ID.Int64(), Name: row.Name, Revision: row.Revision, State: row.State, OperationKey: row.OperationKey}
}
func (s *Server) record(ctx context.Context, id int64) (Record, error) {
	var row Record
	err := s.DB.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant.FromTenant(ctx), id).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return row, status.Error(codes.NotFound, "报表不存在")
	}
	if err != nil {
		return row, status.Error(codes.Unavailable, "报表目录不可用")
	}
	return row, nil
}

// ListReports 返回本租户真实目录和未完成操作状态，隐藏删除完成的墓碑。
func (s *Server) ListReports(ctx context.Context, req *reportv1.ListReportsRequest) (*reportv1.ListReportsResponse, error) {
	if _, err := s.actor(ctx, "view"); err != nil {
		return nil, err
	}
	if req == nil {
		req = &reportv1.ListReportsRequest{}
	}
	page, size := req.Current, req.Size
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 10
	}
	if size > 100 {
		size = 100
	}
	if page > 1000000 {
		return nil, status.Error(codes.InvalidArgument, "页码过大")
	}
	q := s.DB.WithContext(ctx).Model(&Record{}).Where("tenant_id = ? AND state <> ?", tenant.FromTenant(ctx), "deleted")
	if req.Name != "" {
		q = q.Where("name LIKE ?", "%"+req.Name+"%")
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "查询目录失败")
	}
	var rows []Record
	if err := q.Order("id desc").Limit(int(size)).Offset(int((page - 1) * size)).Find(&rows).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "查询目录失败")
	}
	out := &reportv1.ListReportsResponse{Total: total, Current: page, Size: size}
	for _, row := range rows {
		out.Records = append(out.Records, info(row))
	}
	return out, nil
}

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,80}$`)

// SaveReport 保存限定模板；先持久化意图，远端成功后再CAS推进目录版本。
func (s *Server) SaveReport(ctx context.Context, req *reportv1.SaveReportRequest) (*reportv1.ReportInfo, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "请求不能为空")
	}
	action := "design"
	if req.Id == 0 {
		action = "create"
	}
	c, err := s.actor(ctx, action)
	if err != nil {
		return nil, err
	}
	if s.Engine == nil {
		return nil, status.Error(codes.Unavailable, "报表引擎未配置")
	}
	if strings.TrimSpace(req.Name) == "" || len(req.Name) > 100 || !keyPattern.MatchString(req.OperationKey) {
		return nil, status.Error(codes.InvalidArgument, "名称或操作键无效")
	}
	if err = validateTemplate(req.Content); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.Id > 0 {
		session, err := s.loadSession(ctx, req.Session)
		if err != nil {
			return nil, err
		}
		if session.ReportID.Int64() != req.Id || session.Revision != req.Revision {
			return nil, status.Error(codes.Aborted, "设计会话与版本不匹配，请重新打开")
		}
	}
	var row Record
	if req.Id == 0 {
		err = s.DB.WithContext(ctx).Where("tenant_id = ? AND creation_key = ?", c.TenantID, req.OperationKey).First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			row = Record{ID: snowflake.NextID(), TenantID: c.TenantID, CreationKey: req.OperationKey, Name: req.Name, State: "new", OperationKey: req.OperationKey, OperationOwner: snowflake.ID(c.UserID), PendingName: req.Name, PendingContent: req.Content}
			err = s.DB.WithContext(ctx).Create(&row).Error
		}
	} else {
		row, err = s.record(ctx, req.Id)
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "保存目录意图失败，请保留操作键重试")
	}
	if row.OperationKey == req.OperationKey && row.OperationOwner.Int64() == c.UserID && row.State == "ready" && row.Revision == req.Revision+1 && row.Name == req.Name && row.Content == req.Content {
		return info(row), nil
	}
	if row.Revision != req.Revision || row.State == "deleted" || strings.HasPrefix(row.State, "delete_") {
		return nil, status.Error(codes.Aborted, "报表版本或状态已变化")
	}
	if row.State != "ready" && (row.OperationKey != req.OperationKey || row.PendingContent != req.Content || row.PendingName != req.Name || row.OperationOwner.Int64() != c.UserID) {
		return nil, status.Error(codes.Aborted, "存在未完成保存，请回读后使用原操作键恢复")
	}
	now := time.Now().Unix()
	lease := now + 30
	u := s.DB.WithContext(ctx).Model(&Record{}).Where("id = ? AND tenant_id = ? AND revision = ? AND state = ? AND operation_key = ? AND lease_until <= ?", row.ID, c.TenantID, row.Revision, row.State, row.OperationKey, now).Updates(map[string]any{"state": "sync_pending", "operation_key": req.OperationKey, "operation_owner": c.UserID, "pending_name": req.Name, "pending_content": req.Content, "lease_until": lease})
	if u.Error != nil || u.RowsAffected != 1 {
		return nil, status.Error(codes.Aborted, "保存正在执行，请保留原操作键稍后重试")
	}
	remoteCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = s.Engine.Put(remoteCtx, engineKey(row), req.Content)
	if err != nil {
		s.fail(ctx, row.ID, req.OperationKey, lease, "sync_failed")
		return nil, status.Error(codes.Unavailable, "引擎保存未确认，请回读原操作后重试")
	}
	u = s.DB.WithContext(ctx).Model(&Record{}).Where("id = ? AND tenant_id = ? AND operation_key = ? AND lease_until = ?", row.ID, c.TenantID, req.OperationKey, lease).Updates(map[string]any{"name": req.Name, "content": req.Content, "state": "ready", "revision": row.Revision + 1, "lease_until": 0, "pending_name": "", "pending_content": ""})
	if u.Error != nil || u.RowsAffected != 1 {
		return nil, status.Error(codes.Unavailable, "引擎已响应，本地待确认，请使用原操作键恢复")
	}
	row.Name = req.Name
	row.Content = req.Content
	row.Revision++
	row.State = "ready"
	row.OperationKey = req.OperationKey
	return info(row), nil
}
func (s *Server) fail(ctx context.Context, id snowflake.ID, key string, lease int64, state string) {
	recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = s.DB.WithContext(recovery).Model(&Record{}).Where("id = ? AND tenant_id = ? AND operation_key = ? AND lease_until = ?", id, tenant.FromTenant(ctx), key, lease).Updates(map[string]any{"state": state, "lease_until": 0}).Error
}

// RemoveReport 保留删除失败状态并允许同版本重试，重复删除不会触碰其他映射。
func (s *Server) RemoveReport(ctx context.Context, req *reportv1.RemoveReportRequest) (*reportv1.ReportInfo, error) {
	if _, err := s.actor(ctx, "delete"); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "请求不能为空")
	}
	if s.Engine == nil {
		return nil, status.Error(codes.Unavailable, "报表引擎未配置")
	}
	row, err := s.record(ctx, req.Id)
	if err != nil {
		return nil, err
	}
	if row.State == "deleted" {
		return info(row), nil
	}
	if row.Revision != req.Revision {
		return nil, status.Error(codes.Aborted, "报表版本已变化")
	}
	if !slices.Contains([]string{"ready", "sync_failed", "delete_failed", "delete_pending"}, row.State) {
		return nil, status.Error(codes.Aborted, "报表正在保存，请先完成原操作")
	}
	lease := time.Now().Unix() + 30
	u := s.DB.WithContext(ctx).Model(&Record{}).Where("id = ? AND tenant_id = ? AND revision = ? AND state = ? AND lease_until <= ?", row.ID, row.TenantID, row.Revision, row.State, time.Now().Unix()).Updates(map[string]any{"state": "delete_pending", "lease_until": lease})
	if u.Error != nil || u.RowsAffected != 1 {
		return nil, status.Error(codes.Aborted, "删除正在执行，请稍后回查")
	}
	remoteCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err = s.Engine.Delete(remoteCtx, engineKey(row)); err != nil {
		s.fail(ctx, row.ID, row.OperationKey, lease, "delete_failed")
		return nil, status.Error(codes.Unavailable, "引擎删除未完成，可回查并重试")
	}
	u = s.DB.WithContext(ctx).Model(&Record{}).Where("id = ? AND tenant_id = ? AND state = ? AND lease_until = ?", row.ID, row.TenantID, "delete_pending", lease).Updates(map[string]any{"state": "deleted", "lease_until": 0, "content": "", "pending_content": ""})
	if u.Error != nil || u.RowsAffected != 1 {
		return nil, status.Error(codes.Unavailable, "引擎已删除，本地待确认，可重试")
	}
	row.State = "deleted"
	return info(row), nil
}

func sessionDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
func (s *Server) loadSession(ctx context.Context, token string) (Session, error) {
	var session Session
	c := jwt.FromClaims(ctx)
	if c == nil || c.ID == "" || len(token) != 64 {
		return session, status.Error(codes.Unauthenticated, "设计会话无效，请重新打开")
	}
	err := s.DB.WithContext(ctx).Where("digest = ? AND tenant_id = ? AND user_id = ? AND token_id = ? AND expires_at > ?", sessionDigest(token), c.TenantID, c.UserID, c.ID, time.Now().Unix()).First(&session).Error
	if err != nil {
		return session, status.Error(codes.Unauthenticated, "设计会话过期或已失效，请重新打开")
	}
	return session, nil
}

// OpenDesignSession 将随机短效会话绑定当前用户、租户、Token、报表与版本。
func (s *Server) OpenDesignSession(ctx context.Context, req *reportv1.ReportRequest) (*reportv1.DesignSessionResponse, error) {
	c, err := s.actor(ctx, "design")
	if err != nil {
		return nil, err
	}
	if req == nil || c.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "缺少报表或令牌会话标识")
	}
	row, err := s.record(ctx, req.Id)
	if err != nil {
		return nil, err
	}
	if row.State == "deleted" || strings.HasPrefix(row.State, "delete_") {
		return nil, status.Error(codes.FailedPrecondition, "报表已删除或正在删除")
	}
	random := make([]byte, 32)
	if _, err = rand.Read(random); err != nil {
		return nil, status.Error(codes.Internal, "生成会话失败")
	}
	token := hex.EncodeToString(random)
	expires := time.Now().Add(10 * time.Minute)
	if c.ExpiresAt != nil && c.ExpiresAt.Time.Before(expires) {
		expires = c.ExpiresAt.Time
	}
	if err = s.DB.WithContext(ctx).Create(&Session{Digest: sessionDigest(token), TenantID: c.TenantID, UserID: snowflake.ID(c.UserID), ReportID: row.ID, Revision: row.Revision, TokenID: c.ID, ExpiresAt: expires.Unix()}).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "保存设计会话失败")
	}
	return designResponse(token, expires, row), nil
}
func designResponse(token string, expires time.Time, row Record) *reportv1.DesignSessionResponse {
	return &reportv1.DesignSessionResponse{Session: token, ExpiresAt: expires.UTC().Format(time.RFC3339), Report: info(row), Content: row.Content, PendingContent: row.PendingContent, PendingName: row.PendingName}
}

// ReadDesignSession 每次回读都重新检查角色权限与Token绑定，不接受匿名会话URL。
func (s *Server) ReadDesignSession(ctx context.Context, req *reportv1.DesignSessionRequest) (*reportv1.DesignSessionResponse, error) {
	if _, err := s.actor(ctx, "design"); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "会话不能为空")
	}
	session, err := s.loadSession(ctx, req.Session)
	if err != nil {
		return nil, err
	}
	row, err := s.record(ctx, session.ReportID.Int64())
	if err != nil {
		return nil, err
	}
	if row.State == "deleted" || strings.HasPrefix(row.State, "delete_") {
		return nil, status.Error(codes.FailedPrecondition, "报表不可编辑")
	}
	return designResponse(req.Session, time.Unix(session.ExpiresAt, 0), row), nil
}

// PreviewReport 按当前操作者重新从System获取受权数据，仅渲染ready版本。
func (s *Server) PreviewReport(ctx context.Context, req *reportv1.PreviewReportRequest) (*reportv1.PreviewReportResponse, error) {
	if _, err := s.actor(ctx, "preview"); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "请求不能为空")
	}
	if s.Engine == nil {
		return nil, status.Error(codes.Unavailable, "报表引擎未配置")
	}
	row, err := s.record(ctx, req.Id)
	if err != nil {
		return nil, err
	}
	if row.State != "ready" {
		return nil, status.Error(codes.FailedPrecondition, "报表存在未完成操作，暂不可预览")
	}
	data, err := s.System.GetDepartmentMonthlyReport(ctx, &systemv1.DepartmentMonthlyReportRequest{Month: req.Month})
	if err != nil {
		return nil, err
	}
	dataset := Dataset{Title: row.Name, Month: req.Month, Rows: []DataRow{}}
	for _, r := range data.Rows {
		dataset.Rows = append(dataset.Rows, DataRow{r.DeptName, r.TotalUsers, r.NewUsers, r.ActiveUsers})
	}
	remoteCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	html, err := s.Engine.Render(remoteCtx, engineKey(row), row.Content, dataset)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "报表引擎不可用，请稍后重试")
	}
	return &reportv1.PreviewReportResponse{Html: html, Revision: row.Revision}, nil
}
