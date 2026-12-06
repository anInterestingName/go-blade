// Package asset 通过 System 用户目录补齐并展示商城积分记录。
package asset

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/riverqueue/river"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// UserDirectoryClient 是商城所需的 System 用户目录契约。
type UserDirectoryClient interface {
	ListCommerceUsers(context.Context, *systemv1.ListCommerceUsersRequest, ...grpc.CallOption) (*systemv1.ListCommerceUsersResponse, error)
}

// UserDirectory 按经营租户读取最小用户资料，启用机器认证时还可后台同步。
type UserDirectory struct {
	// Client 读取 System 用户目录。
	Client UserDirectoryClient
	// BackgroundSync 显式启用使用机器身份的周期性目录同步。
	BackgroundSync bool
}

func (d UserDirectory) list(ctx context.Context, req *systemv1.ListCommerceUsersRequest) (*systemv1.ListCommerceUsersResponse, error) {
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	result, err := d.Client.ListCommerceUsers(call, req)
	if err != nil {
		switch status.Code(err) {
		case codes.Unauthenticated, codes.PermissionDenied:
			return nil, status.Error(status.Code(err), "用户目录无访问权限")
		default:
			return nil, status.Error(codes.Unavailable, "商城用户目录暂不可用")
		}
	}
	return result, nil
}

const userDirectoryBatchSize = 100

// LookupByIDs 按用户ID集合分批查询同租户用户摘要并映射返回。
func (d UserDirectory) LookupByIDs(ctx context.Context, ids []int64) (map[int64]*systemv1.CommerceUser, error) {
	out := make(map[int64]*systemv1.CommerceUser)
	if d.Client == nil || len(ids) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(ids))
	unique := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	for start := 0; start < len(unique); start += userDirectoryBatchSize {
		end := start + userDirectoryBatchSize
		if end > len(unique) {
			end = len(unique)
		}
		resp, err := d.list(ctx, &systemv1.ListCommerceUsersRequest{OwnerIds: unique[start:end]})
		if err != nil {
			return nil, err
		}
		for _, user := range resp.GetUsers() {
			if user != nil {
				out[user.GetId()] = user
			}
		}
	}
	return out, nil
}

// SearchByKeyword 按关键词分页读取匹配用户摘要，最多返回 limit 条。
func (d UserDirectory) SearchByKeyword(ctx context.Context, keyword string, limit int) ([]*systemv1.CommerceUser, error) {
	if d.Client == nil || strings.TrimSpace(keyword) == "" || limit <= 0 {
		return nil, nil
	}
	query := &systemv1.ListCommerceUsersRequest{Keyword: strings.TrimSpace(keyword)}
	var users []*systemv1.CommerceUser
	for {
		batch, err := d.list(ctx, query)
		if err != nil {
			return nil, err
		}
		for _, user := range batch.GetUsers() {
			if user != nil {
				users = append(users, user)
				if len(users) >= limit {
					return users, nil
				}
			}
		}
		if batch.GetNextAfterId() <= query.AfterId {
			return users, nil
		}
		query.AfterId = batch.GetNextAfterId()
	}
}

// CheckUnpostedAccount 对尚未记账的账户用当前用户部门实时授权。
// 返回的布尔值仅授权同一账户且仍未记账的状态。
func (a Service) CheckUnpostedAccount(ctx context.Context, id snowflake.ID) (bool, error) {
	if a.Directory.Client == nil || id == 0 {
		return false, nil
	}
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return false, err
	}
	var row model.AssetAccount
	if err := s.Live("asset_account").Select("owner_id").Where("id = ? AND lock_version = 0", id).Take(&row).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			return false, nil
		}
		return false, err
	}
	users, err := a.Directory.list(ctx, &systemv1.ListCommerceUsersRequest{OwnerId: row.OwnerID.Int64()})
	if err != nil {
		return false, err
	}
	for _, user := range users.GetUsers() {
		if user.GetId() == row.OwnerID.Int64() && domain.AllowsCreate(ctx, user.GetDeptId(), user.GetId()) {
			return true, nil
		}
	}
	return false, gorm.ErrRecordNotFound
}

// ListUserAccounts 从用户目录与积分表组合分页，并按记账前后的部门规则过滤。
func (a Service) ListUserAccounts(ctx context.Context, request *v1.AccountListRequest) (*v1.AccountList, error) {
	if a.Directory.Client == nil {
		return a.ListAccounts(ctx, request)
	}
	if request == nil || request.Status < 0 || request.Status > 2 || utf8.RuneCountInString(request.Keyword) > 254 {
		return nil, domain.Invalid()
	}
	page, size, err := domain.Page(request.Current, request.Size)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, a.DB, a.Tenant)
	if err != nil {
		return nil, err
	}
	owner, err := domain.OptionalID(request.OwnerId)
	if err != nil {
		return nil, err
	}
	query := &systemv1.ListCommerceUsersRequest{Keyword: strings.TrimSpace(request.Keyword)}
	if owner != nil {
		query.OwnerId = owner.Int64()
	}
	out := &v1.AccountList{Current: page, Size: size, Records: []*v1.Account{}}
	offset := int64(page-1) * int64(size)
	for {
		batch, err := a.Directory.list(ctx, query)
		if err != nil {
			return nil, err
		}
		owners := make([]int64, 0, len(batch.GetUsers()))
		for _, user := range batch.GetUsers() {
			owners = append(owners, user.GetId())
		}
		accounts := make(map[int64]model.AssetAccount, len(owners))
		if len(owners) != 0 {
			var rows []model.AssetAccount
			if err := s.Live("asset_account").Where("asset_type = ? AND owner_id IN ?", model.AssetPoints, owners).Find(&rows).Error; err != nil {
				return nil, err
			}
			for _, row := range rows {
				accounts[row.OwnerID.Int64()] = row
			}
		}
		for _, user := range batch.GetUsers() {
			row, exists := accounts[user.GetId()]
			dept := user.GetDeptId()
			if exists && row.LockVersion > 0 {
				dept = row.OwnerDeptID.Int64()
			}
			if !domain.AllowsCreate(ctx, dept, user.GetId()) {
				continue
			}
			if !exists {
				row = model.AssetAccount{OwnerID: snowflake.ID(user.GetId()), AssetType: model.AssetPoints, Status: model.AccountActive, StateRevision: 1}
			}
			if request.Status != 0 && int32(row.Status) != request.Status {
				continue
			}
			if out.Total >= offset && len(out.Records) < int(size) {
				view := accountVO(row)
				view.OwnerAccount, view.OwnerName, view.OwnerStatus = user.GetAccount(), user.GetName(), user.GetStatus()
				out.Records = append(out.Records, view)
			}
			out.Total++
		}
		if batch.GetNextAfterId() <= query.AfterId {
			return out, nil
		}
		query.AfterId = batch.GetNextAfterId()
	}
}

const (
	// UserAccountSyncRiverKind 是经营租户积分账户同步在 River（river_commerce）中的唯一作业 Kind。
	UserAccountSyncRiverKind = "commerce_user_account_sync"
	// UserAccountSyncTaskName 是经营租户积分账户同步在非 PostgreSQL 回退调度器中的任务名。
	UserAccountSyncTaskName = "commerce-user-account-sync"
	// DefaultUserAccountSyncInterval 是经营租户积分账户同步的默认周期（60 秒）。
	DefaultUserAccountSyncInterval = 60 * time.Second
	// UserAccountSyncTimeout 是单轮积分账户同步的默认执行超时预算。
	UserAccountSyncTimeout = 2 * time.Minute
)

// UserAccountSyncArgs 定义经营租户积分账户同步周期作业的 River 参数载荷。
type UserAccountSyncArgs struct{}

// Kind 返回经营租户积分账户同步作业在 River 中的唯一 Kind 标识。
func (UserAccountSyncArgs) Kind() string {
	return UserAccountSyncRiverKind
}

// SyncUserAccounts 幂等补齐一个经营租户的积分记录，包括启动前已有用户。
// 内部账户存在性预检自动启用 database.WithSkipTracing 空查询降噪，仅在存在真实新增或部门修正写入时保留完整 SQL 追踪。
func (a Service) SyncUserAccounts(ctx context.Context) error {
	if a.Directory.Client == nil || a.DB == nil || a.Tenant == "" {
		return nil
	}
	ctx = tenant.WithTenant(ctx, a.Tenant)
	query := &systemv1.ListCommerceUsersRequest{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := a.Directory.list(ctx, query)
		if err != nil {
			return err
		}
		if len(batch.GetUsers()) > 0 {
			rows := make([]model.AssetAccount, 0, len(batch.GetUsers()))
			for _, user := range batch.GetUsers() {
				rows = append(rows, model.AssetAccount{OwnerID: snowflake.ID(user.GetId()), OwnerDeptID: snowflake.ID(user.GetDeptId())})
			}
			if err := persistence.New(a.DB, a.Tenant).EnsureUserAccounts(ctx, rows); err != nil {
				return err
			}
		}
		if batch.GetNextAfterId() <= query.AfterId {
			return nil
		}
		query.AfterId = batch.GetNextAfterId()
	}
}

// UserAccountSyncReady 返回当前资产服务是否满足后台周期性用户账户同步的运行前提。
func (a Service) UserAccountSyncReady() bool {
	return a.Directory.Client != nil && a.Directory.BackgroundSync && a.DB != nil && a.Tenant != ""
}

// RegisterUserAccountSyncWorker 将纯 SyncUserAccounts 注册为 RiverRuntime 周期 Worker。
// 支持 RunOnStart=true、UniqueOpts 防重与任务超时控制；运行前提未就绪时返回 (false, nil)。
func (a Service) RegisterUserAccountSyncWorker(rt *job.RiverRuntime, interval time.Duration) (bool, error) {
	if rt == nil || !a.UserAccountSyncReady() {
		return false, nil
	}
	if interval <= 0 {
		interval = DefaultUserAccountSyncInterval
	}
	timeout := UserAccountSyncTimeout
	if interval < timeout && interval >= 5*time.Second {
		timeout = interval
	}
	uniquePeriod := interval
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}
	if err := job.AddRiverTask[UserAccountSyncArgs](rt, a.SyncUserAccounts, timeout); err != nil {
		return false, err
	}
	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return UserAccountSyncArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         UserAccountSyncRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}
