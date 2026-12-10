// Package asset 通过 System 用户目录补齐并展示商城积分记录。
package asset

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"weak"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/riverqueue/river"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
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

const (
	accountQueryBatchSize       = 500
	fullSyncFallbackInterval    = 30 * time.Minute
	userSyncOverlapWindow       = 5 * time.Second
	userSyncStateTTL            = 24 * time.Hour
	maxLocalSyncSnapshotEntries = 50000
)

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
	keyword := strings.TrimSpace(request.Keyword)
	out := &v1.AccountList{Current: page, Size: size, Records: []*v1.Account{}}
	offset := int64(page-1) * int64(size)

	// 1. 精确 OwnerID 或 DataScopeSelf 快路径：单次目录查询 + 单次账户查询。
	scope, hasScope := database.FromDataScope(ctx)
	if owner != nil || (hasScope && scope.Type == database.DataScopeSelf) {
		targetOwner := s.Actor.UserID
		if owner != nil {
			targetOwner = owner.Int64()
		}
		batch, err := a.Directory.list(ctx, &systemv1.ListCommerceUsersRequest{
			OwnerId: targetOwner,
			Keyword: keyword,
		})
		if err != nil {
			return nil, err
		}
		var matchedUser *systemv1.CommerceUser
		for _, user := range batch.GetUsers() {
			if user != nil && user.GetId() == targetOwner {
				matchedUser = user
				break
			}
		}
		if matchedUser == nil {
			return out, nil
		}
		accounts, err := loadAssetAccountsByOwners(s, []int64{targetOwner})
		if err != nil {
			return nil, err
		}
		appendMatchedUserAccount(ctx, out, matchedUser, accounts, request.Status, offset, size)
		return out, nil
	}

	// 2. 冻结状态快路径：虚拟 0 积分账户恒为启用态，仅需查询已落库冻结账户并批量反查目录。
	if request.Status == int32(model.AccountFrozen) {
		return a.listFrozenUserAccounts(ctx, s, keyword, page, size, offset)
	}

	// 3. DataScopeAll 快路径：无需在目录遍历中逐批查库，仅对当前页目标记录查库一次。
	if hasScope && scope.Type == database.DataScopeAll {
		return a.listAllScopeUserAccounts(ctx, s, keyword, request.Status, out, offset, size)
	}

	// 4. 受限 DataScope 路径：批量缓冲 500 用户再查一次资产表，保留未记账账户实时部门过滤。
	query := &systemv1.ListCommerceUsersRequest{Keyword: keyword}
	buffered := make([]*systemv1.CommerceUser, 0, accountQueryBatchSize)
	flushBuffer := func() error {
		if len(buffered) == 0 {
			return nil
		}
		owners := make([]int64, 0, len(buffered))
		for _, user := range buffered {
			owners = append(owners, user.GetId())
		}
		accounts, loadErr := loadAssetAccountsByOwners(s, owners)
		if loadErr != nil {
			return loadErr
		}
		for _, user := range buffered {
			appendMatchedUserAccount(ctx, out, user, accounts, request.Status, offset, size)
		}
		buffered = buffered[:0]
		return nil
	}

	for {
		batch, err := a.Directory.list(ctx, query)
		if err != nil {
			return nil, err
		}
		for _, user := range batch.GetUsers() {
			if user != nil {
				buffered = append(buffered, user)
			}
		}
		if len(buffered) >= accountQueryBatchSize {
			if err := flushBuffer(); err != nil {
				return nil, err
			}
		}
		if batch.GetNextAfterId() <= query.AfterId {
			if err := flushBuffer(); err != nil {
				return nil, err
			}
			return out, nil
		}
		query.AfterId = batch.GetNextAfterId()
	}
}

func loadAssetAccountsByOwners(s *domain.Session, owners []int64) (map[int64]model.AssetAccount, error) {
	accounts := make(map[int64]model.AssetAccount, len(owners))
	if len(owners) == 0 {
		return accounts, nil
	}
	var rows []model.AssetAccount
	if err := s.Live("asset_account").Where("asset_type = ? AND owner_id IN ?", model.AssetPoints, owners).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		accounts[row.OwnerID.Int64()] = row
	}
	return accounts, nil
}

func appendMatchedUserAccount(
	ctx context.Context,
	out *v1.AccountList,
	user *systemv1.CommerceUser,
	accounts map[int64]model.AssetAccount,
	statusFilter int32,
	offset int64,
	size int32,
) {
	row, exists := accounts[user.GetId()]
	dept := user.GetDeptId()
	if exists && row.LockVersion > 0 {
		dept = row.OwnerDeptID.Int64()
	}
	if !domain.AllowsCreate(ctx, dept, user.GetId()) {
		return
	}
	if !exists {
		row = model.AssetAccount{OwnerID: snowflake.ID(user.GetId()), AssetType: model.AssetPoints, Status: model.AccountActive, StateRevision: 1}
	}
	if statusFilter != 0 && int32(row.Status) != statusFilter {
		return
	}
	if out.Total >= offset && len(out.Records) < int(size) {
		view := accountVO(row)
		view.OwnerAccount, view.OwnerName, view.OwnerStatus = user.GetAccount(), user.GetName(), user.GetStatus()
		out.Records = append(out.Records, view)
	}
	out.Total++
}

func (a Service) listFrozenUserAccounts(ctx context.Context, s *domain.Session, keyword string, page, size int32, offset int64) (*v1.AccountList, error) {
	out := &v1.AccountList{Current: page, Size: size, Records: []*v1.Account{}}
	var frozenRows []model.AssetAccount
	if err := s.Live("asset_account").
		Where("asset_type = ? AND status = ?", model.AssetPoints, model.AccountFrozen).
		Order("owner_id ASC").
		Find(&frozenRows).Error; err != nil {
		return nil, err
	}
	if len(frozenRows) == 0 {
		return out, nil
	}
	ownerIDs := make([]int64, 0, len(frozenRows))
	for _, row := range frozenRows {
		if row.OwnerID > 0 {
			ownerIDs = append(ownerIDs, row.OwnerID.Int64())
		}
	}
	usersByID := make(map[int64]*systemv1.CommerceUser, len(ownerIDs))
	for start := 0; start < len(ownerIDs); start += userDirectoryBatchSize {
		end := min(start+userDirectoryBatchSize, len(ownerIDs))
		batch, err := a.Directory.list(ctx, &systemv1.ListCommerceUsersRequest{
			OwnerIds: ownerIDs[start:end],
			Keyword:  keyword,
		})
		if err != nil {
			return nil, err
		}
		for _, user := range batch.GetUsers() {
			if user != nil {
				usersByID[user.GetId()] = user
			}
		}
	}
	for _, row := range frozenRows {
		user, ok := usersByID[row.OwnerID.Int64()]
		if !ok {
			continue
		}
		dept := user.GetDeptId()
		if row.LockVersion > 0 {
			dept = row.OwnerDeptID.Int64()
		}
		if !domain.AllowsCreate(ctx, dept, user.GetId()) {
			continue
		}
		if out.Total >= offset && len(out.Records) < int(size) {
			view := accountVO(row)
			view.OwnerAccount, view.OwnerName, view.OwnerStatus = user.GetAccount(), user.GetName(), user.GetStatus()
			out.Records = append(out.Records, view)
		}
		out.Total++
	}
	return out, nil
}

func (a Service) listAllScopeUserAccounts(
	ctx context.Context,
	s *domain.Session,
	keyword string,
	statusFilter int32,
	out *v1.AccountList,
	offset int64,
	size int32,
) (*v1.AccountList, error) {
	var frozenSet map[int64]struct{}
	if statusFilter == int32(model.AccountActive) {
		var frozenIDs []int64
		if err := s.Live("asset_account").
			Where("asset_type = ? AND status = ?", model.AssetPoints, model.AccountFrozen).
			Pluck("owner_id", &frozenIDs).Error; err != nil {
			return nil, err
		}
		if len(frozenIDs) > 0 {
			frozenSet = make(map[int64]struct{}, len(frozenIDs))
			for _, id := range frozenIDs {
				frozenSet[id] = struct{}{}
			}
		}
	}
	query := &systemv1.ListCommerceUsersRequest{Keyword: keyword}
	pageUsers := make([]*systemv1.CommerceUser, 0, size)
	for {
		batch, err := a.Directory.list(ctx, query)
		if err != nil {
			return nil, err
		}
		for _, user := range batch.GetUsers() {
			if user == nil {
				continue
			}
			if frozenSet != nil {
				if _, frozen := frozenSet[user.GetId()]; frozen {
					continue
				}
			}
			if out.Total >= offset && len(pageUsers) < int(size) {
				pageUsers = append(pageUsers, user)
			}
			out.Total++
		}
		if batch.GetNextAfterId() <= query.AfterId {
			break
		}
		query.AfterId = batch.GetNextAfterId()
	}
	if len(pageUsers) == 0 {
		return out, nil
	}
	pageOwnerIDs := make([]int64, 0, len(pageUsers))
	for _, user := range pageUsers {
		pageOwnerIDs = append(pageOwnerIDs, user.GetId())
	}
	accounts, err := loadAssetAccountsByOwners(s, pageOwnerIDs)
	if err != nil {
		return nil, err
	}
	for _, user := range pageUsers {
		row, exists := accounts[user.GetId()]
		if !exists {
			row = model.AssetAccount{OwnerID: snowflake.ID(user.GetId()), AssetType: model.AssetPoints, Status: model.AccountActive, StateRevision: 1}
		}
		view := accountVO(row)
		view.OwnerAccount, view.OwnerName, view.OwnerStatus = user.GetAccount(), user.GetName(), user.GetStatus()
		out.Records = append(out.Records, view)
	}
	return out, nil
}

type userSyncWatermark struct {
	WatermarkMs    int64 `json:"watermark_ms"`
	LastFullSyncMs int64 `json:"last_full_sync_ms"`
}

type userSyncStateKey struct {
	db     weak.Pointer[gorm.DB]
	tenant string
}

type userSyncState struct {
	mu           sync.Mutex
	lastFullSync time.Time
	watermarkMs  int64
	users        map[int64]int64
}

var (
	directoryLogger         = logger.Component("commerce.asset.directory")
	userSyncRegistryMu      sync.Mutex
	userSyncRegistry        = make(map[userSyncStateKey]*userSyncState)
	userSyncWatermarkCaches sync.Map // map[*zeroredis.Redis]*cache.Cache[userSyncWatermark]
)

func getUserSyncWatermarkCache(rds *zeroredis.Redis) *cache.Cache[userSyncWatermark] {
	if rds == nil {
		return nil
	}
	if cached, ok := userSyncWatermarkCaches.Load(rds); ok {
		return cached.(*cache.Cache[userSyncWatermark])
	}
	created := cache.NewCache[userSyncWatermark](cache.Options{
		Service:            "commerce",
		Domain:             "user_sync",
		Namespace:          "commerce:user_sync",
		DefaultTTL:         userSyncStateTTL,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             rds,
	})
	actual, _ := userSyncWatermarkCaches.LoadOrStore(rds, created)
	return actual.(*cache.Cache[userSyncWatermark])
}

func getUserSyncState(db *gorm.DB, tenantID string) *userSyncState {
	key := userSyncStateKey{db: weak.Make(db), tenant: tenantID}
	userSyncRegistryMu.Lock()
	defer userSyncRegistryMu.Unlock()
	for k := range userSyncRegistry {
		if k.db.Value() == nil {
			delete(userSyncRegistry, k)
		}
	}
	st, ok := userSyncRegistry[key]
	if !ok {
		st = &userSyncState{users: make(map[int64]int64)}
		userSyncRegistry[key] = st
	}
	return st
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
// 增量周期内仅对比用户目录新增与部门变更写入数据库（无变更零事务/零查询），并按低频全量兜底对齐；
// 内部账户存在性预检自动启用 database.WithSkipTracing 空查询降噪，仅在存在真实新增或部门修正写入时保留完整 SQL 追踪。
func (a Service) SyncUserAccounts(ctx context.Context) error {
	if a.Directory.Client == nil || a.DB == nil || a.Tenant == "" {
		return nil
	}
	ctx = tenant.WithTenant(ctx, a.Tenant)
	state := getUserSyncState(a.DB, a.Tenant)
	state.mu.Lock()
	defer state.mu.Unlock()

	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	var lastFullSyncMs int64
	if !state.lastFullSync.IsZero() {
		lastFullSyncMs = state.lastFullSync.UnixMilli()
	}
	watermarkMs := state.watermarkMs

	var wmCache *cache.Cache[userSyncWatermark]
	var wmKey string
	if a.Redis != nil {
		if k, keyErr := cache.FormatKey("commerce", "user_sync", a.Tenant, "watermark"); keyErr == nil {
			wmCache = getUserSyncWatermarkCache(a.Redis)
			wmKey = k
			if wm, hit, rErr := wmCache.Get(ctx, wmKey); rErr != nil {
				directoryLogger.Warn(ctx, "commerce user sync watermark load failed",
					logger.Event("commerce.user_sync.watermark.load_failed"),
					logger.String("tenant_id", a.Tenant),
					logger.Err(rErr),
				)
			} else if hit && wm.LastFullSyncMs > 0 {
				watermarkMs = wm.WatermarkMs
				lastFullSyncMs = wm.LastFullSyncMs
			}
		} else {
			directoryLogger.Warn(ctx, "commerce user sync watermark key format failed",
				logger.Event("commerce.user_sync.watermark.key_invalid"),
				logger.String("tenant_id", a.Tenant),
				logger.Err(keyErr),
			)
		}
	}

	needFull := lastFullSyncMs <= 0 || watermarkMs <= 0 || nowMs-lastFullSyncMs >= fullSyncFallbackInterval.Milliseconds()

	query := &systemv1.ListCommerceUsersRequest{}
	if !needFull {
		cutoff := watermarkMs - userSyncOverlapWindow.Milliseconds()
		if cutoff < 1 {
			cutoff = 1
		}
		query.UpdatedAfterUnixMs = cutoff
	}

	var nextSnapshot map[int64]int64
	if needFull {
		capHint := len(state.users)
		if capHint > maxLocalSyncSnapshotEntries {
			capHint = maxLocalSyncSnapshotEntries
		}
		nextSnapshot = make(map[int64]int64, capHint)
	}
	var pending []model.AssetAccount
	store := persistence.New(a.DB, a.Tenant)

	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := store.EnsureUserAccounts(ctx, pending); err != nil {
			return err
		}
		for _, row := range pending {
			uid := row.OwnerID.Int64()
			deptID := row.OwnerDeptID.Int64()
			if _, exists := state.users[uid]; exists || len(state.users) < maxLocalSyncSnapshotEntries {
				state.users[uid] = deptID
			}
		}
		pending = pending[:0]
		return nil
	}

	capturedWatermark := false
	var nextWatermarkMs int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := a.Directory.list(ctx, query)
		if err != nil {
			return err
		}
		if !capturedWatermark {
			capturedWatermark = true
			if srvMs := batch.GetServerTimeUnixMs(); srvMs > 0 {
				nextWatermarkMs = srvMs
			} else {
				nextWatermarkMs = nowMs
			}
		}
		for _, user := range batch.GetUsers() {
			if user == nil || user.GetId() <= 0 {
				continue
			}
			uid := user.GetId()
			deptID := user.GetDeptId()
			if needFull {
				if _, exists := nextSnapshot[uid]; exists || len(nextSnapshot) < maxLocalSyncSnapshotEntries {
					nextSnapshot[uid] = deptID
				}
				pending = append(pending, model.AssetAccount{OwnerID: snowflake.ID(uid), OwnerDeptID: snowflake.ID(deptID)})
			} else if prevDept, seen := state.users[uid]; !seen || prevDept != deptID {
				pending = append(pending, model.AssetAccount{OwnerID: snowflake.ID(uid), OwnerDeptID: snowflake.ID(deptID)})
			}
			if len(pending) >= accountQueryBatchSize {
				if err := flushPending(); err != nil {
					return err
				}
			}
		}
		if batch.GetNextAfterId() <= query.AfterId {
			break
		}
		query.AfterId = batch.GetNextAfterId()
	}
	if err := flushPending(); err != nil {
		return err
	}
	if nextWatermarkMs <= 0 {
		nextWatermarkMs = nowMs
	}
	if needFull {
		state.users = nextSnapshot
		state.lastFullSync = now
		lastFullSyncMs = nowMs
	}
	state.watermarkMs = nextWatermarkMs

	if wmCache != nil && wmKey != "" {
		wm := userSyncWatermark{
			WatermarkMs:    nextWatermarkMs,
			LastFullSyncMs: lastFullSyncMs,
		}
		if wErr := wmCache.Set(ctx, wmKey, wm, 0); wErr != nil {
			directoryLogger.Warn(ctx, "commerce user sync watermark persist failed",
				logger.Event("commerce.user_sync.watermark.persist_failed"),
				logger.String("tenant_id", a.Tenant),
				logger.Err(wErr),
			)
		}
	}
	return nil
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
