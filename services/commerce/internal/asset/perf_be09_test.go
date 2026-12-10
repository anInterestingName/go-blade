package asset

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type perfUserDirectoryClient struct {
	users []*systemv1.CommerceUser
	calls atomic.Int32
}

func (c *perfUserDirectoryClient) ListCommerceUsers(_ context.Context, req *systemv1.ListCommerceUsersRequest, _ ...grpc.CallOption) (*systemv1.ListCommerceUsersResponse, error) {
	c.calls.Add(1)
	filtered := make([]*systemv1.CommerceUser, 0, len(c.users))
	ownerSet := make(map[int64]struct{}, len(req.GetOwnerIds()))
	for _, oid := range req.GetOwnerIds() {
		ownerSet[oid] = struct{}{}
	}
	kw := strings.TrimSpace(strings.ToLower(req.GetKeyword()))
	for _, u := range c.users {
		if req.GetOwnerId() > 0 && u.GetId() != req.GetOwnerId() {
			continue
		}
		if len(ownerSet) > 0 {
			if _, ok := ownerSet[u.GetId()]; !ok {
				continue
			}
		}
		if kw != "" {
			if !strings.Contains(strings.ToLower(u.GetAccount()), kw) && !strings.Contains(strings.ToLower(u.GetName()), kw) {
				continue
			}
		}
		filtered = append(filtered, u)
	}
	const pageLimit = 400
	var out []*systemv1.CommerceUser
	for _, u := range filtered {
		if u.GetId() > req.GetAfterId() {
			out = append(out, u)
		}
	}
	if req.GetOwnerId() > 0 || len(ownerSet) > 0 || len(out) <= pageLimit {
		return &systemv1.ListCommerceUsersResponse{Users: out}, nil
	}
	page := out[:pageLimit]
	return &systemv1.ListCommerceUsersResponse{
		Users:       page,
		NextAfterId: page[len(page)-1].GetId(),
	}, nil
}

func openAssetPerfTestDB(t *testing.T) (*gorm.DB, *atomic.Int32) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	stmt := &gorm.Statement{DB: db}
	require.NoError(t, stmt.Parse(&model.AssetAccount{}))
	cols := make([]string, 0, len(stmt.Schema.Fields))
	for _, f := range stmt.Schema.Fields {
		decl := f.DBName + " " + strings.ReplaceAll(db.Dialector.DataTypeOf(f), "datetime(3)", "datetime")
		if f.PrimaryKey {
			decl += " PRIMARY KEY"
		}
		if f.NotNull {
			decl += " NOT NULL"
		}
		cols = append(cols, decl)
	}
	require.NoError(t, db.Exec("CREATE TABLE "+stmt.Schema.Table+" ("+strings.Join(cols, ",")+")").Error)
	require.NoError(t, db.Exec("CREATE UNIQUE INDEX uq_perf_asset_acc ON blade_commerce_asset_account (tenant_id, owner_id, asset_type)").Error)

	var queries atomic.Int32
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:perf_asset_q", func(*gorm.DB) {
		queries.Add(1)
	}))
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:perf_asset_c", func(*gorm.DB) {
		queries.Add(1)
	}))
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:perf_asset_u", func(*gorm.DB) {
		queries.Add(1)
	}))
	return db, &queries
}

// TestListUserAccounts_PerfBE09_VirtualFrozenDataScopeAndSQLBudget 验证 ListUserAccounts 在大样本下的 SQL 预算、虚拟 0 分账户、冻结账户及未落库/0版本实时部门过滤语义。
func TestListUserAccounts_PerfBE09_VirtualFrozenDataScopeAndSQLBudget(t *testing.T) {
	db, sqlCount := openAssetPerfTestDB(t)
	now := domain.Now()

	// 准备 1100 名用户：偶数部门=10，奇数部门=20。
	users := make([]*systemv1.CommerceUser, 0, 1100)
	for i := int64(1); i <= 1100; i++ {
		dept := int64(10)
		if i%2 == 1 {
			dept = 20
		}
		users = append(users, &systemv1.CommerceUser{
			Id:      1000 + i,
			DeptId:  dept,
			Account: fmt.Sprintf("u_%04d", i),
			Name:    fmt.Sprintf("用户%04d", i),
			Status:  1,
		})
	}
	dir := &perfUserDirectoryClient{users: users}

	adminAll := database.WithDataScope(
		jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 10, Category: jwt.TokenTypeAccess}),
		database.DataScope{Type: database.DataScopeAll},
	)
	writeCtx := database.WithSensitiveSQL(adminAll)

	// 写入 3 条真实账户：
	// - uid=1001（目录 dept=20）：已入账活跃账户 available=500, lock_version=2, owner_dept_id=20
	// - uid=1002（目录 dept=10）：未入账占位行 available=0, lock_version=0，但库里旧 owner_dept_id=20（应按实时目录 dept=10 过滤）
	// - uid=1003（目录 dept=20）：冻结账户 status=2, available=800, lock_version=3, owner_dept_id=20
	seedRows := []model.AssetAccount{
		{
			ID:            snowflake.NextID(),
			CreateTime:    now,
			UpdateTime:    now,
			Status:        model.AccountActive,
			TenantID:      "shop",
			OwnerID:       1001,
			OwnerDeptID:   20,
			AssetType:     model.AssetPoints,
			Available:     500,
			LockVersion:   2,
			StateRevision: 1,
		},
		{
			ID:            snowflake.NextID(),
			CreateTime:    now,
			UpdateTime:    now,
			Status:        model.AccountActive,
			TenantID:      "shop",
			OwnerID:       1002,
			OwnerDeptID:   20, // 与目录 dept=10 不一致，测试 lock_version=0 时走实时目录部门
			AssetType:     model.AssetPoints,
			Available:     0,
			LockVersion:   0,
			StateRevision: 1,
		},
		{
			ID:            snowflake.NextID(),
			CreateTime:    now,
			UpdateTime:    now,
			Status:        model.AccountFrozen,
			TenantID:      "shop",
			OwnerID:       1003,
			OwnerDeptID:   20,
			AssetType:     model.AssetPoints,
			Available:     800,
			LockVersion:   3,
			StateRevision: 1,
		},
	}
	for _, row := range seedRows {
		r := row
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Create(&r).Error)
	}

	svc := Service{DB: db, Tenant: "shop", Directory: UserDirectory{Client: dir}}

	// 1. DataScopeAll 第一页（Status=0 全部，1100 名用户；Status=1 仅活跃，1099 名用户，排除冻结账户 uid=1003）。
	sqlCount.Store(0)
	dir.calls.Store(0)
	pageAll, err := svc.ListUserAccounts(adminAll, &v1.AccountListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 1100, pageAll.Total)
	require.Len(t, pageAll.Records, 20)
	require.Equal(t, "1001", pageAll.Records[0].OwnerId)
	require.Equal(t, "500", pageAll.Records[0].Available)
	require.Equal(t, "1002", pageAll.Records[1].OwnerId)
	require.Equal(t, "0", pageAll.Records[1].Available)
	require.Equal(t, "1003", pageAll.Records[2].OwnerId)
	require.EqualValues(t, model.AccountFrozen, pageAll.Records[2].Status)
	require.Equal(t, "1004", pageAll.Records[3].OwnerId)
	require.Equal(t, "0", pageAll.Records[3].Available)
	require.EqualValues(t, 1, pageAll.Records[3].Status)
	require.LessOrEqual(t, sqlCount.Load(), int32(3), "DataScopeAll 分页应保持 O(1) SQL 查询预算")

	sqlCount.Store(0)
	pageActive, err := svc.ListUserAccounts(adminAll, &v1.AccountListRequest{Current: 1, Size: 20, Status: int32(model.AccountActive)})
	require.NoError(t, err)
	require.EqualValues(t, 1099, pageActive.Total)
	require.Equal(t, "1004", pageActive.Records[2].OwnerId)
	require.Equal(t, "0", pageActive.Records[2].Available)
	require.LessOrEqual(t, sqlCount.Load(), int32(3))

	// 2. 冻结态快路径 (Status=2)：不扫描 1100 名目录用户，只查冻结行 + 1 次 LookupByIDs。
	sqlCount.Store(0)
	dir.calls.Store(0)
	frozenPage, err := svc.ListUserAccounts(adminAll, &v1.AccountListRequest{Current: 1, Size: 20, Status: int32(model.AccountFrozen)})
	require.NoError(t, err)
	require.EqualValues(t, 1, frozenPage.Total)
	require.Len(t, frozenPage.Records, 1)
	require.Equal(t, "1003", frozenPage.Records[0].OwnerId)
	require.LessOrEqual(t, dir.calls.Load(), int32(2), "冻结快路径不应分页扫描全量用户目录")
	require.LessOrEqual(t, sqlCount.Load(), int32(3))

	// 3. 关键字搜索仅命中虚拟 0 分账户 u_0888（dept=10）与 u_0889（dept=20）。
	sqlCount.Store(0)
	kwRes, err := svc.ListUserAccounts(adminAll, &v1.AccountListRequest{Current: 1, Size: 20, Keyword: "u_0888"})
	require.NoError(t, err)
	require.EqualValues(t, 1, kwRes.Total)
	require.Equal(t, "1888", kwRes.Records[0].OwnerId)
	require.Equal(t, "0", kwRes.Records[0].Available)

	// 4. DataScopeDept（dept=10）：uid=1002 虽然库中 owner_dept_id=20，但 lock_version=0 必须按实时目录 dept=10 通过过滤；
	// 且 1100 名用户分批（每批 500）查询账户表应严格控制在 <= 5 条 SQL 内。
	deptCtx := database.WithDataScope(
		jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 2, DeptID: 10, Category: jwt.TokenTypeAccess}),
		database.DataScope{Type: database.DataScopeDept, DeptID: 10},
	)
	sqlCount.Store(0)
	deptRes, err := svc.ListUserAccounts(deptCtx, &v1.AccountListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 550, deptRes.Total) // 所有偶数用户 dept=10
	require.Equal(t, "1002", deptRes.Records[0].OwnerId)
	require.LessOrEqual(t, sqlCount.Load(), int32(5), "受限 DataScope 1100 用户应分批 IN 查询而非逐人查询")
}

// TestSyncUserAccounts_PerfBE09_SnapshotDiffAndFallback 验证 SyncUserAccounts 在空闲时零 SQL、部门变更即时增量同步以及过期全量兜底。
func TestSyncUserAccounts_PerfBE09_SnapshotDiffAndFallback(t *testing.T) {
	db, sqlCount := openAssetPerfTestDB(t)
	now := domain.Now()
	adminCtx := database.WithSensitiveSQL(jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 10, Category: jwt.TokenTypeAccess}))

	users := []*systemv1.CommerceUser{
		{Id: 2001, DeptId: 10, Account: "a1", Name: "甲", Status: 1},
		{Id: 2002, DeptId: 10, Account: "a2", Name: "乙", Status: 1},
	}
	require.NoError(t, db.WithContext(adminCtx).Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID:            snowflake.NextID(),
		CreateTime:    now,
		UpdateTime:    now,
		Status:        model.AccountActive,
		TenantID:      "shop",
		OwnerID:       2001,
		OwnerDeptID:   99,
		AssetType:     model.AssetPoints,
		Available:     0,
		LockVersion:   0,
		StateRevision: 1,
	}).Error)

	dir := &perfUserDirectoryClient{users: users}
	svc := Service{DB: db, Tenant: "shop", Directory: UserDirectory{Client: dir, BackgroundSync: true}}

	// 1. 首次同步将 2001 的 owner_dept_id 纠正为 10，并建立内存快照。
	require.NoError(t, svc.SyncUserAccounts(context.Background()))
	var gotDept int64
	require.NoError(t, db.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 2001).Select("owner_dept_id").Scan(&gotDept).Error)
	require.EqualValues(t, 10, gotDept)

	// 2. 无变更再次同步：0 SQL 查询与更新。
	sqlCount.Store(0)
	require.NoError(t, svc.SyncUserAccounts(context.Background()))
	require.EqualValues(t, 0, sqlCount.Load(), "目录未变化时增量同步应产生 0 条 SQL")

	// 3. 仅 2001 部门变更时，仅对变更分片执行 1 次 UPDATE（0 条额外冗余全量 SQL）。
	users[0].DeptId = 30
	sqlCount.Store(0)
	require.NoError(t, svc.SyncUserAccounts(context.Background()))
	require.LessOrEqual(t, sqlCount.Load(), int32(2))
	require.NoError(t, db.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 2001).Select("owner_dept_id").Scan(&gotDept).Error)
	require.EqualValues(t, 30, gotDept)

	// 4. 模拟兜底周期到期，且库中存在未记录在目录快路径修改的旧值时，全量兜底扫描能够修复。
	require.NoError(t, db.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 2001).Update("owner_dept_id", 77).Error)
	st := getUserSyncState(db, "shop")
	st.mu.Lock()
	st.lastFullSync = time.Now().Add(-fullSyncFallbackInterval - time.Minute)
	st.mu.Unlock()

	require.NoError(t, svc.SyncUserAccounts(context.Background()))
	require.NoError(t, db.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 2001).Select("owner_dept_id").Scan(&gotDept).Error)
	require.EqualValues(t, 30, gotDept)
}

type incrementalUserEntry struct {
	user        *systemv1.CommerceUser
	updatedAtMs int64
}

type incrementalUserDirectoryStub struct {
	mu           sync.Mutex
	entries      []incrementalUserEntry
	reqs         []*systemv1.ListCommerceUsersRequest
	serverTimeMs atomic.Int64
}

func (c *incrementalUserDirectoryStub) ListCommerceUsers(_ context.Context, req *systemv1.ListCommerceUsersRequest, _ ...grpc.CallOption) (*systemv1.ListCommerceUsersResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cloned, ok := proto.Clone(req).(*systemv1.ListCommerceUsersRequest); ok {
		c.reqs = append(c.reqs, cloned)
	}
	cutoff := req.GetUpdatedAfterUnixMs()
	var out []*systemv1.CommerceUser
	for _, entry := range c.entries {
		if entry.user.GetId() <= req.GetAfterId() {
			continue
		}
		if cutoff > 0 && entry.updatedAtMs < cutoff {
			continue
		}
		if cloned, ok := proto.Clone(entry.user).(*systemv1.CommerceUser); ok {
			out = append(out, cloned)
		}
	}
	return &systemv1.ListCommerceUsersResponse{
		Users:            out,
		ServerTimeUnixMs: c.serverTimeMs.Load(),
	}, nil
}

func (c *incrementalUserDirectoryStub) resetReqs() []*systemv1.ListCommerceUsersRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	prev := c.reqs
	c.reqs = nil
	return prev
}

// TestSyncUserAccounts_SharedRedisWatermarkAcrossReplicas 验证多副本通过 Redis 共享增量水位、冷 Pod 增量下推以及 30m 过期全量兜底。
func TestSyncUserAccounts_SharedRedisWatermarkAcrossReplicas(t *testing.T) {
	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})

	dbA, _ := openAssetPerfTestDB(t)
	dbB, _ := openAssetPerfTestDB(t)
	adminCtx := database.WithSensitiveSQL(jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 10, Category: jwt.TokenTypeAccess}))

	baseMs := time.Now().UTC().UnixMilli()
	oldUpdatedMs := baseMs - int64((2 * time.Minute).Milliseconds())
	stub := &incrementalUserDirectoryStub{
		entries: []incrementalUserEntry{
			{user: &systemv1.CommerceUser{Id: 3001, DeptId: 10, Account: "u3001", Name: "甲", Status: 1}, updatedAtMs: oldUpdatedMs},
			{user: &systemv1.CommerceUser{Id: 3002, DeptId: 20, Account: "u3002", Name: "乙", Status: 1}, updatedAtMs: oldUpdatedMs},
		},
	}
	stub.serverTimeMs.Store(baseMs)

	// 1. Pod A 首次全量同步并写入 Redis 共享水位。
	svcA := Service{DB: dbA, Tenant: "shop", Directory: UserDirectory{Client: stub, BackgroundSync: true}, Redis: rds}
	require.NoError(t, svcA.SyncUserAccounts(context.Background()))
	reqsA := stub.resetReqs()
	require.Len(t, reqsA, 1)
	require.EqualValues(t, 0, reqsA[0].GetUpdatedAfterUnixMs(), "Pod A 首次无水位应触发全量同步")

	wmKey, err := cache.FormatKey("commerce", "user_sync", "shop", "watermark")
	require.NoError(t, err)
	wmCache := getUserSyncWatermarkCache(rds)
	wm, hit, err := wmCache.Get(context.Background(), wmKey)
	require.NoError(t, err)
	require.True(t, hit)
	require.EqualValues(t, baseMs, wm.WatermarkMs)
	require.Greater(t, wm.LastFullSyncMs, int64(0))

	// 2. 模拟新变更：3001 变更部门至 40，新增 3003；3002 保持历史旧时间。
	// Pod B 持有全新 DB 句柄（本地状态为空），共用 miniredis 后应仅发 1 次带 UpdatedAfterUnixMs > 0 的增量 RPC。
	t1Ms := baseMs + 2000
	stub.mu.Lock()
	stub.entries[0].user.DeptId = 40
	stub.entries[0].updatedAtMs = t1Ms
	stub.entries = append(stub.entries, incrementalUserEntry{
		user:        &systemv1.CommerceUser{Id: 3003, DeptId: 50, Account: "u3003", Name: "丙", Status: 1},
		updatedAtMs: t1Ms,
	})
	stub.mu.Unlock()
	stub.serverTimeMs.Store(t1Ms)

	svcB := Service{DB: dbB, Tenant: "shop", Directory: UserDirectory{Client: stub, BackgroundSync: true}, Redis: rds}
	require.NoError(t, svcB.SyncUserAccounts(context.Background()))
	reqsB := stub.resetReqs()
	require.Len(t, reqsB, 1)
	require.Greater(t, reqsB[0].GetUpdatedAfterUnixMs(), int64(0), "Pod B 命中共享水位应下推增量 UpdatedAfterUnixMs")
	require.EqualValues(t, baseMs-userSyncOverlapWindow.Milliseconds(), reqsB[0].GetUpdatedAfterUnixMs())

	// 验证 Pod B 仅落库增量用户 3001(dept=40) 与 3003(dept=50)，未扫描历史未变更用户 3002。
	var dept3001, dept3003, count3002 int64
	require.NoError(t, dbB.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 3001).Select("owner_dept_id").Scan(&dept3001).Error)
	require.EqualValues(t, 40, dept3001)
	require.NoError(t, dbB.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 3003).Select("owner_dept_id").Scan(&dept3003).Error)
	require.EqualValues(t, 50, dept3003)
	require.NoError(t, dbB.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 3002).Count(&count3002).Error)
	require.Zero(t, count3002)

	// 验证共享水位已推进至 t1Ms，且 LastFullSyncMs 仍保留上次全量时间。
	wm2, hit2, err := wmCache.Get(context.Background(), wmKey)
	require.NoError(t, err)
	require.True(t, hit2)
	require.EqualValues(t, t1Ms, wm2.WatermarkMs)
	require.EqualValues(t, wm.LastFullSyncMs, wm2.LastFullSyncMs)

	// 3. 推进 Redis LastFullSyncMs 超出 30 分钟兜底间隔后，Pod B 自动回退 UpdatedAfterUnixMs == 0 全量同步。
	expiredFullMs := time.Now().UTC().Add(-fullSyncFallbackInterval - time.Minute).UnixMilli()
	require.NoError(t, wmCache.Set(context.Background(), wmKey, userSyncWatermark{
		WatermarkMs:    t1Ms,
		LastFullSyncMs: expiredFullMs,
	}, 0))
	t2Ms := time.Now().UTC().UnixMilli()
	stub.serverTimeMs.Store(t2Ms)

	require.NoError(t, svcB.SyncUserAccounts(context.Background()))
	reqsFallback := stub.resetReqs()
	require.Len(t, reqsFallback, 1)
	require.EqualValues(t, 0, reqsFallback[0].GetUpdatedAfterUnixMs(), "共享水位 LastFullSyncMs 过期后必须回退全量兜底")

	var dept3002 int64
	require.NoError(t, dbB.WithContext(adminCtx).Table("blade_commerce_asset_account").Where("owner_id = ?", 3002).Select("owner_dept_id").Scan(&dept3002).Error)
	require.EqualValues(t, 20, dept3002)
}
