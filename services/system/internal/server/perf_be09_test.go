package server

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type recordedPGQuery struct {
	sql  string
	args []any
}

type mockPGStub struct {
	mu      sync.Mutex
	queries []recordedPGQuery
	handler func(query string, args []any) (cols []string, rows [][]driver.Value)
}

func (m *mockPGStub) record(query string, args []driver.NamedValue) (cols []string, rows [][]driver.Value) {
	vals := make([]any, len(args))
	for i, a := range args {
		if valuer, ok := a.Value.(driver.Valuer); ok {
			if resolved, err := valuer.Value(); err == nil {
				vals[i] = resolved
				continue
			}
		}
		vals[i] = a.Value
	}
	m.mu.Lock()
	m.queries = append(m.queries, recordedPGQuery{sql: query, args: vals})
	fn := m.handler
	m.mu.Unlock()
	if fn != nil {
		return fn(query, vals)
	}
	return nil, nil
}

func (m *mockPGStub) recorded() []recordedPGQuery {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedPGQuery, len(m.queries))
	copy(out, m.queries)
	return out
}

type mockPGConnector struct {
	stub *mockPGStub
}

func (c *mockPGConnector) Connect(context.Context) (driver.Conn, error) {
	return &mockPGConn{stub: c.stub}, nil
}

func (c *mockPGConnector) Driver() driver.Driver { return mockPGDriver{} }

type mockPGDriver struct{}

func (mockPGDriver) Open(string) (driver.Conn, error) { return nil, nil }

type mockPGConn struct {
	stub *mockPGStub
}

func (c *mockPGConn) Prepare(string) (driver.Stmt, error) { return nil, nil }
func (c *mockPGConn) Close() error                        { return nil }
func (c *mockPGConn) Begin() (driver.Tx, error)           { return mockPGTx{}, nil }
func (c *mockPGConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return mockPGTx{}, nil
}
func (c *mockPGConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c *mockPGConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	cols, rows := c.stub.record(query, args)
	return &mockPGRows{cols: cols, rows: rows}, nil
}
func (c *mockPGConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.stub.record(query, args)
	return driver.RowsAffected(1), nil
}

type mockPGTx struct{}

func (mockPGTx) Commit() error   { return nil }
func (mockPGTx) Rollback() error { return nil }

type mockPGRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *mockPGRows) Columns() []string { return r.cols }
func (r *mockPGRows) Close() error      { return nil }
func (r *mockPGRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func openMockPostgresGorm(t *testing.T, stub *mockPGStub) *gorm.DB {
	t.Helper()
	sqlDB := sql.OpenDB(&mockPGConnector{stub: stub})
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{
		Conn:                 sqlDB,
		PreferSimpleProtocol: true,
	}), &gorm.Config{
		Logger:                 gormlogger.Discard,
		SkipDefaultTransaction: true,
	})
	require.NoError(t, err)
	require.Equal(t, database.DriverPostgres, db.Dialector.Name())
	return db
}

// TestPostgresRoleFilterPushdown_DeleteRolesAndNotificationRecipients 验证在 PostgreSQL 方言下：
// 1. DeleteRoles 使用 string_to_array(role_id, ',') && ?::text[] + LIMIT 1 下推查询而非全表加载用户；
// 2. ResolveNotificationRecipients 使用 string_to_array(role_id, ',') && ?::text[] 下推过滤；
// 3. SaveUser/SaveRole 写入路径规范化 CSV 空白，SQLite 回退分支保持正常。
func TestPostgresRoleFilterPushdown_DeleteRolesAndNotificationRecipients(t *testing.T) {
	t.Run("DeleteRoles_PostgresPushdown_Limit1", func(t *testing.T) {
		var returnBound bool
		stub := &mockPGStub{
			handler: func(query string, _ []any) ([]string, [][]driver.Value) {
				if strings.Contains(query, `FROM "blade_role"`) && strings.Contains(query, "count(") {
					return []string{"count"}, [][]driver.Value{{int64(0)}}
				}
				if strings.Contains(query, `FROM "blade_user"`) {
					if returnBound {
						return []string{"id"}, [][]driver.Value{{int64(888)}}
					}
					return []string{"id"}, nil
				}
				return nil, nil
			},
		}
		mr := miniredis.RunT(t)
		rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
		db := openMockPostgresGorm(t, stub)
		s := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})

		ctx := tenant.WithTenant(t.Context(), "100001")
		ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
			TenantID: "100001",
			UserID:   1,
			RoleID:   "10",
			RoleName: "administrator",
		})
		// 通过 GetOrLoadInScopeWithGeneration 注入 RBAC 缓存，避免走 DB 查询当前 actor。
		_, cacheErr := s.rbacActorCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "1", time.Minute, func(context.Context) (svc.RBACActorSnapshot, error) {
			return svc.RBACActorSnapshot{
				User:  &v1.UserInfo{Id: 1, TenantId: "100001", Status: 1, RoleId: "10"},
				Roles: []string{"administrator"},
			}, nil
		})
		require.NoError(t, cacheErr)

		returnBound = true
		_, err := s.DeleteRoles(ctx, &v1.DeleteRolesRequest{Ids: []int64{302, 301}})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.Contains(t, err.Error(), "角色已分配给用户")

		returnBound = false
		resp, err := s.DeleteRoles(ctx, &v1.DeleteRolesRequest{Ids: []int64{302, 301}})
		require.NoError(t, err)
		require.EqualValues(t, 1, resp.GetAffected())

		var userSQLs []recordedPGQuery
		for _, q := range stub.recorded() {
			if strings.Contains(q.sql, `FROM "blade_user"`) {
				userSQLs = append(userSQLs, q)
			}
		}
		require.Len(t, userSQLs, 2)
		for _, q := range userSQLs {
			require.Contains(t, q.sql, "string_to_array(role_id, ',') && $")
			require.Contains(t, q.sql, "::text[]")
			require.Contains(t, q.sql, "LIMIT $")
			require.Contains(t, q.args, "{301,302}")
			require.Contains(t, q.args, 1)
		}
	})

	t.Run("NotificationRecipients_PostgresPushdown", func(t *testing.T) {
		stub := &mockPGStub{
			handler: func(query string, _ []any) ([]string, [][]driver.Value) {
				switch {
				case strings.Contains(query, `FROM "blade_tenant"`):
					return []string{"id", "tenant_id", "status", "is_deleted"}, [][]driver.Value{{int64(1), "100001", int64(1), int64(0)}}
				case strings.Contains(query, `FROM "blade_role"`):
					return []string{"id", "tenant_id", "role_alias"}, [][]driver.Value{
						{int64(101), "100001", "administrator"},
						{int64(102), "100001", "ops"},
					}
				case strings.Contains(query, "blade_role_menu"):
					return []string{"role_id", "action"}, [][]driver.Value{{int64(102), "commerce:recharge:refund"}}
				case strings.Contains(query, `FROM "blade_user"`):
					return []string{"id", "tenant_id"}, [][]driver.Value{
						{int64(1010), "100001"},
						{int64(1020), "100001"},
					}
				default:
					return nil, nil
				}
			},
		}
		db := openMockPostgresGorm(t, stub)
		callerCtx := tenant.WithTenant(t.Context(), "100001")

		userIDs, err := resolveNotificationRecipientsTx(callerCtx, db, "100001", "commerce:recharge:refund")
		require.NoError(t, err)
		require.Equal(t, []int64{1010, 1020}, userIDs)

		var foundUserQuery *recordedPGQuery
		for _, q := range stub.recorded() {
			if strings.Contains(q.sql, `FROM "blade_user"`) {
				qCopy := q
				foundUserQuery = &qCopy
			}
		}
		require.NotNil(t, foundUserQuery)
		require.Contains(t, foundUserQuery.sql, "string_to_array(role_id, ',') && $")
		require.Contains(t, foundUserQuery.sql, "::text[]")
		require.Contains(t, foundUserQuery.args, "{101,102}")
	})

	t.Run("WritePathsNormalizeCSVWhitespace_And_SQLiteDeleteRolesFallback", func(t *testing.T) {
		s, db, staffCtx := securityServer(t)
		require.NoError(t, db.AutoMigrate(&model.Post{}))
		require.NoError(t, db.WithContext(staffCtx).Create(&model.Dept{ID: 100, DeptName: "研发"}).Error)
		require.NoError(t, db.WithContext(staffCtx).Create(&[]model.Post{
			{ID: 50, PostCode: "dev", PostName: "开发"},
			{ID: 60, PostCode: "qa", PostName: "测试"},
		}).Error)
		require.NoError(t, db.WithContext(staffCtx).Create(&model.Role{ID: 35, RoleName: "测试角色", RoleAlias: "qa", Status: 1}).Error)

		adminCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
			TenantID: "100001", UserID: 1, RoleID: "10", RoleName: "administrator",
		})
		s.svcCtx.Config.LegacyUserIdentity = true

		createdUser, err := s.SaveUser(adminCtx, &v1.SaveUserRequest{
			Account:  "csv_user",
			Name:     "CSV",
			Email:    "csv@example.test",
			DeptId:   100,
			PostId:   " 50 , 60 ",
			RoleId:   " 35 , 20 ",
			Password: "Password123!",
		})
		require.NoError(t, err)

		var savedUser model.User
		require.NoError(t, db.WithContext(adminCtx).First(&savedUser, createdUser.GetId()).Error)
		require.Equal(t, "20,35", savedUser.RoleID)
		require.Equal(t, "50,60", savedUser.PostID)

		createdRole, err := s.SaveRole(adminCtx, &v1.SaveRoleRequest{
			RoleName:         "自定义范围",
			RoleAlias:        "custom_scope",
			DataScopeType:    int32(database.DataScopeCustom),
			DataScopeDeptIds: " 100 , 200 ",
		})
		require.NoError(t, err)

		var savedRole model.Role
		require.NoError(t, db.WithContext(adminCtx).First(&savedRole, createdRole.GetId()).Error)
		require.Equal(t, "100,200", savedRole.DataScopeDeptIDs)

		// SQLite 回退分支：已绑定用户时拒绝删除，解除绑定后允许删除。
		_, err = s.DeleteRoles(adminCtx, &v1.DeleteRolesRequest{Ids: []int64{35}})
		require.Equal(t, codes.InvalidArgument, status.Code(err))

		_, err = s.SaveUser(adminCtx, &v1.SaveUserRequest{
			Id:      createdUser.GetId(),
			Account: "csv_user",
			Name:    "CSV",
			Email:   "csv@example.test",
			DeptId:  100,
			RoleId:  "20",
		})
		require.NoError(t, err)

		delResp, err := s.DeleteRoles(adminCtx, &v1.DeleteRolesRequest{Ids: []int64{35}})
		require.NoError(t, err)
		require.EqualValues(t, 1, delResp.GetAffected())
	})
}

// TestGetDepartmentMonthlyReport_SQLAggregationAnd5000Limit 验证：
// 1. 超过 5000 条可见用户时在聚合前直接返回 codes.ResourceExhausted（"可见数据超过首期报表5000行上限"）且不执行 GROUP BY；
// 2. 正常场景使用 SQL COUNT / GROUP BY 聚合各部门总数、当月新增与启用人数，不拉取全量用户行。
func TestGetDepartmentMonthlyReport_SQLAggregationAnd5000Limit(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.WithContext(ctx).Create(&model.Menu{ID: 9901, Name: "预览月报", Category: 2, Action: "report:preview"}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.RoleMenu{ID: 9902, RoleID: 20, MenuID: 9901}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Dept{
		{ID: 100, DeptName: "研发部"},
		{ID: 200, DeptName: "市场部"},
	}).Error)

	// 将测试用户改为 DataScopeAll 并预热 actor 缓存，以便独立观察报表 SQL。
	require.NoError(t, db.WithContext(ctx).Model(&model.Role{}).Where("id = 20").Update("data_scope_type", int(database.DataScopeAll)).Error)
	s.invalidateRBACActorScope(ctx, "100001")
	_, _, actorPrimeErr := s.currentActorWithScope(ctx)
	require.NoError(t, actorPrimeErr)

	priorTime := time.Date(2026, 10, 15, 0, 0, 0, 0, time.UTC)
	monthTime := time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)
	nextMonthTime := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	require.NoError(t, db.WithContext(database.WithSkipAudit(ctx)).Model(&model.User{}).Where("id IN ?", []int64{1, 2}).UpdateColumn("create_time", priorTime).Error)

	seed := []model.User{
		{ID: 10, Account: "u10", DeptID: 100, Status: 1, CreateTime: monthTime},
		{ID: 11, Account: "u11", DeptID: 100, Status: 2, CreateTime: monthTime},
		{ID: 12, Account: "u12", DeptID: 100, Status: 1, CreateTime: priorTime},
		{ID: 13, Account: "u13", DeptID: 200, Status: 1, CreateTime: monthTime},
		{ID: 14, Account: "u14", DeptID: 200, Status: 2, CreateTime: nextMonthTime}, // 下月新增，不计入 2026-11
		{ID: 15, Account: "u15", DeptID: 100, Status: 1, CreateTime: monthTime, IsDeleted: 1},
	}
	require.NoError(t, db.WithContext(ctx).Create(&seed).Error)

	var sqlLogs []string
	var mu sync.Mutex
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:capture_report_sql", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == (model.User{}).TableName() {
			rawSQL := tx.Statement.SQL.String()
			if strings.Contains(rawSQL, "create_time <") {
				mu.Lock()
				sqlLogs = append(sqlLogs, rawSQL)
				mu.Unlock()
			}
		}
	}))

	out, err := s.GetDepartmentMonthlyReport(ctx, &v1.DepartmentMonthlyReportRequest{Month: "2026-11"})
	require.NoError(t, err)
	// user 1 (dept 0, status 1, prior), user 2 (dept 100, status 1, prior) + seed 10,11,12,13
	require.Len(t, out.GetRows(), 3)
	require.Equal(t, int64(0), out.GetRows()[0].GetDeptId())
	require.Equal(t, "未分配部门", out.GetRows()[0].GetDeptName())
	require.EqualValues(t, 1, out.GetRows()[0].GetTotalUsers())
	require.EqualValues(t, 0, out.GetRows()[0].GetNewUsers())
	require.EqualValues(t, 1, out.GetRows()[0].GetActiveUsers())

	require.Equal(t, int64(100), out.GetRows()[1].GetDeptId())
	require.Equal(t, "研发部", out.GetRows()[1].GetDeptName())
	require.EqualValues(t, 4, out.GetRows()[1].GetTotalUsers())
	require.EqualValues(t, 2, out.GetRows()[1].GetNewUsers())
	require.EqualValues(t, 3, out.GetRows()[1].GetActiveUsers())

	require.Equal(t, int64(200), out.GetRows()[2].GetDeptId())
	require.Equal(t, "市场部", out.GetRows()[2].GetDeptName())
	require.EqualValues(t, 1, out.GetRows()[2].GetTotalUsers())
	require.EqualValues(t, 1, out.GetRows()[2].GetNewUsers())
	require.EqualValues(t, 1, out.GetRows()[2].GetActiveUsers())

	mu.Lock()
	require.Len(t, sqlLogs, 2)
	require.Contains(t, strings.ToUpper(sqlLogs[0]), "COUNT(")
	require.Contains(t, strings.ToUpper(sqlLogs[1]), "GROUP BY")
	require.NotContains(t, strings.ToUpper(sqlLogs[1]), "LIMIT 5001")
	sqlLogs = nil
	mu.Unlock()

	// 批量插入至总共 5001 名可见用户（当前已有 6 名可见用户 + 1 名已删除），需精确触发 ResourceExhausted
	bulk := make([]model.User, 0, 4995)
	for i := 0; i < 4995; i++ {
		bulk = append(bulk, model.User{
			ID:         snowflake.ID(200000 + i),
			Account:    fmt.Sprintf("bulk_%d", i),
			DeptID:     100,
			Status:     1,
			CreateTime: monthTime,
		})
	}
	silentDB := db.WithContext(ctx).Session(&gorm.Session{Logger: gormlogger.Discard, SkipHooks: true})
	require.NoError(t, silentDB.CreateInBatches(&bulk, 500).Error)

	mu.Lock()
	sqlLogs = nil
	mu.Unlock()

	_, err = s.GetDepartmentMonthlyReport(ctx, &v1.DepartmentMonthlyReportRequest{Month: "2026-11"})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Contains(t, err.Error(), "可见数据超过首期报表5000行上限")

	mu.Lock()
	require.Len(t, sqlLogs, 1, "超过 5000 行上限时应在 COUNT 后立即拒绝，不得继续执行 GROUP BY")
	require.Contains(t, strings.ToUpper(sqlLogs[0]), "COUNT(")
	mu.Unlock()
}

// TestRegionTreeCacheAndPagination 验证：
// 1. NewRegionTreeCache 配置参数（Service/Domain/Namespace/L1=5s/L2=30m/Neg=60s/MaxBytes=512KB，无 Redis 禁用 L1）；
// 2. GetRegionTree 写入 blade:system:region:{global}:e<s>:tree:all 与 sub:<parent>、L1+L2 命中、负缓存与 Name 搜索直查；
// 3. SaveRegion / DeleteRegions 调用 InvalidateScope("global") 递增 Epoch 实现跨副本失效；
// 4. ListRegions 支持分页并返回 Total，Current<=0 && Size<=0 保持全量兼容。
func TestRegionTreeCacheAndPagination(t *testing.T) {
	t.Run("RegionTree_L1_L2_Invalidation_And_NegativeCache", func(t *testing.T) {
		var sqlCount atomic.Int32
		db := openSystemCacheTestDB(t, "region_tree_cache.db", &sqlCount)
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.AutoMigrate(&model.Region{}))

		mr := miniredis.RunT(t)
		rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

		s1 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})
		s2 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})

		require.Equal(t, "system", s1.regionTreeCache.Service)
		require.Equal(t, "region", s1.regionTreeCache.Domain)
		require.Equal(t, 5*time.Second, s1.regionTreeCache.LocalL1TTL)
		require.False(t, s1.regionTreeCache.DisableLocalMemory)
		require.Equal(t, 30*time.Minute, s1.regionTreeCache.DefaultTTL)
		require.Equal(t, 60*time.Second, s1.regionTreeCache.NegativeTTL)
		require.Equal(t, 2*1024*1024, s1.regionTreeCache.MaxValueBytes)

		ctx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.Region{
			{Code: "310000", ParentCode: "00", Ancestors: "0,00", Name: "上海市", RegionLevel: 1, Sort: 1},
			{Code: "310100", ParentCode: "310000", Ancestors: "0,00,310000", Name: "市辖区", RegionLevel: 2, Sort: 1},
			{Code: "310101", ParentCode: "310100", Ancestors: "0,00,310000,310100", Name: "黄浦区", RegionLevel: 3, Sort: 1},
		}).Error)

		// 1. s1 冷读写入 L2 + L1，验证 Redis 键格式 blade:system:region:{global}:e<s>:tree:all
		sqlCount.Store(0)
		resp1, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, resp1.GetTree(), 1)
		require.Equal(t, "310000", resp1.GetTree()[0].GetCode())
		require.Len(t, resp1.GetTree()[0].GetChildren(), 1)
		require.Equal(t, "310101", resp1.GetTree()[0].GetChildren()[0].GetChildren()[0].GetCode())
		require.Equal(t, int32(1), sqlCount.Load())

		require.True(t, mr.Exists("blade:system:region:{global}:e0:tree:all"), "actual keys: %v", mr.Keys())

		// 2. s1 二次读取命中 L1（0 SQL）；s2 读取命中 L2（0 SQL）
		sqlCount.Store(0)
		resp1L1, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, resp1L1.GetTree(), 1)
		resp2, err := s2.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, resp2.GetTree(), 1)
		require.Zero(t, sqlCount.Load(), "L1 与 L2 缓存命中时必须 0 SQL")

		// 指定 parentCode 从已预热的 tree:all 派生并写入 sub:<parent> 缓存（0 次额外全表扫描）
		sqlCount.Store(0)
		subResp, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: "310000"})
		require.NoError(t, err)
		require.Len(t, subResp.GetTree(), 1)
		require.Equal(t, "310100", subResp.GetTree()[0].GetCode())
		require.Zero(t, sqlCount.Load(), "tree:all 已预热时派生子树不得额外扫描数据库")
		require.True(t, mr.Exists("blade:system:region:{global}:e0:sub:310000"))

		// 3. 负缓存命中（60s NegativeTTL，且 tree:all 已预热时不触发全表扫描）
		sqlCount.Store(0)
		negResp1, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: "999999"})
		require.NoError(t, err)
		require.Empty(t, negResp1.GetTree())
		require.Zero(t, sqlCount.Load())
		require.True(t, mr.Exists("blade:system:region:{global}:e0:sub:999999"))
		ttl := mr.TTL("blade:system:region:{global}:e0:sub:999999")
		require.Greater(t, ttl, 30*time.Second)
		require.LessOrEqual(t, ttl, 70*time.Second)

		sqlCount.Store(0)
		negResp2, err := s2.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: "999999"})
		require.NoError(t, err)
		require.Empty(t, negResp2.GetTree())
		require.Zero(t, sqlCount.Load(), "不存在父节点应命中负缓存")

		// 4. 修改返回的树节点切片不得污染 L1 缓存副本（Clone 保护）
		resp1.GetTree()[0].Name = "污染测试"
		cleanResp, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Equal(t, "上海市", cleanResp.GetTree()[0].GetName())

		// 5. SaveRegion 触发 InvalidateScope("global")，Epoch 推进，s1 本地 L1 与远端 L2 均立刻生效；
		//    未过期 L1 的其他副本会在 <=5s 后切到新 Epoch，新副本 s3 立即命中 e<epoch1> 的 L2 缓存。
		_, err = s1.SaveRegion(ctx, &v1.SaveRegionRequest{
			Code:        "320000",
			ParentCode:  "00",
			Name:        "江苏省",
			RegionLevel: 1,
			Sort:        2,
		})
		require.NoError(t, err)
		epoch1, err := mr.Get("blade:system:region:{global}:epoch")
		require.NoError(t, err)
		require.NotEmpty(t, epoch1)

		afterSaveS1, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, afterSaveS1.GetTree(), 2)
		require.True(t, mr.Exists(fmt.Sprintf("blade:system:region:{global}:e%s:tree:all", epoch1)))

		s3 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})
		sqlCount.Store(0)
		afterSaveS3, err := s3.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, afterSaveS3.GetTree(), 2)
		require.Zero(t, sqlCount.Load(), "s3 在 s1 回填新 Epoch 后应直接命中 L2 新代次缓存")

		// 6. DeleteRegions 触发 InvalidateScope("global")，Epoch 递增
		delResp, err := s1.DeleteRegions(ctx, &v1.DeleteRegionsRequest{Codes: []string{"320000"}})
		require.NoError(t, err)
		require.EqualValues(t, 1, delResp.GetAffected())
		epoch2, err := mr.Get("blade:system:region:{global}:epoch")
		require.NoError(t, err)
		require.NotEqual(t, epoch1, epoch2)

		afterDelS1, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, afterDelS1.GetTree(), 1)
		require.True(t, mr.Exists(fmt.Sprintf("blade:system:region:{global}:e%s:tree:all", epoch2)))

		// 7. 带 Name 关键词查询绕过整树缓存
		sqlCount.Store(0)
		searchResp, err := s1.GetRegionTree(ctx, &v1.GetRegionTreeRequest{Name: "黄浦"})
		require.NoError(t, err)
		require.Len(t, searchResp.GetTree(), 1)
		require.Equal(t, "310101", searchResp.GetTree()[0].GetCode())
		require.Equal(t, int32(1), sqlCount.Load())

		_ = cache.ErrNotFound
	})

	t.Run("RegionTree_OfflineNoRedis_DisablesL1", func(t *testing.T) {
		db := openSystemCacheTestDB(t, "region_offline.db", &atomic.Int32{})
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.AutoMigrate(&model.Region{}))

		s := NewSystemServer(&svc.ServiceContext{DB: db})
		require.Zero(t, s.regionTreeCache.LocalL1TTL)
		require.True(t, s.regionTreeCache.DisableLocalMemory)

		ctx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
		resp1, err := s.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Empty(t, resp1.GetTree())

		// 离线无 Redis 时直改 DB 必须立即反映到下一次 GetRegionTree
		require.NoError(t, db.WithContext(ctx).Create(&model.Region{
			Code: "110000", ParentCode: "00", Name: "北京市", RegionLevel: 1, Sort: 1,
		}).Error)
		resp2, err := s.GetRegionTree(ctx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, resp2.GetTree(), 1)
		require.Equal(t, "110000", resp2.GetTree()[0].GetCode())
	})

	t.Run("ListRegions_Pagination_And_FullListCompatibility", func(t *testing.T) {
		db := openSystemCacheTestDB(t, "region_list_page.db", &atomic.Int32{})
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.AutoMigrate(&model.Region{}))

		ctx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.Region{
			{Code: "110000", ParentCode: "00", Name: "北京市", RegionLevel: 1, Sort: 1},
			{Code: "120000", ParentCode: "00", Name: "天津市", RegionLevel: 1, Sort: 2},
			{Code: "310000", ParentCode: "00", Name: "上海市", RegionLevel: 1, Sort: 3},
			{Code: "320000", ParentCode: "00", Name: "江苏省", RegionLevel: 1, Sort: 4},
			{Code: "330000", ParentCode: "00", Name: "浙江省", RegionLevel: 1, Sort: 5},
			{Code: "330100", ParentCode: "330000", Name: "杭州市", RegionLevel: 2, Sort: 1},
		}).Error)

		s := NewSystemServer(&svc.ServiceContext{DB: db})

		// 1. Current<=0 && Size<=0 保持全量兼容并返回 Total
		fullResp, err := s.ListRegions(ctx, &v1.ListRegionsRequest{})
		require.NoError(t, err)
		require.EqualValues(t, 6, fullResp.GetTotal())
		require.Len(t, fullResp.GetRecords(), 6)

		// 2. 分页查询（parentCode="00", current=1..4, size=2）
		page1, err := s.ListRegions(ctx, &v1.ListRegionsRequest{ParentCode: "00", Current: 1, Size: 2})
		require.NoError(t, err)
		require.EqualValues(t, 5, page1.GetTotal())
		require.Len(t, page1.GetRecords(), 2)
		require.Equal(t, "110000", page1.GetRecords()[0].GetCode())
		require.Equal(t, "120000", page1.GetRecords()[1].GetCode())

		page3, err := s.ListRegions(ctx, &v1.ListRegionsRequest{ParentCode: "00", Current: 3, Size: 2})
		require.NoError(t, err)
		require.EqualValues(t, 5, page3.GetTotal())
		require.Len(t, page3.GetRecords(), 1)
		require.Equal(t, "330000", page3.GetRecords()[0].GetCode())

		page4, err := s.ListRegions(ctx, &v1.ListRegionsRequest{ParentCode: "00", Current: 4, Size: 2})
		require.NoError(t, err)
		require.EqualValues(t, 5, page4.GetTotal())
		require.Empty(t, page4.GetRecords())

		// 3. 仅指定 Size 或仅指定 Current 时走 normalizePage 默认补齐
		sizeOnly, err := s.ListRegions(ctx, &v1.ListRegionsRequest{Size: 3})
		require.NoError(t, err)
		require.EqualValues(t, 6, sizeOnly.GetTotal())
		require.Len(t, sizeOnly.GetRecords(), 3)
	})
}

func TestRegionTree_ParentCodeAll_NoDeadlockAndEmptyTree(t *testing.T) {
	keyAll, ok := regionTreeCacheKey("")
	require.True(t, ok)
	require.Equal(t, "tree:all", keyAll)
	keyParentAll, ok := regionTreeCacheKey("all")
	require.True(t, ok)
	require.Equal(t, "sub:all", keyParentAll)

	var sqlCount atomic.Int32
	db := openSystemCacheTestDB(t, "region_parent_all.db", &sqlCount)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Region{}))

	baseCtx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	require.NoError(t, db.WithContext(baseCtx).Create(&[]model.Region{
		{Code: "310000", ParentCode: "00", Ancestors: "0,00", Name: "上海市", RegionLevel: 1, Sort: 1},
		{Code: "310100", ParentCode: "310000", Ancestors: "0,00,310000", Name: "市辖区", RegionLevel: 2, Sort: 1},
		{Code: "310101", ParentCode: "310100", Ancestors: "0,00,310000,310100", Name: "黄浦区", RegionLevel: 3, Sort: 1},
	}).Error)

	t.Run("ColdCache_NoSelfDeadlock", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
		s := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})

		ctx, cancel := context.WithTimeout(baseCtx, 2*time.Second)
		defer cancel()

		resp, err := s.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: "all"})
		require.NoError(t, err)
		require.Empty(t, resp.GetTree())
		require.True(t, mr.Exists("blade:system:region:{global}:e0:tree:all"))
		require.True(t, mr.Exists("blade:system:region:{global}:e0:sub:all"))
	})

	t.Run("WarmCache_DoesNotReturnFullTree", func(t *testing.T) {
		mr := miniredis.RunT(t)
		rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
		s1 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})
		s2 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})

		// 先预热整棵树（tree:all）。
		fullResp, err := s1.GetRegionTree(baseCtx, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, fullResp.GetTree(), 1)
		require.True(t, mr.Exists("blade:system:region:{global}:e0:tree:all"))

		// 热 tree:all + 冷 sub:all：必须快速返回空树，绝不能误返全树或自死锁。
		sqlCount.Store(0)
		ctx1, cancel1 := context.WithTimeout(baseCtx, 2*time.Second)
		defer cancel1()
		subResp1, err := s2.GetRegionTree(ctx1, &v1.GetRegionTreeRequest{ParentCode: "all"})
		require.NoError(t, err)
		require.Empty(t, subResp1.GetTree())
		require.Zero(t, sqlCount.Load())
		require.True(t, mr.Exists("blade:system:region:{global}:e0:sub:all"))

		// 热 tree:all + 热 sub:all：再次查询仍返回空树，且全树查询不受影响。
		ctx2, cancel2 := context.WithTimeout(baseCtx, 2*time.Second)
		defer cancel2()
		subResp2, err := s1.GetRegionTree(ctx2, &v1.GetRegionTreeRequest{ParentCode: "all"})
		require.NoError(t, err)
		require.Empty(t, subResp2.GetTree())
		require.Zero(t, sqlCount.Load())

		fullAgain, err := s2.GetRegionTree(ctx2, &v1.GetRegionTreeRequest{})
		require.NoError(t, err)
		require.Len(t, fullAgain.GetTree(), 1)
		require.Equal(t, "310000", fullAgain.GetTree()[0].GetCode())
	})
}

func TestRegionTree_FindRegionSubtree_FallbackEquivalence(t *testing.T) {
	var sqlCount atomic.Int32
	db := openSystemCacheTestDB(t, "region_subtree_fallback.db", &sqlCount)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Region{}))

	ctx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Region{
		{Code: "00", ParentCode: "0", Ancestors: "0", Name: "中国", RegionLevel: 0, Sort: 1},
		{Code: "310000", ParentCode: "00", Ancestors: "0,00", Name: "上海市", RegionLevel: 1, Sort: 1},
		{Code: "310100", ParentCode: "310000", Ancestors: "0,00,310000", Name: "市辖区", RegionLevel: 2, Sort: 1},
		{Code: "310101", ParentCode: "310100", Ancestors: "0,00,310000,310100", Name: "黄浦区", RegionLevel: 3, Sort: 1},
		{Code: "990100", ParentCode: "990000", Ancestors: "0,990000", Name: "孤儿区划1", RegionLevel: 2, Sort: 1},
		{Code: "990200", ParentCode: "990000", Ancestors: "0,990000", Name: "孤儿区划2", RegionLevel: 2, Sort: 2},
	}).Error)

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	sCached := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})
	sNoRedis := NewSystemServer(&svc.ServiceContext{DB: db})
	sDirect := NewSystemServer(&svc.ServiceContext{DB: db})
	sDirect.regionTreeCache = nil

	var flattenCodes func(nodes []*v1.RegionInfo) []string
	flattenCodes = func(nodes []*v1.RegionInfo) []string {
		out := make([]string, 0, len(nodes))
		for _, n := range nodes {
			desc := fmt.Sprintf("%s(%s):[%s]", n.GetCode(), n.GetParentCode(), strings.Join(flattenCodes(n.GetChildren()), ","))
			out = append(out, desc)
		}
		return out
	}

	cases := []struct {
		parentCode string
		wantCodes  []string
	}{
		{parentCode: "0", wantCodes: []string{"00"}},
		{parentCode: "00", wantCodes: []string{"310000"}},
		{parentCode: "310000", wantCodes: []string{"310100"}},
		{parentCode: "310101", wantCodes: []string{}},
		{parentCode: "990000", wantCodes: []string{"990100", "990200"}},
		{parentCode: "missing", wantCodes: []string{}},
	}

	for _, tc := range cases {
		directResp, err := sDirect.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: tc.parentCode})
		require.NoError(t, err, "parentCode=%s", tc.parentCode)

		noRedisResp, err := sNoRedis.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: tc.parentCode})
		require.NoError(t, err, "parentCode=%s", tc.parentCode)

		cachedColdResp, err := sCached.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: tc.parentCode})
		require.NoError(t, err, "parentCode=%s", tc.parentCode)

		cachedWarmResp, err := sCached.GetRegionTree(ctx, &v1.GetRegionTreeRequest{ParentCode: tc.parentCode})
		require.NoError(t, err, "parentCode=%s", tc.parentCode)

		expected := flattenCodes(directResp.GetTree())
		require.Equal(t, expected, flattenCodes(noRedisResp.GetTree()), "no-Redis path mismatch for parentCode=%s", tc.parentCode)
		require.Equal(t, expected, flattenCodes(cachedColdResp.GetTree()), "cold-Redis path mismatch for parentCode=%s", tc.parentCode)
		require.Equal(t, expected, flattenCodes(cachedWarmResp.GetTree()), "warm-Redis path mismatch for parentCode=%s", tc.parentCode)

		gotTopCodes := make([]string, 0, len(cachedWarmResp.GetTree()))
		for _, n := range cachedWarmResp.GetTree() {
			gotTopCodes = append(gotTopCodes, n.GetCode())
		}
		require.Equal(t, tc.wantCodes, gotTopCodes, "parentCode=%s", tc.parentCode)
	}

	// 验证叶子节点命中 node.Code == parentFilter 时即使 0 子节点也不走 ParentCode 兜底。
	syntheticTree := []*v1.RegionInfo{
		{
			Code:       "leaf",
			ParentCode: "00",
			Children:   nil,
		},
		{
			Code:       "orphan_referencing_leaf",
			ParentCode: "leaf",
		},
	}
	require.Empty(t, findRegionSubtree(syntheticTree, "leaf"), "命中叶子节点时不得继续走 ParentCode 兜底")
	orphanMatches := findRegionSubtree(syntheticTree, "00")
	require.Len(t, orphanMatches, 1)
	require.Equal(t, "leaf", orphanMatches[0].GetCode())
}
