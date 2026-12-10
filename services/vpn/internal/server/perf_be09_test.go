package server

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type sqliteCatalogPlan struct {
	ID                 snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	Code               string
	Tier               int32
	PublishedVersionID *snowflake.ID
	DraftVersionID     *snowflake.ID
	DefaultPanelID     *snowflake.ID
	Revision           int64
	TenantID           string
	CreateUser         snowflake.ID
	CreateDept         snowflake.ID
	CreateTime         time.Time
	UpdateUser         snowflake.ID
	UpdateTime         time.Time
	Status             int16
	IsDeleted          int16
}

func (sqliteCatalogPlan) TableName() string { return "blade_vpn_plan" }

type sqlTraceStats struct {
	mu      sync.Mutex
	txCount int
	queries []string
}

func (s *sqlTraceStats) recordTx() {
	s.mu.Lock()
	s.txCount++
	s.mu.Unlock()
}

func (s *sqlTraceStats) recordQuery(q string) {
	s.mu.Lock()
	s.queries = append(s.queries, q)
	s.mu.Unlock()
}

func (s *sqlTraceStats) reset() {
	s.mu.Lock()
	s.txCount = 0
	s.queries = nil
	s.mu.Unlock()
}

func (s *sqlTraceStats) snapshot() (int, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := make([]string, len(s.queries))
	copy(copied, s.queries)
	return s.txCount, copied
}

type traceSQLiteConnector struct {
	drv   driver.Driver
	dsn   string
	stats *sqlTraceStats
}

func (c traceSQLiteConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return traceSQLiteConn{Conn: conn, stats: c.stats}, nil
}

func (c traceSQLiteConnector) Driver() driver.Driver { return c.drv }

type traceSQLiteConn struct {
	driver.Conn
	stats *sqlTraceStats
}

func translatePGToSQLite(query string) string {
	if strings.Contains(query, "pg_advisory_xact_lock") {
		return "SELECT 1"
	}
	query = strings.ReplaceAll(query, `COLLATE "C"`, "")
	query = strings.ReplaceAll(query, "GREATEST(expires_at, service_expires_at)", "MAX(expires_at, service_expires_at)")
	return query
}

func (c traceSQLiteConn) Prepare(query string) (driver.Stmt, error) {
	cleaned := translatePGToSQLite(query)
	c.stats.recordQuery(cleaned)
	return c.Conn.Prepare(cleaned)
}

func (c traceSQLiteConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	cleaned := translatePGToSQLite(query)
	c.stats.recordQuery(cleaned)
	if pc, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext(ctx, cleaned)
	}
	return c.Conn.Prepare(cleaned)
}

func (c traceSQLiteConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.stats.recordTx()
	if bt, ok := c.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return c.Conn.Begin() //nolint:staticcheck
}

func openPerfSQLiteDB(t *testing.T, name string) (*gorm.DB, *sqlTraceStats) {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), name)
	probe, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{Logger: gormlogger.Discard})
	require.NoError(t, err)
	probeSQL, err := probe.DB()
	require.NoError(t, err)
	drv := probeSQL.Driver()
	_ = probeSQL.Close()

	stats := &sqlTraceStats{}
	wrappedSQL := sql.OpenDB(traceSQLiteConnector{drv: drv, dsn: dsn, stats: stats})
	wrappedSQL.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = wrappedSQL.Close() })

	db, err := gorm.Open(sqlite.Dialector{Conn: wrappedSQL}, &gorm.Config{Logger: gormlogger.Discard})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(
		&sqliteCatalogPlan{},
		&catalogVersion{},
		&panelRow{},
		&panelPlanBinding{},
		&accountBinding{},
		&accountOperation{},
		&subscription{},
	))
	return db, stats
}

type perfBuyerLookup struct {
	calls atomic.Int32
	users map[int64]*systemv1.UserInfo
}

func (b *perfBuyerLookup) GetUser(_ context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	b.calls.Add(1)
	u, ok := b.users[req.GetUserId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "user not found")
	}
	return &systemv1.GetUserResponse{User: u}, nil
}

type perfSettingsReader struct {
	calls   atomic.Int32
	enabled bool
}

func (r *perfSettingsReader) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	r.calls.Add(1)
	return settings.BoolResult{Value: r.enabled}, nil
}

func (r *perfSettingsReader) GetServiceBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	r.calls.Add(1)
	return settings.BoolResult{Value: r.enabled}, nil
}

type perfPanelMock struct {
	mu           sync.Mutex
	accounts     map[string]marzban.AccountSnapshot
	accountCalls atomic.Int32
	batchCalls   atomic.Int32
	inFlight     atomic.Int32
	maxInFlight  atomic.Int32
	batchDelay   time.Duration
	onBatch      func(names []string)
}

func (p *perfPanelMock) Version(context.Context) (string, error) { return "0.8.4", nil }

func (p *perfPanelMock) Account(_ context.Context, username string) (marzban.AccountSnapshot, error) {
	p.accountCalls.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	snap, ok := p.accounts[username]
	if !ok {
		return marzban.AccountSnapshot{}, marzban.ErrNotFound
	}
	return snap, nil
}

func (p *perfPanelMock) Accounts(ctx context.Context, names []string) (map[string]marzban.AccountSnapshot, error) {
	p.batchCalls.Add(1)
	cur := p.inFlight.Add(1)
	for {
		prev := p.maxInFlight.Load()
		if cur <= prev || p.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer p.inFlight.Add(-1)

	if p.onBatch != nil {
		p.onBatch(names)
	}
	if p.batchDelay > 0 {
		select {
		case <-time.After(p.batchDelay):
		case <-ctx.Done():
			return nil, marzban.ErrUnavailable
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]marzban.AccountSnapshot, len(names))
	for _, name := range names {
		if snap, ok := p.accounts[name]; ok {
			out[name] = snap
		}
	}
	return out, nil
}

func (p *perfPanelMock) SearchUsernames(context.Context, string, int32) ([]string, *int32, error) {
	return nil, nil, marzban.ErrUnavailable
}

func (p *perfPanelMock) AccountUsage(context.Context, string, string) (int64, error) {
	return 0, marzban.ErrUnavailable
}

type perfAccessAll struct{}

func (perfAccessAll) ResolveBusinessAccess(_ context.Context, req *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	return &systemv1.ResolveBusinessAccessResponse{
		Allowed: true, AllData: true, UserId: 7, DeptId: 9,
	}, nil
}

func perfUserContext(tenantID string, userID int64) context.Context {
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), tenantID), &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   userID,
	})
	return metadata.NewIncomingContext(ctx, metadata.Pairs(
		rpc.MetadataTenantID, tenantID,
		rpc.MetadataUserID, fmt.Sprintf("%d", userID),
	))
}

// TestPreviewPurchaseBatchSingleGetUserAndSingleTx 验证 10 个校验项只触发 1 次 GetUser、1 次只读事务且与单项 PreviewPurchase 语义完全一致。
func TestPreviewPurchaseBatchSingleGetUserAndSingleTx(t *testing.T) {
	db, stats := openPerfSQLiteDB(t, "preview_batch.db")
	now := time.Now().UTC().Truncate(time.Second)
	const tid = "shop"
	const buyerID = int64(2001)
	const createdAt = "2026-11-20T01:02:03Z"
	ctx := tenant.WithTenant(context.Background(), tid)

	var panelAccountCalls atomic.Int32
	panelUpstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			claims, _ := json.Marshal(map[string]any{"sub": "hk-fixture", "access": "admin", "exp": 0})
			_ = json.NewEncoder(w).Encode(map[string]string{
				"access_token": "eyJhbGciOiJIUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(claims) + ".sig",
				"token_type":   "bearer",
			})
		case "/api/user/buyer_acct":
			panelAccountCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"username":              "buyer_acct",
				"status":                "active",
				"used_traffic":          350,
				"lifetime_used_traffic": 350,
				"data_limit":            1000,
				"expire":                1900000000,
				"created_at":            "2026-11-20T01:02:03",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer panelUpstream.Close()

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	keyFile := filepath.Join(dir, "keys.json")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: panelUpstream.Certificate().Raw}), 0600))
	rawKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	require.NoError(t, os.WriteFile(keyFile, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, rawKey)), 0600))

	srv := New(nil, nil, db)
	require.NoError(t, srv.EnablePanelStore(config.PanelStoreConfig{
		AllowedOrigins: []string{panelUpstream.URL},
		KeyFile:        keyFile,
		CAFile:         caFile,
		Timeout:        time.Second,
	}, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()

	sealedUser, err := srv.panels.keys.seal(101, "username", "hk-fixture")
	require.NoError(t, err)
	sealedPass, err := srv.panels.keys.seal(101, "password", "hk-secret")
	require.NoError(t, err)

	// 准备两个面板：hk（买家当前账户所在面板）和 sg（用于测试 account_panel_mismatch 与 default_panel_required）。
	require.NoError(t, db.WithContext(ctx).Create(&panelRow{
		ID: 101, PanelKey: "hk", Name: "HK", Origin: panelUpstream.URL,
		AdminUsername: sealedUser, AdminPassword: sealedPass,
		CreateProtocol: "vless", Status: 1, Revision: 1, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&panelRow{
		ID: 102, PanelKey: "sg", Name: "SG", Origin: panelUpstream.URL,
		AdminUsername: sealedUser, AdminPassword: sealedPass,
		CreateProtocol: "trojan", Status: 1, Revision: 1, CreateTime: now, UpdateTime: now,
	}).Error)

	// 准备套餐：当前套餐(tier=10)、升级套餐(tier=20)、降级套餐(tier=5)、草稿未发布套餐、仅绑定sg面板套餐。
	pub := now.Add(-time.Hour)
	v1ID, v2ID := snowflake.ID(201), snowflake.ID(202)
	vUpID, vDownID := snowflake.ID(203), snowflake.ID(204)
	vDraftID, vSGID := snowflake.ID(205), snowflake.ID(206)
	vUp2ID := snowflake.ID(207)

	require.NoError(t, db.WithContext(ctx).Create(&sqliteCatalogPlan{
		ID: 301, Code: "basic", Tier: 10, PublishedVersionID: &v1ID, Revision: 1,
		TenantID: tid, Status: planPublished, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&sqliteCatalogPlan{
		ID: 302, Code: "pro", Tier: 20, PublishedVersionID: &vUpID, Revision: 1,
		TenantID: tid, Status: planPublished, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&sqliteCatalogPlan{
		ID: 303, Code: "lite", Tier: 5, PublishedVersionID: &vDownID, Revision: 1,
		TenantID: tid, Status: planPublished, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&sqliteCatalogPlan{
		ID: 304, Code: "draft_only", Tier: 15, DraftVersionID: &vDraftID, Revision: 1,
		TenantID: tid, Status: planDraft, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&sqliteCatalogPlan{
		ID: 305, Code: "sg_only", Tier: 12, PublishedVersionID: &vSGID, Revision: 1,
		TenantID: tid, Status: planPublished, CreateTime: now, UpdateTime: now,
	}).Error)

	versions := []catalogVersion{
		{ID: v1ID, PlanID: 301, VersionNo: 1, Name: "Basic V1", DurationDays: 30, QuotaBytes: 1000, Tier: 10, PublishedAt: &pub, TenantID: tid, CreateTime: now, UpdateTime: now},
		{ID: v2ID, PlanID: 301, VersionNo: 2, Name: "Basic V2", DurationDays: 60, QuotaBytes: 2000, Tier: 10, PublishedAt: &pub, TenantID: tid, CreateTime: now, UpdateTime: now},
		{ID: vUpID, PlanID: 302, VersionNo: 1, Name: "Pro V1", DurationDays: 30, QuotaBytes: 5000, Tier: 20, PublishedAt: &pub, TenantID: tid, CreateTime: now, UpdateTime: now},
		{ID: vDownID, PlanID: 303, VersionNo: 1, Name: "Lite V1", DurationDays: 30, QuotaBytes: 500, Tier: 5, PublishedAt: &pub, TenantID: tid, CreateTime: now, UpdateTime: now},
		{ID: vDraftID, PlanID: 304, VersionNo: 1, Name: "Draft V1", DurationDays: 30, QuotaBytes: 1000, Tier: 15, PublishedAt: nil, TenantID: tid, CreateTime: now, UpdateTime: now},
		{ID: vSGID, PlanID: 305, VersionNo: 1, Name: "SG V1", DurationDays: 30, QuotaBytes: 1000, Tier: 12, PublishedAt: &pub, TenantID: tid, CreateTime: now, UpdateTime: now},
		{ID: vUp2ID, PlanID: 302, VersionNo: 2, Name: "Pro V2", DurationDays: 90, QuotaBytes: 8000, Tier: 20, PublishedAt: &pub, TenantID: tid, CreateTime: now, UpdateTime: now},
	}
	for _, v := range versions {
		require.NoError(t, db.WithContext(ctx).Create(&v).Error)
	}

	bindings := []panelPlanBinding{
		{PanelID: 101, PlanID: 301, TenantID: tid, Status: bindingEnabled, CreateTime: now, UpdateTime: now},
		{PanelID: 101, PlanID: 302, TenantID: tid, Status: bindingEnabled, CreateTime: now, UpdateTime: now},
		{PanelID: 101, PlanID: 303, TenantID: tid, Status: bindingEnabled, CreateTime: now, UpdateTime: now},
		{PanelID: 102, PlanID: 305, TenantID: tid, Status: bindingEnabled, CreateTime: now, UpdateTime: now},
	}
	for _, b := range bindings {
		require.NoError(t, db.WithContext(ctx).Create(&b).Error)
	}

	acctID := snowflake.ID(401)
	require.NoError(t, db.WithContext(ctx).Create(&accountBinding{
		ID: acctID, PanelKey: "hk", Username: "buyer_acct", RemoteCreatedAt: createdAt,
		OwnerUserID: snowflake.ID(buyerID), OwnerDeptID: 10, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}).Error)

	// 买家当前有效订阅：Basic V1，ProductID=5001。
	startsAt := now.Add(-5 * 24 * time.Hour).Unix()
	expiresAt := now.Add(25 * 24 * time.Hour).Unix()
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 601, Source: subscriptionCommerce, RequestID: "sub-601", OrderID: 7001,
		OwnerUserID: snowflake.ID(buyerID), OwnerDeptID: 10, VPNAccountID: &acctID,
		VersionID: v1ID, PlanID: 301, VersionNo: 1, PlanName: "Basic V1", DurationDays: 30, QuotaBytes: 1000, UsageBaseline: 100,
		PanelID: 101, PanelKey: "hk", Protocol: "vless", RemoteCreatedAt: createdAt,
		StartsAt: startsAt, ExpiresAt: expiresAt, ServiceExpiresAt: expiresAt, ProductID: 5001,
		PlanTier: 10, ChangeType: "activate", HoldsSlot: subscriptionSlotHeld,
		TenantID: tid, Status: subscriptionDelivered, CreateTime: now, UpdateTime: now,
	}).Error)

	settingsReader := &perfSettingsReader{enabled: true}
	srv.SetRuntimeSettings(settingsReader)
	buyers := &perfBuyerLookup{
		users: map[int64]*systemv1.UserInfo{
			buyerID: {Id: buyerID, TenantId: tid, DeptId: 10, Status: 1},
		},
	}
	backend := &fulfillmentBackend{vpn: srv, buyers: buyers}

	items := []*fulfillmentv1.PreviewPurchaseBatchItem{
		{ProductId: "5001", VersionId: v1ID.String(), Quantity: 1},     // 1. 同商品直接续期
		{ProductId: "5002", VersionId: v1ID.String(), Quantity: 1},     // 2. product_conflict
		{ProductId: "5003", VersionId: vUpID.String(), Quantity: 1},    // 3. 升级（触发 livePeriodUsage）
		{ProductId: "5004", VersionId: vUp2ID.String(), Quantity: 1},   // 4. 第二次升级（复用 livePeriodUsage）
		{ProductId: "5005", VersionId: vDownID.String(), Quantity: 1},  // 5. 降级
		{ProductId: "5006", VersionId: vDraftID.String(), Quantity: 1}, // 6. version_unavailable
		{ProductId: "5007", VersionId: "999999", Quantity: 1},          // 7. version_not_found
		{ProductId: "5008", VersionId: vSGID.String(), Quantity: 1},    // 8. account_panel_mismatch
		{ProductId: "5001", VersionId: v2ID.String(), Quantity: 1},     // 9. 同商品新版本直接续期
		{ProductId: "", VersionId: v1ID.String(), Quantity: 1},         // 10. 无 product_id 传统续期
	}
	require.Len(t, items, 10)

	stats.reset()
	batchResp, err := backend.PreviewPurchaseBatch(ctx, &fulfillmentv1.PreviewPurchaseBatchRequest{
		BuyerId: fmt.Sprintf("%d", buyerID),
		Items:   items,
	})
	require.NoError(t, err)
	require.Len(t, batchResp.GetResults(), 10)

	txCount, _ := stats.snapshot()
	require.Equal(t, int32(1), settingsReader.calls.Load(), "PreviewPurchaseBatch 只能读取一次受管开关")
	require.Equal(t, int32(1), buyers.calls.Load(), "10 个校验项只能触发 1 次 GetUser RPC")
	require.Equal(t, 1, txCount, "10 个校验项只能开启 1 次 REPEATABLE READ 事务")
	require.Equal(t, int32(1), panelAccountCalls.Load(), "同买家多次升级只能触发 1 次 panel.Account 实时用量读取")

	// 逐项核对与单项 PreviewPurchase 语义完全一致。
	for i, item := range items {
		single, err := backend.PreviewPurchase(ctx, &fulfillmentv1.PreviewPurchaseRequest{
			BuyerId:   fmt.Sprintf("%d", buyerID),
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Quantity:  item.GetQuantity(),
		})
		require.NoError(t, err, "item %d single PreviewPurchase", i)

		got := batchResp.GetResults()[i]
		require.Equal(t, item.GetProductId(), got.GetProductId())
		require.Equal(t, item.GetVersionId(), got.GetVersionId())
		require.Equal(t, single.GetReason(), got.GetReason(), "item %d reason mismatch", i)
		require.Equal(t, single.GetReason() == "", got.GetEligible(), "item %d eligible mismatch", i)

		// PreviewedAt 允许相差最多 1s（同一秒内通常相等）。
		gotPreview := proto.Clone(got.GetPreview()).(*fulfillmentv1.PurchasePreview)
		singlePreview := proto.Clone(single).(*fulfillmentv1.PurchasePreview)
		if gotPreview.GetTerms().GetUpgrade() != nil && singlePreview.GetTerms().GetUpgrade() != nil {
			gotPreview.Terms.Upgrade.PreviewedAt = 0
			singlePreview.Terms.Upgrade.PreviewedAt = 0
		}
		require.True(t, proto.Equal(singlePreview, gotPreview), "item %d preview mismatch:\nwant: %v\ngot:  %v", i, singlePreview, gotPreview)
	}

	// 验证停售开关关闭时只校验一次设置且不调用 GetUser 或 DB。
	stats.reset()
	buyers.calls.Store(0)
	settingsReader.calls.Store(0)
	settingsReader.enabled = false
	disabledResp, err := backend.PreviewPurchaseBatch(ctx, &fulfillmentv1.PreviewPurchaseBatchRequest{
		BuyerId: fmt.Sprintf("%d", buyerID),
		Items:   items[:2],
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), settingsReader.calls.Load())
	require.Equal(t, int32(0), buyers.calls.Load())
	txAfterDisabled, _ := stats.snapshot()
	require.Equal(t, 0, txAfterDisabled)
	for _, res := range disabledResp.GetResults() {
		require.Equal(t, commerceFulfillmentDisabled, res.GetReason())
		require.False(t, res.GetEligible())
	}

	// 验证批量项中混入合法非数字 VersionId（如测试/历史非雪花引用 "legacy-non-numeric"）时，仅该项返回 version_not_found，不阻断同批其余有效项。
	settingsReader.enabled = true
	mixedResp, err := backend.PreviewPurchaseBatch(ctx, &fulfillmentv1.PreviewPurchaseBatchRequest{
		BuyerId: fmt.Sprintf("%d", buyerID),
		Items: []*fulfillmentv1.PreviewPurchaseBatchItem{
			{ProductId: "5001", VersionId: v1ID.String(), Quantity: 1},
			{ProductId: "5009", VersionId: "legacy-non-numeric", Quantity: 1},
		},
	})
	require.NoError(t, err)
	require.Len(t, mixedResp.GetResults(), 2)
	require.True(t, mixedResp.GetResults()[0].GetEligible())
	require.Empty(t, mixedResp.GetResults()[0].GetReason())
	require.False(t, mixedResp.GetResults()[1].GetEligible())
	require.Equal(t, "version_not_found", mixedResp.GetResults()[1].GetReason())
}

// TestListAccountsBoundedPaginationAndConcurrentPanelBatches 验证 ListAccounts 在 includeSummary/status 筛选时按有界分片扫描且并发拉取 50 用户批次。
func TestListAccountsBoundedPaginationAndConcurrentPanelBatches(t *testing.T) {
	db, stats := openPerfSQLiteDB(t, "list_accounts_bounded.db")
	now := time.Now().UTC().Truncate(time.Second)
	const tid = tenant.DefaultTenantID
	const totalAccounts = 260
	const createdAt = "2026-11-20T01:02:03Z"

	snapshots := make(map[string]marzban.AccountSnapshot, totalAccounts)
	bindings := make([]accountBinding, 0, totalAccounts)
	var expectedActive, expectedWarn, expectedAbnormal int64
	quota := int64(1000)

	for i := range totalAccounts {
		name := fmt.Sprintf("user_%03d", i)
		var used int64 = 100
		statusStr := "active"
		switch i % 5 {
		case 0:
			statusStr = "disabled"
			expectedAbnormal++
		case 1:
			statusStr = "limited"
			expectedWarn++
		default:
			expectedActive++
		}
		snapshots[name] = marzban.AccountSnapshot{
			Username:   name,
			Status:     statusStr,
			UsedBytes:  &used,
			QuotaBytes: &quota,
			CreatedAt:  createdAt,
		}
		bindings = append(bindings, accountBinding{
			ID:              snowflake.ID(10000 + i),
			PanelKey:        panelKey,
			Username:        name,
			RemoteCreatedAt: createdAt,
			OwnerUserID:     snowflake.ID(20000 + i),
			OwnerDeptID:     9,
			TenantID:        tid,
			Status:          1,
			CreateTime:      now,
			UpdateTime:      now,
		})
	}
	require.NoError(t, db.WithContext(tenant.WithTenant(context.Background(), tid)).CreateInBatches(&bindings, 50).Error)

	panel := &perfPanelMock{
		accounts:   snapshots,
		batchDelay: 15 * time.Millisecond,
		onBatch: func(names []string) {
			if len(names) > panelAccountBatchSize {
				t.Errorf("Marzban batch exceeded %d: got %d", panelAccountBatchSize, len(names))
			}
		},
	}
	srv := New(perfAccessAll{}, panel, db)
	ctx := perfUserContext(tid, 7)

	// 1) includeSummary=true & status="all": 当前页只取 size 条，且全表按 <= accountScanChunkSize 分片、并发拉取 Marzban。
	stats.reset()
	panel.batchCalls.Store(0)
	panel.maxInFlight.Store(0)
	resp, err := srv.ListAccounts(ctx, &v1.ListAccountsRequest{
		Current:        1,
		Size:           10,
		Status:         "all",
		IncludeSummary: true,
	})
	require.NoError(t, err)
	require.Equal(t, int64(totalAccounts), resp.GetTotal())
	require.Len(t, resp.GetRecords(), 10)
	require.Equal(t, []string{panelKey}, resp.GetPanelKeys())
	require.Equal(t, int64(totalAccounts), resp.GetStatusCounts().GetAll())
	require.Equal(t, expectedActive, resp.GetStatusCounts().GetActive())
	require.Equal(t, expectedWarn, resp.GetStatusCounts().GetWarn())
	require.Equal(t, expectedAbnormal, resp.GetStatusCounts().GetAbnormal())
	require.Greater(t, panel.maxInFlight.Load(), int32(1), "多批 50 用户查询应并发执行而非纯串行")

	_, queries := stats.snapshot()
	for _, q := range queries {
		if strings.Contains(q, "FROM `blade_vpn_account`") &&
			!strings.Contains(q, "count(") &&
			!strings.Contains(q, "DISTINCT") {
			require.Contains(t, q, "LIMIT", "禁止对 blade_vpn_account 执行无 LIMIT 的全表扫描: %s", q)
		}
	}

	// 2) status="warn" 筛选分页：核验第 2 页数据、总数与全量状态统计一致，且不执行无界全表加载。
	stats.reset()
	panel.batchCalls.Store(0)
	warnPage, err := srv.ListAccounts(ctx, &v1.ListAccountsRequest{
		Current:        2,
		Size:           10,
		Status:         "warn",
		IncludeSummary: true,
	})
	require.NoError(t, err)
	require.Equal(t, expectedWarn, warnPage.GetTotal())
	require.Len(t, warnPage.GetRecords(), 10)
	for _, rec := range warnPage.GetRecords() {
		require.Equal(t, "warn", classifyAccountBucket(rec))
	}
	require.Equal(t, expectedActive, warnPage.GetStatusCounts().GetActive())
	require.Equal(t, expectedWarn, warnPage.GetStatusCounts().GetWarn())
	require.Equal(t, expectedAbnormal, warnPage.GetStatusCounts().GetAbnormal())

	_, warnQueries := stats.snapshot()
	for _, q := range warnQueries {
		if strings.Contains(q, "FROM `blade_vpn_account`") &&
			!strings.Contains(q, "count(") &&
			!strings.Contains(q, "DISTINCT") {
			require.Contains(t, q, "LIMIT", "status 筛选路径禁止无 LIMIT 全表扫描: %s", q)
		}
	}
}

// TestListAccountsAsyncSummarySnapshotAvoidsTimeoutOnLargeTable 验证超阈值大表优先快速返回当前页并异步完成状态汇总快照。
func TestListAccountsAsyncSummarySnapshotAvoidsTimeoutOnLargeTable(t *testing.T) {
	db, _ := openPerfSQLiteDB(t, "list_accounts_large_async.db")
	now := time.Now().UTC().Truncate(time.Second)
	const tid = tenant.DefaultTenantID
	const totalAccounts = 520 // > syncAccountSummaryThreshold (500)
	const createdAt = "2026-11-20T01:02:03Z"

	snapshots := make(map[string]marzban.AccountSnapshot, totalAccounts)
	bindings := make([]accountBinding, 0, totalAccounts)
	quota := int64(1000)
	for i := range totalAccounts {
		name := fmt.Sprintf("large_%04d", i)
		var used int64 = 100
		snapshots[name] = marzban.AccountSnapshot{
			Username: name, Status: "active", UsedBytes: &used, QuotaBytes: &quota, CreatedAt: createdAt,
		}
		bindings = append(bindings, accountBinding{
			ID: snowflake.ID(30000 + i), PanelKey: panelKey, Username: name, RemoteCreatedAt: createdAt,
			OwnerUserID: snowflake.ID(40000 + i), OwnerDeptID: 9, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
		})
	}
	require.NoError(t, db.WithContext(tenant.WithTenant(context.Background(), tid)).CreateInBatches(&bindings, 100).Error)

	panel := &perfPanelMock{accounts: snapshots}
	srv := New(perfAccessAll{}, panel, db)
	ctx := perfUserContext(tid, 7)

	// 首次请求返回当前页与完整 StatusCounts（同步等待窗内完成并写入缓存）。
	firstResp, err := srv.ListAccounts(ctx, &v1.ListAccountsRequest{
		Current: 1, Size: 10, Status: "all", IncludeSummary: true,
	})
	require.NoError(t, err)
	require.Equal(t, int64(totalAccounts), firstResp.GetTotal())
	require.Len(t, firstResp.GetRecords(), 10)
	require.Equal(t, int64(totalAccounts), firstResp.GetStatusCounts().GetActive())

	// 翻页命中异步汇总缓存：只请求当前页 1 次 Marzban。
	panel.batchCalls.Store(0)
	secondResp, err := srv.ListAccounts(ctx, &v1.ListAccountsRequest{
		Current: 2, Size: 10, Status: "all", IncludeSummary: true,
	})
	require.NoError(t, err)
	require.Equal(t, int64(totalAccounts), secondResp.GetTotal())
	require.Len(t, secondResp.GetRecords(), 10)
	require.Equal(t, int64(totalAccounts), secondResp.GetStatusCounts().GetActive())
	require.Equal(t, int32(1), panel.batchCalls.Load(), "命中汇总快照后翻页只能对当前页发起 1 次 Marzban 查询")
}

// TestAccountSubscriptionsBatchesRenewalTrafficQueries 验证 accountSubscriptions 批量加载流量周期而非 N+1 SQL 查询。
func TestAccountSubscriptionsBatchesRenewalTrafficQueries(t *testing.T) {
	db, stats := openPerfSQLiteDB(t, "account_subs_batch.db")
	now := time.Now().UTC().Truncate(time.Second)
	const tid = "shop"
	ctx := tenant.WithTenant(context.Background(), tid)

	accounts := make([]accountBinding, 0, 5)
	for i := range 5 {
		acctID := snowflake.ID(1000 + i)
		rootID := snowflake.ID(2000 + i)
		cycleID := snowflake.ID(3000 + i)
		ownerID := snowflake.ID(4000 + i)

		acct := accountBinding{
			ID: acctID, PanelKey: "hk", Username: fmt.Sprintf("sub_user_%d", i),
			RemoteCreatedAt: "2026-11-20T01:02:03Z", OwnerUserID: ownerID, OwnerDeptID: 1,
			TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
		}
		require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
		accounts = append(accounts, acct)

		root := subscription{
			ID: rootID, Source: subscriptionCommerce, RequestID: fmt.Sprintf("r-%d", i),
			OwnerUserID: ownerID, OwnerDeptID: 1, VPNAccountID: &acctID,
			VersionID: 10, PlanID: 20, VersionNo: 1, PlanName: "Root", DurationDays: 30,
			QuotaBytes: 1000, UsageBaseline: 0, PanelID: 1, PanelKey: "hk",
			StartsAt: now.Add(-10 * time.Hour).Unix(), ExpiresAt: now.Add(20 * time.Hour).Unix(),
			ServiceExpiresAt: now.Add(40 * time.Hour).Unix(), HoldsSlot: subscriptionSlotHeld,
			TenantID: tid, Status: subscriptionDelivered, CreateTime: now, UpdateTime: now,
		}
		require.NoError(t, db.WithContext(ctx).Create(&root).Error)

		cycle := subscription{
			ID: cycleID, Source: subscriptionCommerce, RequestID: fmt.Sprintf("c-%d", i),
			OwnerUserID: ownerID, OwnerDeptID: 1, VPNAccountID: &acctID,
			RenewalSubscriptionID: &rootID, VersionID: 11, PlanID: 20, VersionNo: 2, PlanName: fmt.Sprintf("Cycle-%d", i),
			DurationDays: 30, QuotaBytes: int64(5000 + i), UsageBaseline: int64(100 + i),
			PanelID: 1, PanelKey: "hk", StartsAt: now.Add(-1 * time.Hour).Unix(),
			ExpiresAt: now.Add(40 * time.Hour).Unix(), TrafficState: trafficApplied,
			TenantID: tid, Status: subscriptionDelivered, CreateTime: now, UpdateTime: now,
		}
		require.NoError(t, db.WithContext(ctx).Create(&cycle).Error)
	}

	srv := New(nil, nil, db)
	srv.EnableSubscriptions()

	stats.reset()
	got, err := srv.accountSubscriptions(ctx, accounts)
	require.NoError(t, err)
	require.Len(t, got, 5)
	for i, acct := range accounts {
		sub, ok := got[acct.ID]
		require.True(t, ok)
		require.Equal(t, fmt.Sprintf("Cycle-%d", i), sub.PlanName)
		require.Equal(t, int64(5000+i), sub.QuotaBytes)
		require.Equal(t, int64(100+i), sub.UsageBaseline)
	}
	_, queries := stats.snapshot()
	require.Len(t, queries, 2, "accountSubscriptions 应仅用 2 条 SQL 完成根订阅与流量周期批量查询，而非 N+1: %v", queries)
}

// TestSubscriptionUsageViewsDeduplicatesAndBatchesPanelCalls 验证 subscriptionUsageViewsWithAccount 与 ListMySubscriptions 按面板去重并批量读取用量。
func TestSubscriptionUsageViewsDeduplicatesAndBatchesPanelCalls(t *testing.T) {
	db, _ := openPerfSQLiteDB(t, "sub_usage_batch.db")
	now := time.Now().UTC().Truncate(time.Second)
	const tid = "shop"
	const createdAt = "2026-11-20T01:02:03Z"
	ctx := tenant.WithTenant(context.Background(), tid)

	var hkUsed1, hkUsed2, sgUsed int64 = 450, 900, 320
	hkPanel := &perfPanelMock{
		accounts: map[string]marzban.AccountSnapshot{
			"hk_user_1": {Username: "hk_user_1", Status: "active", UsedBytes: &hkUsed1, CreatedAt: createdAt},
			"hk_user_2": {Username: "hk_user_2", Status: "active", UsedBytes: &hkUsed2, CreatedAt: createdAt},
		},
	}
	sgPanel := &perfPanelMock{
		accounts: map[string]marzban.AccountSnapshot{
			"sg_user_1": {Username: "sg_user_1", Status: "active", UsedBytes: &sgUsed, CreatedAt: createdAt},
		},
	}

	// 测试通过 server.panel 读取多同面板/同账户去重，以及 ListMySubscriptions 复用同一账户。
	acctHK1 := snowflake.ID(5001)
	acctHK2 := snowflake.ID(5002)
	for _, b := range []accountBinding{
		{ID: acctHK1, PanelKey: "hk", Username: "hk_user_1", RemoteCreatedAt: createdAt, OwnerUserID: 77, OwnerDeptID: 1, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now},
		{ID: acctHK2, PanelKey: "hk", Username: "hk_user_2", RemoteCreatedAt: createdAt, OwnerUserID: 77, OwnerDeptID: 1, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now},
	} {
		require.NoError(t, db.WithContext(ctx).Create(&b).Error)
	}

	srv := New(nil, hkPanel, db)
	srv.EnableSubscriptions()

	activeStart := now.Add(-time.Hour).Unix()
	activeEnd := now.Add(24 * time.Hour).Unix()
	expiredEnd := now.Add(-2 * time.Hour).Unix()
	rows := []subscription{
		{ID: 8001, OwnerUserID: 77, VPNAccountID: &acctHK1, PanelKey: "hk", StartsAt: activeStart, ExpiresAt: activeEnd, Status: subscriptionDelivered, QuotaBytes: 1000, UsageBaseline: 50},
		{ID: 8002, OwnerUserID: 77, VPNAccountID: &acctHK1, PanelKey: "hk", StartsAt: activeStart, ExpiresAt: activeEnd, Status: subscriptionDelivered, QuotaBytes: 1000, UsageBaseline: 100},
		{ID: 8003, OwnerUserID: 77, VPNAccountID: &acctHK2, PanelKey: "hk", StartsAt: activeStart, ExpiresAt: activeEnd, Status: subscriptionDelivered, QuotaBytes: 2000, UsageBaseline: 200},
		{ID: 8004, OwnerUserID: 77, VPNAccountID: &acctHK2, PanelKey: "hk", StartsAt: activeStart, ExpiresAt: expiredEnd, Status: subscriptionDelivered, QuotaBytes: 2000, UsageBaseline: 0},
	}

	views := srv.subscriptionUsageViewsWithAccount(ctx, rows, now, nil)
	require.Len(t, views, 4)
	require.Equal(t, int32(0), hkPanel.accountCalls.Load(), "多用户同面板应走批量 Accounts 而非 N 次 Account")
	require.Equal(t, int32(1), hkPanel.batchCalls.Load(), "同一面板多账户只应发起 1 次 Accounts 批量调用")
	require.Equal(t, "available", views[0].GetUsageState())
	require.Equal(t, int64(400), views[0].GetUsedBytes())
	require.Equal(t, "available", views[1].GetUsageState())
	require.Equal(t, int64(350), views[1].GetUsedBytes())
	require.Equal(t, "available", views[2].GetUsageState())
	require.Equal(t, int64(700), views[2].GetUsedBytes())
	require.Equal(t, "expired", views[3].GetState())

	// 同账户多个活跃订阅只去重触发 1 次 panel.Account。
	sgSrv := New(nil, sgPanel, db)
	sgSrv.EnableSubscriptions()
	sgAcct := accountBinding{ID: 5003, PanelKey: "hk", Username: "sg_user_1", RemoteCreatedAt: createdAt, OwnerUserID: 88, Status: 1}
	sgRows := []subscription{
		{ID: 8011, OwnerUserID: 88, VPNAccountID: &sgAcct.ID, PanelKey: "hk", StartsAt: activeStart, ExpiresAt: activeEnd, Status: subscriptionDelivered, QuotaBytes: 1000, UsageBaseline: 20},
		{ID: 8012, OwnerUserID: 88, VPNAccountID: &sgAcct.ID, PanelKey: "hk", StartsAt: activeStart, ExpiresAt: activeEnd, Status: subscriptionDelivered, QuotaBytes: 1000, UsageBaseline: 120},
	}
	sgViews := sgSrv.subscriptionUsageViewsWithAccount(ctx, sgRows, now, &sgAcct)
	require.Len(t, sgViews, 2)
	require.Equal(t, int32(1), sgPanel.accountCalls.Load(), "同账户多条订阅去重后只能调用 1 次 panel.Account")
	require.Equal(t, int64(300), sgViews[0].GetUsedBytes())
	require.Equal(t, int64(200), sgViews[1].GetUsedBytes())
}

// TestMySubscriptionSummaryExcludesUncommittedRows 验证 mySubscriptionSummaryWithAccount 仅聚合已交付或已占槽排期的订阅周期，排除待核实、失败及未排期占位行。
func TestMySubscriptionSummaryExcludesUncommittedRows(t *testing.T) {
	db, _ := openPerfSQLiteDB(t, "sub_summary_committed.db")
	now := time.Now().UTC().Truncate(time.Second)
	const tid = "shop"
	ctx := tenant.WithTenant(context.Background(), tid)

	acctID := snowflake.ID(6001)
	require.NoError(t, db.WithContext(ctx).Create(&accountBinding{
		ID: acctID, PanelKey: "hk", Username: "summary_user", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 99, OwnerDeptID: 1, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}).Error)

	activeStart := now.Add(-time.Hour).Unix()
	activeEnd := now.Add(24 * time.Hour).Unix()
	queuedStart := activeEnd
	queuedEnd := activeEnd + 30*86400
	uncommittedEnd := activeEnd + 90*86400
	unscheduledStart := activeEnd - 1800

	rows := []subscription{
		{
			ID: 9001, OwnerUserID: 99, VPNAccountID: &acctID, PanelKey: "hk", PlanID: 101,
			StartsAt: activeStart, ExpiresAt: activeEnd, ServiceExpiresAt: activeEnd,
			Status: subscriptionDelivered, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
		},
		{
			ID: 9002, OwnerUserID: 99, VPNAccountID: &acctID, PanelKey: "hk", PlanID: 101,
			StartsAt: queuedStart, ExpiresAt: queuedEnd, ServiceExpiresAt: queuedEnd,
			Status: subscriptionQueued, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
		},
		{
			ID: 9003, OwnerUserID: 99, VPNAccountID: &acctID, PanelKey: "hk", PlanID: 101,
			StartsAt: queuedEnd, ExpiresAt: uncommittedEnd, ServiceExpiresAt: uncommittedEnd,
			Status: subscriptionUncertain, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
		},
		{
			ID: 9004, OwnerUserID: 99, VPNAccountID: &acctID, PanelKey: "hk", PlanID: 101,
			StartsAt: queuedEnd, ExpiresAt: uncommittedEnd, ServiceExpiresAt: uncommittedEnd,
			Status: subscriptionRejected, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
		},
		{
			ID: 9005, OwnerUserID: 99, VPNAccountID: &acctID, PanelKey: "hk", PlanID: 101,
			StartsAt: unscheduledStart, ExpiresAt: uncommittedEnd, ServiceExpiresAt: uncommittedEnd,
			Status: subscriptionQueued, HoldsSlot: 1, TenantID: tid, CreateTime: now, UpdateTime: now,
		},
		{
			ID: 9006, OwnerUserID: 99, VPNAccountID: &acctID, PanelKey: "hk", PlanID: 101,
			StartsAt: 0, ExpiresAt: uncommittedEnd, ServiceExpiresAt: uncommittedEnd,
			Status: subscriptionQueued, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
		},
	}
	for i := range rows {
		require.NoError(t, db.WithContext(ctx).Create(&rows[i]).Error)
	}

	summary, active, _, total, hasAccount, err := mySubscriptionSummaryWithAccount(ctx, db, 99, now)
	require.NoError(t, err)
	require.True(t, hasAccount)
	require.Equal(t, int64(6), total)
	require.Equal(t, snowflake.ID(9001), active.ID)
	require.Equal(t, queuedEnd, summary.GetPurchasedUntil())
	require.True(t, summary.GetTrafficResetPending(), "含 subscriptionUncertain 时应标记待核实重置")
	require.Zero(t, summary.GetNextTrafficResetAt())

	// 消除待核实状态后，NextTrafficResetAt 应仅取 committed 且 holds_slot=0 && starts_at>0 的排期起点。
	require.NoError(t, db.WithContext(ctx).Model(&subscription{}).Where("id = ?", 9003).Update("status", subscriptionRejected).Error)
	summary, _, _, _, _, err = mySubscriptionSummaryWithAccount(ctx, db, 99, now)
	require.NoError(t, err)
	require.Equal(t, queuedEnd, summary.GetPurchasedUntil())
	require.False(t, summary.GetTrafficResetPending())
	require.Equal(t, queuedStart, summary.GetNextTrafficResetAt())
}
