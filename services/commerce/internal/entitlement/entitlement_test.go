package entitlement

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	rv1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"
)

type stubResource struct {
	attachID snowflake.ID

	signURL     string
	signExpires int32
	signErr     error

	onRegister func(ctx context.Context, req *rv1.RegisterCommerceAssetRequest)
	onSign     func(ctx context.Context, req *rv1.SignCommerceAssetRequest)
	onValidate func(ctx context.Context, req *rv1.RegisterCommerceAssetRequest)
}

func (r *stubResource) RegisterCommerceAsset(ctx context.Context, req *rv1.RegisterCommerceAssetRequest, _ ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
	if r.onRegister != nil {
		r.onRegister(ctx, req)
	}
	return &rv1.RegisterCommerceAssetResponse{
		AttachId:        req.GetAttachId(),
		ResourceVersion: "ver-1",
		DisplayName:     "guide.pdf",
		ContentSha256:   strings.Repeat("a", 64),
	}, nil
}

func (r *stubResource) SignCommerceAsset(ctx context.Context, req *rv1.SignCommerceAssetRequest, _ ...grpc.CallOption) (*rv1.SignCommerceAssetResponse, error) {
	if r.onSign != nil {
		r.onSign(ctx, req)
	}
	if r.signErr != nil {
		return nil, r.signErr
	}
	u := r.signURL
	if u == "" {
		u = "https://oss.example.test/blade/shop/20261211/guide.pdf?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=60&response-content-disposition=attachment"
	}
	exp := r.signExpires
	if exp == 0 {
		exp = 60
	}
	return &rv1.SignCommerceAssetResponse{Url: u, ExpiresIn: exp}, nil
}

func (r *stubResource) ValidateCommerceCover(ctx context.Context, req *rv1.RegisterCommerceAssetRequest, _ ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
	if r.onValidate != nil {
		r.onValidate(ctx, req)
	}
	return &rv1.RegisterCommerceAssetResponse{AttachId: req.GetAttachId()}, nil
}

func setupEntitlementTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })
	for _, p := range []gorm.Plugin{tenant.NewTenantPlugin(), database.NewAuditPlugin(), database.NewDataScopePlugin()} {
		require.NoError(t, db.Use(p))
	}
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))
	return db
}

func seedDownloadEntitlementFixture(t *testing.T, db *gorm.DB, res Resource) (context.Context, Service, snowflake.ID, snowflake.ID) {
	t.Helper()
	ctx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 55, DeptID: 12, Category: jwt.TokenTypeAccess},
	)
	store := persistence.New(db, "shop")
	cat := model.Category{Name: "资料分类"}
	require.NoError(t, store.Create(ctx, &cat))
	prod := model.Product{CategoryID: cat.ID, Code: "file-prod-dl", Name: "资料商品", DeliveryType: model.DeliveryFile}
	require.NoError(t, store.Create(ctx, &prod))
	sku := model.SKU{ProductID: prod.ID, Code: "file-sku-dl", Name: "资料规格", PointsPrice: 100}
	require.NoError(t, store.Create(ctx, &sku))

	svc := Service{DB: db, Tenant: "shop", Resource: res}
	attachID := snowflake.NextID()
	bindRes, err := svc.Bind(ctx, &v1.BindFileRequest{
		SkuId:       sku.ID.String(),
		AttachId:    attachID.String(),
		LockVersion: "1",
	})
	require.NoError(t, err)
	assetID, err := domain.ID(bindRes.GetId())
	require.NoError(t, err)

	ord := model.Order{
		OrderNo:          "ORD-FILE-DL-01",
		BuyerID:          55,
		BuyerDeptID:      12,
		SettlementMethod: model.SettlementBalance,
		Unit:             model.UnitPoint,
		TotalPoints:      100,
		BalancePoints:    100,
		CompletedTime:    time.Now().UTC(),
		Status:           1,
	}
	require.NoError(t, store.Create(ctx, &ord))
	item := model.OrderItem{
		OrderID:        ord.ID,
		ProductID:      prod.ID,
		SKUID:          sku.ID,
		ProductName:    prod.Name,
		SKUName:        sku.Name,
		SKUCode:        sku.Code,
		SaleRevision:   2,
		DeliveryType:   model.DeliveryFile,
		PointsPrice:    100,
		Quantity:       1,
		TotalPoints:    100,
		ProductAssetID: &assetID,
	}
	require.NoError(t, store.Create(ctx, &item))
	ent := model.Entitlement{
		OrderItemID:    item.ID,
		BuyerID:        55,
		BuyerDeptID:    12,
		ProductAssetID: assetID,
		Status:         1,
	}
	require.NoError(t, store.Create(ctx, &ent))
	deliv := model.Delivery{
		OrderItemID:   item.ID,
		DeliveryType:  model.DeliveryFile,
		UnitNo:        1,
		EntitlementID: &ent.ID,
	}
	require.NoError(t, store.Create(ctx, &deliv))

	return ctx, svc, attachID, ent.ID
}

// TestBindFileUsesParentForUpdateAndBumpsVersion 验证 BindFile 使用 ParentForUpdate 锁定商品与 SKU（FOR UPDATE），并正确递增版本号。
func TestBindFileUsesParentForUpdateAndBumpsVersion(t *testing.T) {
	db := setupEntitlementTestDB(t)
	ctx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 55, DeptID: 12, Category: jwt.TokenTypeAccess},
	)

	var lockStrengths []string
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:capture_bind_locks", func(tx *gorm.DB) {
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok {
				lockStrengths = append(lockStrengths, tx.Statement.Table+":"+lk.Strength)
			}
		}
	}))

	store := persistence.New(db, "shop")
	cat := model.Category{Name: "资料分类"}
	require.NoError(t, store.Create(ctx, &cat))
	prod := model.Product{CategoryID: cat.ID, Code: "file-prod", Name: "资料商品", DeliveryType: model.DeliveryFile}
	require.NoError(t, store.Create(ctx, &prod))
	sku := model.SKU{ProductID: prod.ID, Code: "file-sku", Name: "资料规格", PointsPrice: 100}
	require.NoError(t, store.Create(ctx, &sku))

	lockStrengths = nil
	svc := Service{DB: db, Tenant: "shop", Resource: &stubResource{}}
	attachID := snowflake.NextID()
	res, err := svc.Bind(ctx, &v1.BindFileRequest{
		SkuId:       sku.ID.String(),
		AttachId:    attachID.String(),
		LockVersion: "1",
	})
	require.NoError(t, err)
	require.Equal(t, "1", res.Version)
	require.Equal(t, "2", res.LockVersion)
	require.Equal(t, "2", res.SaleRevision)
	require.Equal(t, []string{
		"blade_commerce_product:UPDATE",
		"blade_commerce_sku:UPDATE",
	}, lockStrengths)

	// 过期 lock_version 必须被拦截返回 CommerceConflict。
	_, err = svc.Bind(ctx, &v1.BindFileRequest{
		SkuId:       sku.ID.String(),
		AttachId:    attachID.String(),
		LockVersion: "1",
	})
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommerceConflict, ce.Code)
}

// TestResourceRPCTimeoutsAndParentDeadline 验证 ValidateCover / register / Download 统一采用 10s RPC 超时并遵守更短的上游 ctx 截止时间。
func TestResourceRPCTimeoutsAndParentDeadline(t *testing.T) {
	require.Equal(t, 10*time.Second, coverValidateTimeout)
	require.Equal(t, 10*time.Second, assetRegisterTimeout)
	require.Equal(t, 10*time.Second, assetSignTimeout)

	db := setupEntitlementTestDB(t)
	var validateRem, registerRem, signRem time.Duration
	res := &stubResource{
		onValidate: func(ctx context.Context, _ *rv1.RegisterCommerceAssetRequest) {
			dl, ok := ctx.Deadline()
			require.True(t, ok, "ValidateCover must set RPC deadline")
			validateRem = time.Until(dl)
		},
		onRegister: func(ctx context.Context, _ *rv1.RegisterCommerceAssetRequest) {
			dl, ok := ctx.Deadline()
			require.True(t, ok, "register must set RPC deadline")
			registerRem = time.Until(dl)
		},
		onSign: func(ctx context.Context, _ *rv1.SignCommerceAssetRequest) {
			dl, ok := ctx.Deadline()
			require.True(t, ok, "Download must set RPC deadline")
			signRem = time.Until(dl)
		},
	}

	ctx, svc, attachID, entID := seedDownloadEntitlementFixture(t, db, res)

	// 1. 上游无 deadline 时，3 处 RPC 均应用 10s 超时边界。
	require.NoError(t, svc.ValidateCover(ctx, attachID))
	_, err := svc.PrepareFile(ctx, attachID)
	require.NoError(t, err)
	_, err = svc.Download(ctx, entID.String())
	require.NoError(t, err)

	for name, rem := range map[string]time.Duration{
		"ValidateCover": validateRem,
		"PrepareFile":   registerRem,
		"Download":      signRem,
	} {
		require.Greater(t, rem, 8*time.Second, "%s timeout should be 10s, got remaining=%v", name, rem)
		require.LessOrEqual(t, rem, 10*time.Second+100*time.Millisecond, "%s timeout exceeded 10s, got remaining=%v", name, rem)
	}

	// 2. 上游携带更短 deadline（500ms）时，3 处 RPC 必须继承并受限于上游截止时间。
	shortCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	require.NoError(t, svc.ValidateCover(shortCtx, attachID))
	_, err = svc.PrepareFile(shortCtx, attachID)
	require.NoError(t, err)
	_, err = svc.Download(shortCtx, entID.String())
	require.NoError(t, err)

	for name, rem := range map[string]time.Duration{
		"ValidateCover(short)": validateRem,
		"PrepareFile(short)":   registerRem,
		"Download(short)":      signRem,
	} {
		require.Greater(t, rem, time.Duration(0), "%s should preserve positive parent deadline", name)
		require.LessOrEqual(t, rem, 600*time.Millisecond, "%s must respect shorter parent deadline, got=%v", name, rem)
	}
}

// TestDownload_S3PresignedDirectURLAndCounters 验证 Download 透传 60 秒 S3/MinIO 预签名直链，正确更新 download_count 与首次下载时间，失败不误计数。
func TestDownload_S3PresignedDirectURLAndCounters(t *testing.T) {
	db := setupEntitlementTestDB(t)
	wantURL := "https://oss.staratlas.lyapi.cloud/blade/shop/20261211/course.zip?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=60&response-content-disposition=attachment%3B%20filename%3D%22guide.pdf%22"
	var gotSignReq *rv1.SignCommerceAssetRequest
	res := &stubResource{
		signURL:     wantURL,
		signExpires: 60,
		onSign: func(_ context.Context, req *rv1.SignCommerceAssetRequest) {
			gotSignReq = req
		},
	}

	ctx, svc, attachID, entID := seedDownloadEntitlementFixture(t, db, res)

	// 首次下载：透传 60s S3 直链，download_count = 1 且写入 first_downloaded_at。
	first, err := svc.Download(ctx, entID.String())
	require.NoError(t, err)
	require.Equal(t, wantURL, first.GetUrl())
	require.EqualValues(t, 60, first.GetExpiresIn())
	require.Equal(t, "guide.pdf", first.GetDisplayName())
	require.NotNil(t, gotSignReq)
	require.Equal(t, attachID.Int64(), gotSignReq.GetAttachId())
	require.Equal(t, "ver-1", gotSignReq.GetResourceVersion())
	require.Equal(t, entID.Int64(), gotSignReq.GetEntitlementId())
	require.Equal(t, int64(55), gotSignReq.GetBuyerId())
	require.EqualValues(t, 60, gotSignReq.GetExpires())

	var entAfter1 model.Entitlement
	require.NoError(t, db.WithContext(ctx).Table("blade_commerce_entitlement").Where("id = ?", entID).Take(&entAfter1).Error)
	require.EqualValues(t, 1, entAfter1.DownloadCount)
	require.NotNil(t, entAfter1.FirstDownloadedAt)
	firstAt := *entAfter1.FirstDownloadedAt

	// 二次下载：download_count 递增至 2，first_downloaded_at 保持首次时间戳不变。
	time.Sleep(5 * time.Millisecond)
	second, err := svc.Download(ctx, entID.String())
	require.NoError(t, err)
	require.Equal(t, wantURL, second.GetUrl())

	var entAfter2 model.Entitlement
	require.NoError(t, db.WithContext(ctx).Table("blade_commerce_entitlement").Where("id = ?", entID).Take(&entAfter2).Error)
	require.EqualValues(t, 2, entAfter2.DownloadCount)
	require.NotNil(t, entAfter2.FirstDownloadedAt)
	require.True(t, firstAt.Equal(*entAfter2.FirstDownloadedAt), "first_downloaded_at 必须保留首次下载时间")

	// SignCommerceAsset 失败或返回非 60s 有效期时，返回 CommerceFileUnavailable 且不得递增 download_count。
	res.signExpires = 120
	_, err = svc.Download(ctx, entID.String())
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommerceFileUnavailable, ce.Code)

	res.signExpires = 60
	res.signErr = errors.New("synthetic resource timeout")
	_, err = svc.Download(ctx, entID.String())
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommerceFileUnavailable, ce.Code)

	var entAfterFail model.Entitlement
	require.NoError(t, db.WithContext(ctx).Table("blade_commerce_entitlement").Where("id = ?", entID).Take(&entAfterFail).Error)
	require.EqualValues(t, 2, entAfterFail.DownloadCount, "签名失败不得递增下载次数")
}
