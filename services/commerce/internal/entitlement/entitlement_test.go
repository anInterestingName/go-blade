package entitlement

import (
	"context"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	rv1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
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
}

func (r stubResource) RegisterCommerceAsset(_ context.Context, req *rv1.RegisterCommerceAssetRequest, _ ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
	return &rv1.RegisterCommerceAssetResponse{
		AttachId:        req.GetAttachId(),
		ResourceVersion: "ver-1",
		DisplayName:     "guide.pdf",
		ContentSha256:   strings.Repeat("a", 64),
	}, nil
}

func (r stubResource) SignCommerceAsset(context.Context, *rv1.SignCommerceAssetRequest, ...grpc.CallOption) (*rv1.SignCommerceAssetResponse, error) {
	return &rv1.SignCommerceAssetResponse{Url: "https://files.example.test/signed", ExpiresIn: 60}, nil
}

func (r stubResource) ValidateCommerceCover(_ context.Context, req *rv1.RegisterCommerceAssetRequest, _ ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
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
	svc := Service{DB: db, Tenant: "shop", Resource: stubResource{}}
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
