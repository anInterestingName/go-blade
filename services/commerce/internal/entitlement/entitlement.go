// Package entitlement 通过Resource契约绑定不可变资料，并核对本人历史权益后签名。
package entitlement

import (
	"context"
	"math"
	"strconv"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	rv1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/order"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

const (
	coverValidateTimeout = 10 * time.Second
	assetRegisterTimeout = 10 * time.Second
	assetSignTimeout     = 10 * time.Second
)

// Resource 是Resource内部契约，禁止跨库查询附件表。
type Resource interface {
	// RegisterCommerceAsset 托管并返回不可变资料版本。
	RegisterCommerceAsset(context.Context, *rv1.RegisterCommerceAssetRequest, ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error)
	// SignCommerceAsset 为已验证权益签发短期链接。
	SignCommerceAsset(context.Context, *rv1.SignCommerceAssetRequest, ...grpc.CallOption) (*rv1.SignCommerceAssetResponse, error)
	// ValidateCommerceCover 验证并冻结公开封面用途。
	ValidateCommerceCover(context.Context, *rv1.RegisterCommerceAssetRequest, ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error)
}

// Service 连接本地权益事实与Resource服务。
type Service struct {
	// DB 是商城数据库。
	DB *gorm.DB
	// Tenant 是经营租户。
	Tenant string
	// Resource 是内部资料服务；缺失时FILE能力关闭。
	Resource Resource
}

func (e Service) register(ctx context.Context, id snowflake.ID) (*rv1.RegisterCommerceAssetResponse, error) {
	if e.Resource == nil {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	call, cancel := context.WithTimeout(ctx, assetRegisterTimeout)
	defer cancel()
	r, err := e.Resource.RegisterCommerceAsset(call, &rv1.RegisterCommerceAssetRequest{AttachId: id.Int64()})
	if err != nil || r.GetAttachId() != id.Int64() || r.GetResourceVersion() == "" || len(r.GetContentSha256()) != 64 || r.GetDisplayName() == "" {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	return r, nil
}

// ValidateCover 在任何数据库事务外验证并冻结公开用途。
func (e Service) ValidateCover(ctx context.Context, id snowflake.ID) error {
	if e.Resource == nil {
		return domain.Fail(xerr.CommerceFileUnavailable)
	}
	call, cancel := context.WithTimeout(ctx, coverValidateTimeout)
	defer cancel()
	r, err := e.Resource.ValidateCommerceCover(call, &rv1.RegisterCommerceAssetRequest{AttachId: id.Int64()})
	if err != nil || r.GetAttachId() != id.Int64() {
		return domain.Fail(xerr.CommerceFileUnavailable)
	}
	return nil
}

// ValidateBinding 复核不可变版本和摘要，不能用当前附件替换旧成交资料。
func (e Service) ValidateBinding(ctx context.Context, a model.ProductAsset) error {
	r, err := e.register(ctx, a.AttachID)
	if err != nil {
		return err
	}
	if r.ResourceVersion != a.ResourceVersion || r.ContentSha256 != a.ContentSHA256 || r.DisplayName != a.DisplayName {
		return domain.Fail(xerr.CommerceFileUnavailable)
	}
	return nil
}

// PrepareFile 托管附件并返回可写入商城事务的不可变绑定字段。
func (e Service) PrepareFile(ctx context.Context, id snowflake.ID) (*model.ProductAsset, error) {
	r, err := e.register(ctx, id)
	if err != nil {
		return nil, err
	}
	return &model.ProductAsset{AttachID: id, ResourceVersion: r.ResourceVersion, DisplayName: r.DisplayName, ContentSHA256: r.ContentSha256}, nil
}

// Bind 先托管附件，再锁商品和SKU写新版本；失败后孤立托管资料仍保留，可同附件重试。
func (e Service) Bind(ctx context.Context, r *v1.BindFileRequest) (*v1.FileBinding, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	sku, err := domain.ID(r.SkuId)
	if err != nil {
		return nil, err
	}
	attach, err := domain.ID(r.AttachId)
	if err != nil {
		return nil, err
	}
	v, err := domain.ParsePositive(r.LockVersion)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, e.DB, e.Tenant)
	if err != nil {
		return nil, err
	}
	// 托管前先确认本租户父商品的授权，避免越权请求产生托管副作用。
	var existing model.SKU
	if err := s.Live("sku").Where("id = ? AND product_id IN (?)", sku, domain.CatalogScope(ctx, s.Live("product")).Select("id").Where("delivery_type = 'FILE'")).Take(&existing).Error; err != nil {
		return nil, err
	}
	if existing.LockVersion != v {
		return nil, domain.Fail(xerr.CommerceConflict)
	}
	prepared, err := e.PrepareFile(ctx, attach)
	if err != nil {
		return nil, err
	}
	var binding model.ProductAsset
	var sale, lock int64
	err = s.Transaction(ctx, func(tx *domain.Session) error {
		p, sk, err := catalog.ParentForUpdate(ctx, tx, sku, true)
		if err != nil {
			return err
		}
		if p.DeliveryType != model.DeliveryFile || sk.LockVersion != v || v == math.MaxInt64 || sk.SaleRevision == math.MaxInt64 {
			return domain.Fail(xerr.CommerceConflict)
		}
		var latest int64
		if err := tx.Table("product_asset").Where("sku_id = ?", sku).Select("COALESCE(MAX(version),0)").Scan(&latest).Error; err != nil {
			return err
		}
		if latest == math.MaxInt64 {
			return domain.Fail(xerr.CommerceArithmeticInvalid)
		}
		binding = *prepared
		binding.SKUID, binding.Version = sku, latest+1
		if err := tx.Insert(ctx, &binding); err != nil {
			return err
		}
		sale, lock = sk.SaleRevision+1, v+1
		q := tx.Live("sku").Where("id = ? AND lock_version = ? AND sale_revision = ?", sku, v, sk.SaleRevision).Updates(tx.Updates(map[string]any{"lock_version": lock, "sale_revision": sale}))
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &v1.FileBinding{Id: binding.ID.String(), SkuId: sku.String(), Version: strconv.FormatInt(binding.Version, 10), DisplayName: binding.DisplayName, SaleRevision: strconv.FormatInt(sale, 10), LockVersion: strconv.FormatInt(lock, 10)}, nil
}

// Download 只读取本人完成订单对应的有效权益和成交绑定，事务外签发60秒链接。
func (e Service) Download(ctx context.Context, rawID string) (*v1.DownloadResult, error) {
	id, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, e.DB, e.Tenant)
	if err != nil {
		return nil, err
	}
	var ent model.Entitlement
	if err := s.Live("entitlement").Where("id = ? AND buyer_id = ? AND status = 1", id, s.Actor.UserID).Take(&ent).Error; err != nil {
		return nil, err
	}
	var item model.OrderItem
	if err := s.Table("order_item").Where("id = ? AND delivery_type = 'FILE' AND quantity = 1 AND product_asset_id = ?", ent.OrderItemID, ent.ProductAssetID).Take(&item).Error; err != nil {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	var ord model.Order
	if err := order.VisibleOrders(ctx, s, true).Where("id = ?", item.OrderID).Take(&ord).Error; err != nil {
		return nil, domain.Fail(xerr.CommerceNotFound)
	}
	var d model.Delivery
	if err := s.Table("delivery").Where("order_item_id = ? AND entitlement_id = ? AND delivery_type = 'FILE' AND unit_no = 1", item.ID, ent.ID).Take(&d).Error; err != nil {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	var binding model.ProductAsset
	if err := s.Table("product_asset").Where("id = ? AND sku_id = ?", ent.ProductAssetID, item.SKUID).Take(&binding).Error; err != nil {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	if e.Resource == nil {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	call, cancel := context.WithTimeout(ctx, assetSignTimeout)
	defer cancel()
	res, err := e.Resource.SignCommerceAsset(call, &rv1.SignCommerceAssetRequest{AttachId: binding.AttachID.Int64(), ResourceVersion: binding.ResourceVersion, EntitlementId: ent.ID.Int64(), BuyerId: s.Actor.UserID, Expires: 60})
	if err != nil || res.GetUrl() == "" || res.GetExpiresIn() != 60 {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	now := domain.Now()
	q := s.Live("entitlement").
		Where("id = ? AND buyer_id = ? AND status = 1", ent.ID, s.Actor.UserID).
		Updates(map[string]any{
			"download_count":      gorm.Expr("download_count + 1"),
			"first_downloaded_at": gorm.Expr("COALESCE(first_downloaded_at, ?)", now),
			"update_user":         s.Actor.UserID,
			"update_time":         now,
		})
	if q.Error != nil {
		return nil, q.Error
	}
	if q.RowsAffected != 1 {
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	return &v1.DownloadResult{Url: res.Url, ExpiresIn: 60, DisplayName: binding.DisplayName}, nil
}
