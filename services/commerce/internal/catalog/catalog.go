// Package catalog 管理类目、商品、SKU与成交条件修订，不修改历史快照。
package catalog

import (
	"context"
	"errors"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"gorm.io/gorm"
)

// Files 是受控Resource验证边界，未装配时拒绝封面和FILE发布。
type Files interface {
	// ValidateCover 复核公开封面用途。
	ValidateCover(context.Context, snowflake.ID) error
	// ValidateBinding 复核不可变私有资料版本。
	ValidateBinding(context.Context, model.ProductAsset) error
	// PrepareFile 托管附件并生成不可变资料绑定字段。
	PrepareFile(context.Context, snowflake.ID) (*model.ProductAsset, error)
}

// DirectPayChecker 判断当前租户是否已开启商品在线直付且存在可用支付方式。
type DirectPayChecker interface {
	DirectPayAvailable(context.Context) (bool, error)
}

// BalancePayChecker 查询当前租户统一支付平台是否允许使用站内余额购买商品。
type BalancePayChecker interface {
	BalancePayAllowed(context.Context) (bool, error)
}

// Service 持有目录依赖，所有写操作在本地事务内检查CAS。
type Service struct {
	// DB 是商城连接池。
	DB *gorm.DB
	// Tenant 是唯一经营租户。
	Tenant string
	// Files 提供事务外的资料有效性复核。
	Files Files
	// Providers 核验可信交付方的目录和销售开关。
	Providers servicefulfillment.Providers
	// DirectPay 可选检查当前租户直付可用性，未装配时按未开启直付处理。
	DirectPay DirectPayChecker
	// BalancePay 可选检查当前租户站内余额支付开关，未装配时向后兼容默认允许。
	BalancePay BalancePayChecker
}

var codePattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func textOK(v string, max int) bool {
	return strings.TrimSpace(v) != "" && utf8.ValidString(v) && utf8.RuneCountInString(v) <= max
}
func version(raw string) (int64, error) { return domain.ParsePositive(raw) }
func mutation(id snowflake.ID, lock, sale int64) *v1.MutationResult {
	r := &v1.MutationResult{Id: id.String(), LockVersion: strconv.FormatInt(lock, 10)}
	if sale > 0 {
		r.SaleRevision = strconv.FormatInt(sale, 10)
	}
	return r
}
func checkCAS(actual int64, raw string) error {
	v, e := version(raw)
	if e != nil {
		return e
	}
	if actual != v || v == math.MaxInt64 {
		return domain.Fail(xerr.CommerceConflict)
	}
	return nil
}

// ParentShare 以共享行锁按商品、SKU固定锁序锁定父级，供只读校验和子表写入使用。
func ParentShare(ctx context.Context, s *domain.Session, id snowflake.ID, admin bool) (*model.Product, *model.SKU, error) {
	return parentWithLock(ctx, s, id, admin, domain.LockShare)
}

// Parent 默认以共享行锁锁定商品父级与SKU（等价于 ParentShare），避免只读校验阻塞并发下单。
func Parent(ctx context.Context, s *domain.Session, id snowflake.ID, admin bool) (*model.Product, *model.SKU, error) {
	return ParentShare(ctx, s, id, admin)
}

// ParentForUpdate 以排他行锁按商品、SKU固定锁序锁定父级，供需要更新商品或SKU的调用方使用，防止 FOR SHARE -> UPDATE 锁升级死锁。
func ParentForUpdate(ctx context.Context, s *domain.Session, id snowflake.ID, admin bool) (*model.Product, *model.SKU, error) {
	return parentWithLock(ctx, s, id, admin, domain.Lock)
}

func parentWithLock(ctx context.Context, s *domain.Session, id snowflake.ID, admin bool, lockFn func(*gorm.DB) *gorm.DB) (*model.Product, *model.SKU, error) {
	var sku model.SKU
	if e := s.Live("sku").Where("id = ?", id).Take(&sku).Error; e != nil {
		return nil, nil, e
	}
	q := s.Live("product").Where("id = ?", sku.ProductID)
	if admin {
		q = domain.CatalogScope(ctx, q)
	}
	var p model.Product
	if e := lockFn(q).Take(&p).Error; e != nil {
		return nil, nil, e
	}
	q = s.Live("sku").Where("id = ? AND product_id = ?", id, p.ID)
	if e := lockFn(q).Take(&sku).Error; e != nil {
		return nil, nil, e
	}
	return &p, &sku, nil
}

// Saleable 检查同租户当前类目、商品和规格，不授予后台访问权限。
func Saleable(ctx context.Context, s *domain.Session, p *model.Product, sku *model.SKU) error {
	if p.Status != model.ProductPublished || sku.Status != model.SKUEnabled || sku.PointsPrice <= 0 {
		return domain.Fail(xerr.CommerceNotSaleable)
	}
	var c model.Category
	if e := s.Live("category").Where("id = ? AND status = 1", p.CategoryID).Take(&c).Error; e != nil {
		if errors.Is(e, gorm.ErrRecordNotFound) {
			return domain.Fail(xerr.CommerceNotSaleable)
		}
		return e
	}
	return nil
}

// SaveCategory 创建或CAS编辑类目，锁定整棵有界树拒绝并发环。
func (c Service) SaveCategory(ctx context.Context, r *v1.SaveCategoryRequest) (*v1.MutationResult, error) {
	if r == nil || !textOK(r.Name, 100) || (r.Status != 1 && r.Status != 2) {
		return nil, domain.Invalid()
	}
	parent, e := domain.OptionalID(r.ParentId)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	var row model.Category
	e = s.Transaction(ctx, func(tx *domain.Session) error {
		if r.Id == "" {
			row = model.Category{}
			if !domain.AllowsCreate(ctx, tx.Actor.DeptID, tx.Actor.UserID) {
				return domain.Fail(xerr.CommerceScopeUnavailable)
			}
		}
		var tree []model.Category
		if e := domain.Lock(tx.Live("category").Order("id").Limit(1001)).Find(&tree).Error; e != nil {
			return e
		}
		if len(tree) > 1000 {
			return domain.Invalid()
		}
		if r.Id != "" {
			id, e := domain.ID(r.Id)
			if e != nil {
				return e
			}
			if e := domain.CatalogScope(ctx, tx.Live("category")).Where("id = ?", id).Take(&row).Error; e != nil {
				return e
			}
			if e := checkCAS(row.LockVersion, r.LockVersion); e != nil {
				return e
			}
		} else if r.LockVersion != "" || len(tree) >= 1000 {
			return domain.Invalid()
		}
		seen := map[snowflake.ID]bool{}
		if row.ID > 0 {
			seen[row.ID] = true
		}
		next := parent
		for next != nil {
			if seen[*next] {
				return domain.Invalid()
			}
			seen[*next] = true
			var p model.Category
			if e := domain.CatalogScope(ctx, tx.Live("category")).Where("id = ? AND status = 1", *next).Take(&p).Error; e != nil {
				return e
			}
			next = p.ParentID
		}
		if row.ID > 0 && r.Status == 2 {
			for _, ref := range []struct{ table, col string }{{"category", "parent_id"}, {"product", "category_id"}} {
				var n int64
				if e := tx.Live(ref.table).Where(ref.col+" = ?", row.ID).Count(&n).Error; e != nil {
					return e
				}
				if n > 0 {
					return domain.Fail(xerr.CommerceDeleteForbidden)
				}
			}
		}
		row.Name, row.ParentID, row.Sort = strings.TrimSpace(r.Name), parent, r.Sort
		if row.ID == 0 {
			if e := tx.Insert(ctx, &row); e != nil {
				return e
			}
			if r.Status == 2 {
				if e := tx.Live("category").Where("id = ?", row.ID).Updates(tx.Updates(map[string]any{"status": 2})).Error; e != nil {
					return e
				}
			}
			return nil
		}
		row.Status = int16(r.Status)
		if e := persistence.New(tx.DB, tx.Tenant).UpdateCatalog(ctx, &row); e != nil {
			return e
		}
		row.LockVersion++
		return nil
	})
	if e != nil {
		return nil, e
	}
	return mutation(row.ID, row.LockVersion, 0), nil
}

func validateCardUsage(deliveryType, buttonText, redeemURL, usageGuide string) (string, string, string, error) {
	btn := strings.TrimSpace(buttonText)
	rawURL := strings.TrimSpace(redeemURL)
	guide := strings.ReplaceAll(strings.ReplaceAll(usageGuide, "\r\n", "\n"), "\r", "\n")
	guide = strings.TrimSpace(guide)

	if deliveryType != model.DeliveryCard && (btn != "" || rawURL != "") {
		return "", "", "", domain.Invalid()
	}

	if !utf8.ValidString(btn) || strings.IndexFunc(btn, unicode.IsControl) >= 0 || utf8.RuneCountInString(btn) > 40 {
		return "", "", "", domain.Invalid()
	}
	if !utf8.ValidString(rawURL) || strings.IndexFunc(rawURL, unicode.IsControl) >= 0 || len(rawURL) > 500 {
		return "", "", "", domain.Invalid()
	}
	if rawURL != "" {
		sample := strings.ReplaceAll(rawURL, "{code}", "sample")
		u, err := url.Parse(sample)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", "", "", domain.Invalid()
		}
	}
	if !utf8.ValidString(guide) || strings.IndexFunc(guide, func(r rune) bool { return r != '\n' && unicode.IsControl(r) }) >= 0 ||
		utf8.RuneCountInString(guide) > 4000 || len(guide) > 16000 {
		return "", "", "", domain.Invalid()
	}
	return btn, rawURL, guide, nil
}

func productFields(ctx context.Context, r *v1.SaveProductRequest) (model.Product, error) {
	if r == nil || !textOK(r.Name, 200) || !utf8.ValidString(r.Description) || strings.ContainsRune(r.Description, 0) || utf8.RuneCountInString(r.Description) > 20000 || len(r.Description) > 65535 ||
		(r.DeliveryType != model.DeliveryCard && r.DeliveryType != model.DeliveryFile && r.DeliveryType != model.DeliveryService) {
		return model.Product{}, domain.Invalid()
	}
	usageBtn, usageURL, usageGuide, e := validateCardUsage(r.DeliveryType, r.UsageButtonText, r.RedeemUrl, r.UsageGuide)
	if e != nil {
		return model.Product{}, e
	}
	highlights, mode, notice, e := productNotices(r.Highlights, r.NoticeMode, r.ExchangeNotice)
	if e != nil {
		return model.Product{}, e
	}
	category, e := domain.ID(r.CategoryId)
	if e != nil {
		return model.Product{}, e
	}
	cover, e := domain.OptionalID(r.CoverAttachId)
	if e != nil {
		return model.Product{}, e
	}
	var cardFormatJSON string
	if r.DeliveryType != model.DeliveryCard {
		if hasNonEmptyCardFormatProto(r.CardFormat) {
			return model.Product{}, domain.Invalid()
		}
	} else {
		spec, err := CardFormatFromProto(r.CardFormat)
		if err != nil {
			return model.Product{}, err
		}
		cardFormatJSON, err = MarshalCardFormatJSON(spec)
		if err != nil {
			return model.Product{}, err
		}
	}
	return model.Product{CategoryID: category, Code: r.Code, Name: strings.TrimSpace(r.Name),
		DeliveryType: r.DeliveryType, Description: r.Description, CoverAttachID: cover, Sort: r.Sort,
		UsageButtonText: usageBtn, RedeemURL: usageURL, UsageGuide: usageGuide,
		Highlights: highlights, NoticeMode: mode, ExchangeNotice: notice, Refundable: r.Refundable,
		CardFormatJSON: cardFormatJSON}, nil
}

// ResolveEffectiveCoverID 解析规格生效封面附件 ID：SKU 专属封面优先，否则回退所属商品主图。
func ResolveEffectiveCoverID(productCover, skuCover *snowflake.ID) *snowflake.ID {
	if skuCover != nil && *skuCover > 0 {
		id := *skuCover
		return &id
	}
	if productCover != nil && *productCover > 0 {
		id := *productCover
		return &id
	}
	return nil
}

func (c Service) validateProductCover(ctx context.Context, id *snowflake.ID) error {
	if id == nil {
		return nil
	}
	if c.Files == nil {
		return domain.Fail(xerr.CommerceFileUnavailable)
	}
	return c.Files.ValidateCover(ctx, *id)
}

// SaveProduct 维护不可变编码与类型，白名单更新同时推进全部SKU成交修订。
func (c Service) SaveProduct(ctx context.Context, r *v1.SaveProductRequest) (*v1.MutationResult, error) {
	fields, e := productFields(ctx, r)
	if e != nil {
		return nil, e
	}
	if !codePattern.MatchString(fields.Code) {
		return nil, domain.Invalid()
	}
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	var categoryRow model.Category
	if e := domain.CatalogScope(ctx, s.Live("category")).Where("id = ? AND status = 1", fields.CategoryID).Take(&categoryRow).Error; e != nil {
		return nil, e
	}
	if r.Id != "" {
		id, e := domain.ID(r.Id)
		if e != nil {
			return nil, e
		}
		var old model.Product
		if e := domain.CatalogScope(ctx, s.Live("product")).Where("id = ?", id).Take(&old).Error; e != nil {
			return nil, e
		}
		if e := checkCAS(old.LockVersion, r.LockVersion); e != nil {
			return nil, e
		}
	}
	if e := c.validateProductCover(ctx, fields.CoverAttachID); e != nil {
		return nil, e
	}
	var row model.Product
	e = s.Transaction(ctx, func(tx *domain.Session) error {
		if r.Id == "" {
			row = model.Product{}
		}
		if r.Id != "" {
			id, e := domain.ID(r.Id)
			if e != nil {
				return e
			}
			if e := domain.Lock(domain.CatalogScope(ctx, tx.Live("product")).Where("id = ?", id)).Take(&row).Error; e != nil {
				return e
			}
			if e := checkCAS(row.LockVersion, r.LockVersion); e != nil {
				return e
			}
			if row.Code != r.Code || row.DeliveryType != r.DeliveryType {
				return domain.Invalid()
			}
		} else if r.LockVersion != "" {
			return domain.Invalid()
		}
		row.CategoryID, row.Name, row.Description, row.CoverAttachID, row.Sort = fields.CategoryID, fields.Name, fields.Description, fields.CoverAttachID, fields.Sort
		row.Code, row.DeliveryType = fields.Code, fields.DeliveryType
		row.UsageButtonText, row.RedeemURL, row.UsageGuide = fields.UsageButtonText, fields.RedeemURL, fields.UsageGuide
		row.Refundable = fields.Refundable
		if row.ID == 0 || r.CardFormat != nil {
			row.CardFormatJSON = fields.CardFormatJSON
		}
		// 旧版提交缺少新版字段时保留现有设置。
		if row.ID == 0 || r.NoticeMode != "" || r.ExchangeNotice != "" || r.Highlights != nil {
			row.Highlights, row.NoticeMode, row.ExchangeNotice = fields.Highlights, fields.NoticeMode, fields.ExchangeNotice
		}
		if row.ID == 0 {
			return tx.Insert(ctx, &row)
		}
		if e := persistence.New(tx.DB, tx.Tenant).UpdateCatalog(ctx, &row); e != nil {
			return e
		}
		row.LockVersion++
		return BumpSKUs(ctx, tx, row.ID)
	})
	if domain.Duplicate(e) {
		e = domain.Fail(xerr.CommerceCodeDuplicate)
	}
	if e != nil {
		return nil, e
	}
	return mutation(row.ID, row.LockVersion, 0), nil
}

// BumpSKUs 在商品锁内按ID顺序推进所有有效规格成交修订并校验溢出。
func BumpSKUs(ctx context.Context, s *domain.Session, product snowflake.ID) error {
	var rows []model.SKU
	if e := domain.Lock(s.Live("sku").Where("product_id = ?", product).Order("id")).Find(&rows).Error; e != nil {
		return e
	}
	for _, r := range rows {
		if r.SaleRevision == math.MaxInt64 {
			return domain.Fail(xerr.CommerceArithmeticInvalid)
		}
		q := s.Live("sku").Where("id = ? AND sale_revision = ?", r.ID, r.SaleRevision).Updates(s.Updates(map[string]any{"sale_revision": r.SaleRevision + 1}))
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
	}
	return nil
}

// SaveSKU 创建或CAS编辑规格，每次修改推进独立的成交修订。
func (c Service) SaveSKU(ctx context.Context, r *v1.SaveSKURequest) (*v1.MutationResult, error) {
	if r == nil || !codePattern.MatchString(r.Code) || !textOK(r.Name, 200) || (r.Status != 1 && r.Status != 2) {
		return nil, domain.Invalid()
	}
	product, e := domain.ID(r.ProductId)
	if e != nil {
		return nil, e
	}
	price, e := domain.ParsePositive(r.PointsPrice)
	if e != nil {
		return nil, e
	}
	coverID, e := domain.OptionalID(r.GetCoverAttachId())
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	var before model.Product
	if e := domain.CatalogScope(ctx, s.Live("product")).Where("id = ?", product).Take(&before).Error; e != nil {
		return nil, e
	}
	skuDelivery, e := validateSKUDeliveryFields(before.DeliveryType, skuDeliveryInput{
		usageButtonText: r.UsageButtonText,
		redeemURL:       r.RedeemUrl,
		usageGuideMode:  r.UsageGuideMode,
		usageGuide:      r.UsageGuide,
		noticeMode:      r.NoticeMode,
		exchangeNotice:  r.ExchangeNotice,
		cardFormatMode:  r.CardFormatMode,
		cardFormat:      r.CardFormat,
	})
	if e != nil {
		return nil, e
	}
	if e := c.validateProductCover(ctx, coverID); e != nil {
		return nil, e
	}
	sale := before.Status == 2 && r.Status == 1
	binding, e := c.prepareBinding(ctx, before.DeliveryType, r.ProviderCode, r.EntitlementVersionId, sale)
	if e != nil {
		return nil, e
	}
	var row model.SKU
	e = s.Transaction(ctx, func(tx *domain.Session) error {
		if r.Id == "" {
			row = model.SKU{}
		}
		var p model.Product
		if e := domain.Lock(domain.CatalogScope(ctx, tx.Live("product")).Where("id = ?", product)).Take(&p).Error; e != nil {
			return e
		}
		if p.DeliveryType != before.DeliveryType || (binding != nil && !sale && p.Status == 2 && r.Status == 1) {
			return domain.Fail(xerr.CommerceSaleChanged)
		}
		if r.Id != "" {
			id, e := domain.ID(r.Id)
			if e != nil {
				return e
			}
			if e := domain.Lock(tx.Live("sku").Where("id = ? AND product_id = ?", id, product)).Take(&row).Error; e != nil {
				return e
			}
			if e := checkCAS(row.LockVersion, r.LockVersion); e != nil {
				return e
			}
			if row.Code != r.Code || row.SaleRevision == math.MaxInt64 {
				return domain.Invalid()
			}
		} else {
			if r.LockVersion != "" {
				return domain.Invalid()
			}
			var n int64
			if e := tx.Live("sku").Where("product_id = ?", product).Count(&n).Error; e != nil {
				return e
			}
			if n >= 100 {
				return domain.Invalid()
			}
		}
		row.ProductID, row.Code, row.Name, row.PointsPrice, row.Sort = product, r.Code, strings.TrimSpace(r.Name), price, r.Sort
		row.CoverAttachID = coverID
		row.UsageButtonText, row.RedeemURL = skuDelivery.usageButtonText, skuDelivery.redeemURL
		row.UsageGuideMode, row.UsageGuide = skuDelivery.usageGuideMode, skuDelivery.usageGuide
		row.NoticeMode, row.ExchangeNotice = skuDelivery.noticeMode, skuDelivery.exchangeNotice
		row.CardFormatMode, row.CardFormatJSON = skuDelivery.cardFormatMode, skuDelivery.cardFormatJSON
		if row.ID == 0 {
			if e := tx.Insert(ctx, &row); e != nil {
				return e
			}
			if r.Status == 2 {
				if e := tx.Live("sku").Where("id = ?", row.ID).Updates(tx.Updates(map[string]any{"status": 2})).Error; e != nil {
					return e
				}
			}
			return saveServiceBinding(ctx, tx, row.ID, binding)
		}
		row.Status = int16(r.Status)
		if e := persistence.New(tx.DB, tx.Tenant).UpdateCatalog(ctx, &row); e != nil {
			return e
		}
		q := tx.Live("sku").Where("id = ? AND sale_revision = ?", row.ID, row.SaleRevision).Updates(tx.Updates(map[string]any{"sale_revision": row.SaleRevision + 1}))
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceConflict)
		}
		row.LockVersion++
		row.SaleRevision++
		return saveServiceBinding(ctx, tx, row.ID, binding)
	})
	if domain.Duplicate(e) {
		e = domain.Fail(xerr.CommerceCodeDuplicate)
	}
	if e != nil {
		return nil, e
	}
	return mutation(row.ID, row.LockVersion, row.SaleRevision), nil
}

// SetProductStatus 上架前复核类目、有效规格与每个FILE绑定，事务内推进修订。
func (c Service) SetProductStatus(ctx context.Context, r *v1.SetProductStatusRequest) (*v1.MutationResult, error) {
	if r == nil || (r.Status != 2 && r.Status != 3) {
		return nil, domain.Invalid()
	}
	id, e := domain.ID(r.Id)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	// 外部复核在事务外完成，事务内检查同一绑定集合未变化。
	bindings := map[snowflake.ID]snowflake.ID{}
	var before model.Product
	if e := domain.CatalogScope(ctx, s.Live("product")).Where("id = ?", id).Take(&before).Error; e != nil {
		return nil, e
	}
	if r.Status == 2 && before.DeliveryType == model.DeliveryFile {
		if c.Files == nil {
			return nil, domain.Fail(xerr.CommerceFileUnavailable)
		}
		var skus []model.SKU
		if e := s.Live("sku").Where("product_id = ? AND status = 1", id).Find(&skus).Error; e != nil {
			return nil, e
		}
		for _, sku := range skus {
			var a model.ProductAsset
			if e := s.Table("product_asset").Where("sku_id = ?", sku.ID).Order("version DESC").Take(&a).Error; e != nil {
				return nil, domain.Fail(xerr.CommerceFileUnavailable)
			}
			if e := c.Files.ValidateBinding(ctx, a); e != nil {
				return nil, e
			}
			bindings[sku.ID] = a.ID
		}
	}
	serviceRevisions, e := c.publishableServices(ctx, s, &before, r.Status == 2)
	if e != nil {
		return nil, e
	}
	var row model.Product
	e = s.Transaction(ctx, func(tx *domain.Session) error {
		if e := domain.Lock(domain.CatalogScope(ctx, tx.Live("product")).Where("id = ?", id)).Take(&row).Error; e != nil {
			return e
		}
		if e := checkCAS(row.LockVersion, r.LockVersion); e != nil {
			return e
		}
		if r.Status == 2 {
			var cat model.Category
			if e := domain.Lock(tx.Live("category").Where("id = ? AND status = 1", row.CategoryID)).Take(&cat).Error; e != nil {
				return domain.Fail(xerr.CommerceNotSaleable)
			}
			var skus []model.SKU
			if e := domain.Lock(tx.Live("sku").Where("product_id = ? AND status = 1", id).Order("id")).Find(&skus).Error; e != nil {
				return e
			}
			if len(skus) == 0 {
				return domain.Fail(xerr.CommerceNotSaleable)
			}
			for _, sku := range skus {
				if row.DeliveryType == model.DeliveryService && serviceRevisions[sku.ID] != sku.SaleRevision {
					return domain.Fail(xerr.CommerceSaleChanged)
				}
				if row.DeliveryType == model.DeliveryFile {
					var a model.ProductAsset
					if e := tx.Table("product_asset").Where("sku_id = ?", sku.ID).Order("version DESC").Take(&a).Error; e != nil || bindings[sku.ID] != a.ID {
						return domain.Fail(xerr.CommerceFileUnavailable)
					}
				}
			}
		}
		row.Status = int16(r.Status)
		if e := persistence.New(tx.DB, tx.Tenant).UpdateCatalog(ctx, &row); e != nil {
			return e
		}
		row.LockVersion++
		return BumpSKUs(ctx, tx, id)
	})
	if e != nil {
		return nil, e
	}
	return mutation(row.ID, row.LockVersion, 0), nil
}

// Delete 仅对无引用对象执行CAS逻辑删除，保留编码。
func (c Service) Delete(ctx context.Context, kind string, r *v1.DeleteRequest) (*v1.MutationResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	id, e := domain.ID(r.Id)
	if e != nil {
		return nil, e
	}
	v, e := version(r.LockVersion)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	var entity any
	switch kind {
	case "category":
		entity = &model.Category{ID: id, TenantID: s.Tenant, LockVersion: v}
	case "product":
		entity = &model.Product{ID: id, TenantID: s.Tenant, LockVersion: v}
	case "sku":
		entity = &model.SKU{ID: id, TenantID: s.Tenant, LockVersion: v}
	default:
		return nil, domain.Invalid()
	}
	e = s.Transaction(ctx, func(tx *domain.Session) error { return persistence.New(tx.DB, tx.Tenant).DeleteCatalog(ctx, entity) })
	if errors.Is(e, persistence.ErrReference) {
		e = domain.Fail(xerr.CommerceDeleteForbidden)
	}
	if e != nil {
		return nil, e
	}
	return mutation(id, v+1, 0), nil
}

// ListCategories 返回有界稳定类目树的扁平节点。
func (c Service) ListCategories(ctx context.Context, buyer bool) (*v1.CategoryList, error) {
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	q := s.Live("category")
	if buyer {
		q = q.Where("status = 1")
	} else {
		q = domain.CatalogScope(ctx, q)
	}
	var rows []model.Category
	if e := q.Order("sort,id").Limit(1001).Find(&rows).Error; e != nil {
		return nil, e
	}
	if len(rows) > 1000 {
		return nil, domain.Invalid()
	}
	productCounts := map[snowflake.ID]int32{}
	if len(rows) > 0 {
		var counts []struct {
			CategoryID snowflake.ID
			Count      int32
		}
		pq := s.Live("product")
		if buyer {
			pq = saleQuery(s, pq, c.salesProviderCodes(ctx))
		} else {
			pq = domain.CatalogScope(ctx, pq)
		}
		if e := pq.
			Select("category_id, COUNT(*) AS count").
			Group("category_id").
			Scan(&counts).Error; e != nil {
			return nil, e
		}
		for _, item := range counts {
			productCounts[item.CategoryID] = item.Count
		}
	}
	out := &v1.CategoryList{Records: []*v1.Category{}}
	for _, r := range rows {
		a := &v1.Category{Id: r.ID.String(), Name: r.Name, Sort: r.Sort, Status: int32(r.Status), LockVersion: strconv.FormatInt(r.LockVersion, 10), ProductCount: productCounts[r.ID]}
		if r.ParentID != nil {
			a.ParentId = r.ParentID.String()
		}
		out.Records = append(out.Records, a)
	}
	return out, nil
}

func productVO(r model.Product) *v1.Product {
	p := &v1.Product{Id: r.ID.String(), CategoryId: r.CategoryID.String(), Code: r.Code, Name: r.Name, DeliveryType: r.DeliveryType, Description: r.Description, Sort: r.Sort, Status: int32(r.Status), LockVersion: strconv.FormatInt(r.LockVersion, 10), UsageButtonText: r.UsageButtonText, RedeemUrl: r.RedeemURL, UsageGuide: r.UsageGuide, Refundable: r.Refundable}
	p.Highlights, p.NoticeMode, p.ExchangeNotice = r.Highlights, r.NoticeMode, r.ExchangeNotice
	if r.DeliveryType == model.DeliveryCard || r.CardFormatJSON != "" {
		spec, err := ParseCardFormatJSON(r.CardFormatJSON)
		if err != nil {
			spec = CardFormatSpec{Mode: model.CardFormatPlain}
		}
		p.CardFormat = spec.ToProto()
	}
	if r.CoverAttachID != nil {
		p.CoverAttachId = r.CoverAttachID.String()
		p.CoverUrl = CoverURL(*r.CoverAttachID)
	}
	return p
}

func saleQuery(s *domain.Session, q *gorm.DB, sales []string) *gorm.DB {
	return q.Where(`status = 2
		AND category_id IN (SELECT id FROM blade_commerce_category WHERE tenant_id = ? AND is_deleted = 0 AND status = 1)
		AND id IN (
			SELECT sku.product_id FROM blade_commerce_sku sku
			WHERE sku.tenant_id = ? AND sku.is_deleted = 0 AND sku.status = 1
			AND (
				blade_commerce_product.delivery_type = 'CARD'
				OR (blade_commerce_product.delivery_type = 'FILE' AND EXISTS (SELECT 1 FROM blade_commerce_product_asset pa WHERE pa.tenant_id = sku.tenant_id AND pa.sku_id = sku.id))
				OR (blade_commerce_product.delivery_type = 'SERVICE' AND EXISTS (SELECT 1 FROM blade_commerce_service_binding sb WHERE sb.tenant_id = sku.tenant_id AND sb.sku_id = sku.id AND sb.provider_code IN ?))
			)
		)`, s.Tenant, s.Tenant, sales)
}

func buyerPointsBalance(s *domain.Session) (int64, bool, error) {
	var acc model.AssetAccount
	err := s.Live("asset_account").Where("owner_id = ? AND asset_type = 'POINTS'", s.Actor.UserID).Take(&acc).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, true, nil
	}
	if err != nil {
		return 0, false, err
	}
	return acc.Available, acc.Status == model.AccountActive, nil
}

func (c Service) directPayAvailable(ctx context.Context) (bool, error) {
	if c.DirectPay == nil {
		return false, nil
	}
	ok, err := c.DirectPay.DirectPayAvailable(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		// 直付开关短暂不可读时安全退回余额过滤，避免货架查询整体失败。
		return false, nil
	}
	return ok, nil
}

func (c Service) balancePayAllowed(ctx context.Context) (bool, error) {
	if c.BalancePay == nil {
		return true, nil
	}
	allowed, err := c.BalancePay.BalancePayAllowed(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, err
	}
	return allowed, nil
}

func redeemableProductPredicate(tenant string, available int64, ignoreBalance bool, sales []string) (string, []any) {
	args := []any{tenant}
	priceClause := "sku.points_price > 0"
	if !ignoreBalance {
		priceClause += " AND sku.points_price <= ?"
		args = append(args, available)
	}
	serviceClause := "1 = 0"
	if len(sales) > 0 {
		serviceClause = "(blade_commerce_product.delivery_type = 'SERVICE' AND EXISTS (SELECT 1 FROM blade_commerce_service_binding sb WHERE sb.tenant_id = sku.tenant_id AND sb.sku_id = sku.id AND sb.provider_code IN ?))"
		args = append(args, sales)
	}
	expr := `EXISTS (
		SELECT 1 FROM blade_commerce_sku sku
		WHERE sku.tenant_id = ? AND sku.product_id = blade_commerce_product.id
		  AND sku.is_deleted = 0 AND sku.status = 1 AND ` + priceClause + `
		  AND (
			(blade_commerce_product.delivery_type = 'CARD' AND EXISTS (SELECT 1 FROM blade_commerce_card c WHERE c.tenant_id = sku.tenant_id AND c.sku_id = sku.id AND c.is_deleted = 0 AND c.status = 1))
			OR (blade_commerce_product.delivery_type = 'FILE' AND EXISTS (SELECT 1 FROM blade_commerce_product_asset pa WHERE pa.tenant_id = sku.tenant_id AND pa.sku_id = sku.id))
			OR ` + serviceClause + `
		  )
	)`
	return expr, args
}

func (c Service) filterRedeemableServiceProducts(ctx context.Context, s *domain.Session, candidates []model.Product, available int64, ignoreBalance bool, sales []string) ([]model.Product, error) {
	serviceIDs := make([]snowflake.ID, 0)
	for _, p := range candidates {
		if p.DeliveryType == model.DeliveryService {
			serviceIDs = append(serviceIDs, p.ID)
		}
	}
	if len(serviceIDs) == 0 || len(sales) == 0 {
		return candidates, nil
	}
	skuQ := s.Live("sku").Where("product_id IN ? AND status = 1 AND points_price > 0", serviceIDs)
	if !ignoreBalance {
		skuQ = skuQ.Where("points_price <= ?", available)
	}
	var skus []model.SKU
	if err := skuQ.Order("sort,id").Find(&skus).Error; err != nil {
		return nil, err
	}
	skuIDs := make([]snowflake.ID, 0, len(skus))
	skusByProduct := make(map[snowflake.ID][]model.SKU, len(serviceIDs))
	for _, sku := range skus {
		skuIDs = append(skuIDs, sku.ID)
		skusByProduct[sku.ProductID] = append(skusByProduct[sku.ProductID], sku)
	}
	bindings := make(map[snowflake.ID]model.ServiceBinding, len(skuIDs))
	if len(skuIDs) > 0 {
		var rows []model.ServiceBinding
		if err := s.Table("service_binding").Where("sku_id IN ? AND provider_code IN ?", skuIDs, sales).Find(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			bindings[row.SKUID] = row
		}
	}

	type versionKey struct {
		left, right string
	}
	vpnSeen := make(map[versionKey]struct{})
	vpnItems := make([]*fv1.PreviewPurchaseBatchItem, 0)
	otherSeen := make(map[versionKey]struct{})
	otherKeys := make([]versionKey, 0)
	for _, p := range candidates {
		if p.DeliveryType != model.DeliveryService {
			continue
		}
		pid := p.ID.String()
		for _, sku := range skusByProduct[p.ID] {
			binding, ok := bindings[sku.ID]
			if !ok {
				continue
			}
			if binding.ProviderCode == config.VPNProviderCode {
				if fulfillment.ValidateVersionRef(binding.VersionID) != nil {
					continue
				}
				k := versionKey{left: pid, right: binding.VersionID}
				if _, exists := vpnSeen[k]; !exists {
					vpnSeen[k] = struct{}{}
					vpnItems = append(vpnItems, &fv1.PreviewPurchaseBatchItem{
						ProductId: pid,
						VersionId: binding.VersionID,
						Quantity:  1,
					})
				}
				continue
			}
			k := versionKey{left: binding.ProviderCode, right: binding.VersionID}
			if _, exists := otherSeen[k]; !exists {
				otherSeen[k] = struct{}{}
				otherKeys = append(otherKeys, k)
			}
		}
	}

	buyerID := strconv.FormatInt(s.Actor.UserID, 10)
	vpnEligible := make(map[versionKey]bool, len(vpnItems))
	if len(vpnItems) > 0 {
		results, err := c.Providers.PreviewVPNPurchaseBatch(ctx, buyerID, vpnItems)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		} else {
			for _, res := range results {
				if res != nil && res.GetEligible() && res.GetReason() == "" {
					vpnEligible[versionKey{left: res.GetProductId(), right: res.GetVersionId()}] = true
				}
			}
		}
	}

	otherEligible := make(map[versionKey]bool, len(otherKeys))
	for _, k := range otherKeys {
		version, err := c.Providers.VerifyVersion(ctx, k.left, k.right)
		if err != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil && version != nil && version.GetMaxQuantity() >= 1 {
			otherEligible[k] = true
		}
	}

	kept := make([]model.Product, 0, len(candidates))
	for _, p := range candidates {
		if p.DeliveryType != model.DeliveryService {
			kept = append(kept, p)
			continue
		}
		redeemable := false
		pid := p.ID.String()
		for _, sku := range skusByProduct[p.ID] {
			binding, ok := bindings[sku.ID]
			if !ok {
				continue
			}
			if binding.ProviderCode == config.VPNProviderCode {
				if vpnEligible[versionKey{left: pid, right: binding.VersionID}] {
					redeemable = true
					break
				}
				continue
			}
			if otherEligible[versionKey{left: binding.ProviderCode, right: binding.VersionID}] {
				redeemable = true
				break
			}
		}
		if redeemable {
			kept = append(kept, p)
		}
	}
	return kept, nil
}

// ListProducts 返回管理或已登录买家的稳定商品分页。
func (c Service) ListProducts(ctx context.Context, r *v1.ProductListRequest, buyer bool) (*v1.ProductList, error) {
	if r == nil || utf8.RuneCountInString(r.Keyword) > 100 || r.Status < 0 || r.Status > 3 {
		return nil, domain.Invalid()
	}
	if !validateProductSortBy(r.SortBy, buyer) {
		return nil, domain.Invalid()
	}
	if buyer && (r.Status != 0 || r.AlertOnly) {
		return nil, domain.Invalid()
	}
	if !buyer && r.OnlyRedeemable {
		return nil, domain.Invalid()
	}
	if r.DeliveryType != "" && r.DeliveryType != model.DeliveryCard && r.DeliveryType != model.DeliveryFile && r.DeliveryType != model.DeliveryService {
		return nil, domain.Invalid()
	}
	page, size, e := domain.Page(r.Current, r.Size)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	q := s.Live("product")
	var sales []string
	var providers *v1.FulfillmentProviders
	if buyer {
		sales = c.salesProviderCodes(ctx)
		q = saleQuery(s, q, sales)
	} else {
		providers = c.Providers.List(ctx)
		sales = enabledProviderCodes(providers)
		q = domain.CatalogScope(ctx, q)
	}
	if r.DeliveryType != "" {
		q = q.Where("blade_commerce_product.delivery_type = ?", r.DeliveryType)
	}
	if r.CategoryId != "" {
		id, e := domain.ID(r.CategoryId)
		if e != nil {
			return nil, e
		}
		if r.IncludeDescendants {
			ids, e := collectDescendantCategoryIDs(ctx, s, id, buyer)
			if e != nil {
				return nil, e
			}
			q = q.Where("blade_commerce_product.category_id IN ?", ids)
		} else {
			q = q.Where("blade_commerce_product.category_id = ?", id)
		}
	}
	if kw := strings.TrimSpace(r.Keyword); kw != "" {
		like := "%" + kw + "%"
		if buyer {
			q = q.Where("(blade_commerce_product.name LIKE ? OR blade_commerce_product.code LIKE ?)", like, like)
		} else {
			q = q.Where(
				"(blade_commerce_product.name LIKE ? OR blade_commerce_product.code LIKE ? OR EXISTS (SELECT 1 FROM blade_commerce_sku sku WHERE sku.tenant_id = ? AND sku.product_id = blade_commerce_product.id AND sku.is_deleted = 0 AND (sku.name LIKE ? OR sku.code LIKE ?)))",
				like, like, s.Tenant, like, like,
			)
		}
	}
	if q.Error != nil {
		return nil, q.Error
	}
	out := &v1.ProductList{Current: page, Size: size, Records: []*v1.Product{}}
	if !buyer {
		statusCounts, err := queryProductStatusCounts(s, q, sales)
		if err != nil {
			return nil, err
		}
		out.StatusCounts = statusCounts
		if r.Status > 0 {
			q = q.Where("blade_commerce_product.status = ?", r.Status)
		}
		if r.AlertOnly {
			var alertExpr string
			var alertArgs []any
			q, alertExpr, alertArgs = applyProductHealthJoin(q, s.Tenant, sales)
			q = q.Where(alertExpr, alertArgs...)
		}
	}
	var rows []model.Product
	if buyer && r.OnlyRedeemable {
		directPayOK, err := c.directPayAvailable(ctx)
		if err != nil {
			return nil, err
		}
		balancePayEnabled, err := c.balancePayAllowed(ctx)
		if err != nil {
			return nil, err
		}
		if !directPayOK && !balancePayEnabled {
			return out, nil
		}
		available, active, err := buyerPointsBalance(s)
		if err != nil {
			return nil, err
		}
		if !balancePayEnabled {
			// 余额支付禁用时强制将有效可用余额归零，防止仍按积分余额放行非直付商品。
			available = 0
		}
		if !active || (!directPayOK && available <= 0) {
			return out, nil
		}
		pred, predArgs := redeemableProductPredicate(s.Tenant, available, directPayOK, sales)
		q = q.Where(pred, predArgs...)
		var serviceCount int64
		if err := q.Session(&gorm.Session{}).Where("blade_commerce_product.delivery_type = ?", model.DeliveryService).Count(&serviceCount).Error; err != nil {
			return nil, err
		}
		if serviceCount > 0 {
			var candidates []model.Product
			if e := applyProductSort(q.Session(&gorm.Session{}), s.Tenant, r.SortBy, buyer, sales).Find(&candidates).Error; e != nil {
				return nil, e
			}
			filtered, err := c.filterRedeemableServiceProducts(ctx, s, candidates, available, directPayOK, sales)
			if err != nil {
				return nil, err
			}
			out.Total = int64(len(filtered))
			offset := int(page-1) * int(size)
			if offset < len(filtered) {
				end := min(offset+int(size), len(filtered))
				rows = filtered[offset:end]
			}
		} else {
			if e := q.Session(&gorm.Session{}).Count(&out.Total).Error; e != nil {
				return nil, e
			}
			if e := applyProductSort(q.Session(&gorm.Session{}), s.Tenant, r.SortBy, buyer, sales).Offset(int(page-1) * int(size)).Limit(int(size)).Find(&rows).Error; e != nil {
				return nil, e
			}
		}
	} else {
		if e := q.Session(&gorm.Session{}).Count(&out.Total).Error; e != nil {
			return nil, e
		}
		if e := applyProductSort(q.Session(&gorm.Session{}), s.Tenant, r.SortBy, buyer, sales).Offset(int(page-1) * int(size)).Limit(int(size)).Find(&rows).Error; e != nil {
			return nil, e
		}
	}
	for _, p := range rows {
		out.Records = append(out.Records, productVO(p))
	}
	if buyer && len(rows) > 0 {
		policy, err := readShopPolicy(ctx, s)
		if err != nil {
			return nil, err
		}
		for i, p := range rows {
			out.Records[i].EffectiveExchangeNotice = mergeNotice(policy.EffectiveExchangeNotice, p.NoticeMode, p.ExchangeNotice)
		}
		if err := c.addBuyerSKUs(s, rows, out.Records, sales, policy); err != nil {
			return nil, err
		}
	} else if !buyer && len(rows) > 0 {
		if err := populateAdminProductHealth(s, rows, out.Records, providers); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func collectDescendantCategoryIDs(ctx context.Context, s *domain.Session, rootID snowflake.ID, buyer bool) ([]snowflake.ID, error) {
	cq := s.Live("category")
	if buyer {
		cq = cq.Where("status = 1")
	} else {
		cq = domain.CatalogScope(ctx, cq)
	}
	var cats []model.Category
	if e := cq.Select("id, parent_id").Limit(1001).Find(&cats).Error; e != nil {
		return nil, e
	}
	if len(cats) > 1000 {
		return nil, domain.Invalid()
	}
	children := make(map[snowflake.ID][]snowflake.ID, len(cats))
	for _, cat := range cats {
		if cat.ParentID != nil {
			children[*cat.ParentID] = append(children[*cat.ParentID], cat.ID)
		}
	}
	ids := make([]snowflake.ID, 0, 8)
	visited := map[snowflake.ID]bool{rootID: true}
	queue := []snowflake.ID{rootID}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		ids = append(ids, cur)
		for _, childID := range children[cur] {
			if !visited[childID] {
				visited[childID] = true
				queue = append(queue, childID)
			}
		}
	}
	return ids, nil
}

// GetProduct 同时返回当前可见商品及规格，不公开私有对象引用。
func (c Service) GetProduct(ctx context.Context, idRaw string, buyer bool) (*v1.ProductDetail, error) {
	id, e := domain.ID(idRaw)
	if e != nil {
		return nil, e
	}
	s, e := domain.Open(ctx, c.DB, c.Tenant)
	if e != nil {
		return nil, e
	}
	q := s.Live("product").Where("id = ?", id)
	var sales []string
	if buyer {
		sales = c.salesProviderCodes(ctx)
		q = saleQuery(s, q, sales)
	} else {
		q = domain.CatalogScope(ctx, q)
	}
	var p model.Product
	if e := q.Take(&p).Error; e != nil {
		return nil, e
	}
	q = s.Live("sku").Where("product_id = ?", id)
	if buyer {
		q = q.Where("status = 1")
	}
	var skus []model.SKU
	if e := q.Order("sort,id").Limit(101).Find(&skus).Error; e != nil {
		return nil, e
	}
	if len(skus) > 100 {
		return nil, domain.Invalid()
	}
	out := &v1.ProductDetail{Product: productVO(p), Skus: []*v1.SKU{}}
	policy, e := readShopPolicy(ctx, s)
	if e != nil {
		return nil, e
	}
	if buyer {
		out.Product.EffectiveExchangeNotice = mergeNotice(policy.EffectiveExchangeNotice, p.NoticeMode, p.ExchangeNotice)
	}
	if len(skus) == 0 {
		return out, nil
	}
	skuIDs := make([]snowflake.ID, 0, len(skus))
	for _, sku := range skus {
		skuIDs = append(skuIDs, sku.ID)
	}

	var cardCounts map[snowflake.ID]int64
	var fileAssets map[snowflake.ID]model.ProductAsset
	var serviceBindings map[snowflake.ID]model.ServiceBinding
	switch p.DeliveryType {
	case model.DeliveryCard:
		cardCounts = make(map[snowflake.ID]int64, len(skuIDs))
		var counts []struct {
			SKUID snowflake.ID `gorm:"column:sku_id"`
			Count int64        `gorm:"column:count"`
		}
		if e := s.Live("card").
			Where("sku_id IN ? AND status = 1", skuIDs).
			Select("sku_id, COUNT(*) AS count").
			Group("sku_id").
			Scan(&counts).Error; e != nil {
			return nil, e
		}
		for _, item := range counts {
			cardCounts[item.SKUID] = item.Count
		}
	case model.DeliveryFile:
		fileAssets = make(map[snowflake.ID]model.ProductAsset, len(skuIDs))
		var assets []model.ProductAsset
		if e := s.Table("product_asset").
			Where("sku_id IN ?", skuIDs).
			Order("sku_id ASC, version DESC, id DESC").
			Find(&assets).Error; e != nil {
			return nil, e
		}
		for _, a := range assets {
			if _, exists := fileAssets[a.SKUID]; !exists {
				fileAssets[a.SKUID] = a
			}
		}
	case model.DeliveryService:
		serviceBindings = make(map[snowflake.ID]model.ServiceBinding, len(skuIDs))
		var bindings []model.ServiceBinding
		if e := s.Table("service_binding").
			Where("sku_id IN ?", skuIDs).
			Find(&bindings).Error; e != nil {
			return nil, e
		}
		for _, b := range bindings {
			serviceBindings[b.SKUID] = b
		}
	}

	for _, sku := range skus {
		v, err := buildSKUVO(p, sku, policy.GetEffectiveExchangeNotice())
		if err != nil {
			return nil, err
		}
		switch p.DeliveryType {
		case model.DeliveryCard:
			applyCardStockDisplay(v, cardCounts[sku.ID], buyer, policy)
		case model.DeliveryFile:
			a, ok := fileAssets[sku.ID]
			if ok {
				v.ProductAssetId = a.ID.String()
				if !buyer {
					v.ProductAssetName = a.DisplayName
				}
			} else if buyer {
				continue
			}
		case model.DeliveryService:
			binding, ok := serviceBindings[sku.ID]
			if !ok {
				if buyer {
					continue
				}
			} else if e := applyServiceBinding(&binding, v, buyer, sales); e != nil {
				return nil, e
			}
			if buyer && !v.Redeemable {
				continue
			}
		}
		out.Skus = append(out.Skus, v)
	}
	return out, nil
}

func buildSKUVO(product model.Product, sku model.SKU, tenantDefaultNotice string) (*v1.SKU, error) {
	guideMode := sku.UsageGuideMode
	if guideMode == "" {
		guideMode = model.SKUUsageGuideInherit
	}
	noticeMode := sku.NoticeMode
	if noticeMode == "" {
		noticeMode = model.SKUNoticeInherit
	}
	formatMode := sku.CardFormatMode
	if formatMode == "" {
		formatMode = model.SKUCardFormatInherit
	}
	v := &v1.SKU{
		Id:              sku.ID.String(),
		ProductId:       sku.ProductID.String(),
		Code:            sku.Code,
		Name:            sku.Name,
		PointsPrice:     strconv.FormatInt(sku.PointsPrice, 10),
		SaleRevision:    strconv.FormatInt(sku.SaleRevision, 10),
		LockVersion:     strconv.FormatInt(sku.LockVersion, 10),
		Status:          int32(sku.Status),
		Sort:            sku.Sort,
		UsageButtonText: sku.UsageButtonText,
		RedeemUrl:       sku.RedeemURL,
		UsageGuideMode:  guideMode,
		UsageGuide:      sku.UsageGuide,
		NoticeMode:      noticeMode,
		ExchangeNotice:  sku.ExchangeNotice,
		CardFormatMode:  formatMode,
	}
	if product.DeliveryType == model.DeliveryCard && formatMode == model.SKUCardFormatCustom {
		spec, err := ParseCardFormatJSON(sku.CardFormatJSON)
		if err != nil {
			spec = CardFormatSpec{Mode: model.CardFormatPlain}
		}
		v.CardFormat = spec.ToProto()
	}
	resolved, err := ResolveSKUDelivery(product, sku, tenantDefaultNotice)
	if err != nil {
		return nil, err
	}
	v.EffectiveUsageGuide = resolved.UsageGuide
	v.EffectiveExchangeNotice = resolved.ExchangeNotice
	if product.DeliveryType == model.DeliveryCard {
		v.EffectiveUsageButtonText = resolved.UsageButtonText
		v.EffectiveRedeemUrl = resolved.RedeemURL
		v.EffectiveCardFormat = resolved.CardFormat.ToProto()
	}
	if sku.CoverAttachID != nil && *sku.CoverAttachID > 0 {
		v.CoverAttachId = sku.CoverAttachID.String()
		v.CoverUrl = CoverURL(*sku.CoverAttachID)
	}
	if effective := ResolveEffectiveCoverID(product.CoverAttachID, sku.CoverAttachID); effective != nil {
		v.EffectiveCoverUrl = CoverURL(*effective)
	}
	return v, nil
}
