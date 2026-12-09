// Package persistence 提供商城显式租户、元数据与目录写入边界。
// 不可变事实只有新增入口；资产/库存专用条件写入由对应领域工单实现。
package persistence

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	// ErrIdentity 表示没有经过入口校验的本经营租户身份。
	ErrIdentity = errors.New("commerce persistence requires an authenticated operating tenant")
	// ErrTenant 表示写实体租户与授权租户不一致。
	ErrTenant = errors.New("commerce entity tenant mismatch")
	// ErrImmutable 表示不支持通用更新或删除该事实。
	ErrImmutable = errors.New("commerce record has no generic mutation path")
	// ErrConflict 表示对象已删除、不在授权范围或并发修订发生变化。
	ErrConflict = errors.New("commerce record is unavailable or revision changed")
	// ErrReference 表示关联对象不存在、已删除、归属或关系不匹配。
	ErrReference = errors.New("commerce reference is unavailable")
	// ErrInvalidWrite 表示试图改变不可编辑字段或传入未知写模型。
	ErrInvalidWrite = errors.New("invalid commerce write")
)

// Store 把同一 GORM 事务与固定经营租户绑定，禁止跨服务表访问。
type Store struct {
	db              *gorm.DB
	operatingTenant string
}

// New 创建固定经营租户的持久化入口，不执行迁移或自动建表。
func New(db *gorm.DB, operatingTenant string) *Store {
	return &Store{db: db, operatingTenant: operatingTenant}
}

func (s *Store) actor(ctx context.Context) (*jwt.BladeClaims, error) {
	c := jwt.FromClaims(ctx)
	if s.db == nil || s.operatingTenant == "" || c == nil || c.UserID <= 0 || c.TenantID != s.operatingTenant || tenant.FromTenant(ctx) != s.operatingTenant {
		return nil, ErrIdentity
	}
	return c, nil
}

// InTx 在同一连接内传递事务句柄，失败回滚全部写入。
func (s *Store) InTx(ctx context.Context, fn func(*Store) error) error {
	ctx = database.WithSensitiveSQL(ctx)
	if _, err := s.actor(ctx); err != nil {
		return err
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return fn(New(tx, s.operatingTenant)) })
}

// Create 新增明确列出的内部模型；归属、主体、UTC 毫秒时间与初始状态由服务端设置。
// 服务编排可预分配雪花主键；此入口不接受外部请求 DTO，也不允许 Upsert 覆盖历史。
func (s *Store) Create(ctx context.Context, entity any) error {
	ctx = database.WithSensitiveSQL(ctx)
	actor, err := s.actor(ctx)
	if err != nil {
		return err
	}
	v := reflect.ValueOf(entity)
	if !v.IsValid() || v.Kind() != reflect.Pointer || v.IsNil() {
		return ErrInvalidWrite
	}
	if _, ok := tableName(entity); !ok {
		return ErrInvalidWrite
	}
	v = v.Elem()
	f := v.FieldByName("TenantID")
	if f.String() != "" && f.String() != actor.TenantID {
		return ErrTenant
	}
	f.SetString(actor.TenantID)
	if v.FieldByName("ID").Int() == 0 {
		v.FieldByName("ID").SetInt(int64(snowflake.NextID()))
	}
	if v.FieldByName("ID").Int() <= 0 {
		return ErrInvalidWrite
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	for name, value := range map[string]int64{"CreateUser": actor.UserID, "CreateDept": actor.DeptID, "UpdateUser": actor.UserID} {
		if field := v.FieldByName(name); field.IsValid() {
			field.SetInt(value)
		}
	}
	for _, name := range []string{"CreateTime", "UpdateTime"} {
		if field := v.FieldByName(name); field.IsValid() {
			field.Set(reflect.ValueOf(now))
		}
	}
	if f := v.FieldByName("IsDeleted"); f.IsValid() {
		f.SetInt(0)
	}
	if f := v.FieldByName("Status"); f.IsValid() {
		f.SetInt(1)
	}
	switch e := entity.(type) {
	case *model.Category:
		e.LockVersion = 1
	case *model.Product:
		e.LockVersion = 1
		if e.Highlights == nil {
			e.Highlights = []string{}
		}
	case *model.ShopPolicy:
		e.LockVersion = 1
		if e.StockDisplayMode == "" {
			e.StockDisplayMode = "exact"
		}
		if e.LowStockThreshold <= 0 {
			e.LowStockThreshold = 5
		}
		if e.ShelfDisplayMode == "" {
			e.ShelfDisplayMode = "flat"
		}
	case *model.SKU:
		e.LockVersion = 1
		e.SaleRevision = 1
		if e.UsageGuideMode == "" {
			e.UsageGuideMode = model.SKUUsageGuideInherit
		}
		if e.NoticeMode == "" {
			e.NoticeMode = model.SKUNoticeInherit
		}
		if e.CardFormatMode == "" {
			e.CardFormatMode = model.SKUCardFormatInherit
		}
	case *model.AssetAccount:
		e.LockVersion = 0
		e.StateRevision = 1
		if e.AssetType != model.AssetPoints || e.Available != 0 || e.OwnerID <= 0 {
			return ErrInvalidWrite
		}
	case *model.Order:
		if e.OriginalPoints < 0 || e.CreditPoints < 0 || e.TotalPoints < 0 {
			return ErrInvalidWrite
		}
		if e.OriginalPoints == 0 {
			e.OriginalPoints = e.TotalPoints
		}
		if e.CreditPoints > e.OriginalPoints || e.OriginalPoints-e.CreditPoints != e.TotalPoints {
			return ErrInvalidWrite
		}
		if e.TotalPoints == 0 && !(e.CreditPoints == e.OriginalPoints && e.OriginalPoints > 0 && e.VPNChangeAction == "upgrade") {
			return ErrInvalidWrite
		}
		switch e.SettlementMethod {
		case model.AssetPoints, model.SettlementBalance:
			if e.CashPoints != 0 || e.CashAmountFen != 0 || e.DirectPurchaseID != nil {
				return ErrInvalidWrite
			}
			if e.BalancePoints == 0 && e.TotalPoints > 0 {
				e.BalancePoints = e.TotalPoints
			}
		case model.SettlementDirectPay, model.SettlementMixed:
			if e.TotalPoints == 0 || e.DirectPurchaseID == nil || *e.DirectPurchaseID <= 0 || e.CashPoints <= 0 || e.CashAmountFen != e.CashPoints {
				return ErrInvalidWrite
			}
		default:
			return ErrInvalidWrite
		}
		if e.BalancePoints+e.CashPoints != e.TotalPoints || e.Unit != model.UnitPoint || e.BuyerID <= 0 {
			return ErrInvalidWrite
		}
	case *model.DirectPurchase:
		if e.OriginalPoints < 0 || e.CreditPoints < 0 {
			return ErrInvalidWrite
		}
		if e.OriginalPoints == 0 {
			e.OriginalPoints = e.TotalPoints
		}
		if e.CreditPoints > e.OriginalPoints || e.OriginalPoints-e.CreditPoints != e.TotalPoints {
			return ErrInvalidWrite
		}
		if e.RechargeID <= 0 || e.BuyerID <= 0 || e.ProductID <= 0 || e.SKUID <= 0 || e.SaleRevision <= 0 ||
			e.Quantity < 1 || e.TotalPoints <= 0 || e.CashPoints <= 0 || e.CashAmountFen != e.CashPoints {
			return ErrInvalidWrite
		}
		if e.IntentState == "" {
			e.IntentState = model.DirectPurchaseStateUnpaid
		}
	case *model.Card:
		if e.OrderItemID != nil || e.SoldTime != nil {
			return ErrInvalidWrite
		}
	case *model.Settlement:
		if e.Method != model.AssetPoints || e.Unit != model.UnitPoint || e.Amount < 0 {
			return ErrInvalidWrite
		}
		if e.Amount == 0 && e.AssetEntryID != nil {
			return ErrInvalidWrite
		}
		if e.Amount > 0 && (e.AssetEntryID == nil || *e.AssetEntryID <= 0) {
			return ErrInvalidWrite
		}
	case *model.UpgradeQuote:
		if e.QuoteToken == "" || e.BuyerID <= 0 || e.ProductID <= 0 || e.SKUID <= 0 || e.SaleRevision <= 0 ||
			e.VersionID == "" || e.SourceSubscriptionID <= 0 || e.SourceOrderID < 0 || e.SourceTier < 0 || e.TargetTier <= e.SourceTier ||
			e.OriginalPoints <= 0 || e.CreditPoints < 0 || e.PayablePoints < 0 || e.CreditPoints > e.OriginalPoints ||
			e.OriginalPoints-e.CreditPoints != e.PayablePoints || e.QuotedAt.IsZero() || !e.ExpiresAt.After(e.QuotedAt) {
			return ErrInvalidWrite
		}
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		t := New(tx, s.operatingTenant)
		if err := t.checkReferences(ctx, entity); err != nil {
			return err
		}
		if tx.Dialector.Name() == "postgres" {
			switch e := entity.(type) {
			case *model.Delivery:
				var omits []string
				if e.BuyerUsedTime == nil {
					omits = append(omits, "buyer_used_time")
				}
				if e.FirstViewedAt == nil {
					omits = append(omits, "first_viewed_at")
				}
				if len(omits) > 0 {
					return tx.Omit(omits...).Create(entity).Error
				}
			case *model.Entitlement:
				if e.FirstDownloadedAt == nil {
					return tx.Omit("first_downloaded_at").Create(entity).Error
				}
			}
		}
		return tx.Create(entity).Error
	})
}

func tableName(entity any) (string, bool) {
	switch e := entity.(type) {
	case *model.Category:
		return e.TableName(), true
	case *model.Product:
		return e.TableName(), true
	case *model.ShopPolicy:
		return e.TableName(), true
	case *model.SKU:
		return e.TableName(), true
	case *model.ProductAsset:
		return e.TableName(), true
	case *model.CardBatch:
		return e.TableName(), true
	case *model.AssetAccount:
		return e.TableName(), true
	case *model.Order:
		return e.TableName(), true
	case *model.OrderItem:
		return e.TableName(), true
	case *model.Card:
		return e.TableName(), true
	case *model.AssetEntry:
		return e.TableName(), true
	case *model.Settlement:
		return e.TableName(), true
	case *model.Entitlement:
		return e.TableName(), true
	case *model.Delivery:
		return e.TableName(), true
	case *model.Request:
		return e.TableName(), true
	case *model.DirectPurchase:
		return e.TableName(), true
	case *model.UpgradeQuote:
		return e.TableName(), true
	default:
		return "", false
	}
}

// InitSQLiteSchema 仅在独立 SQLite 单元测试库建立或补齐商城模型等价表、直付列及部分唯一索引；禁止用于生产或 PostgreSQL。
func InitSQLiteSchema(ctx context.Context, db *gorm.DB) error {
	if db == nil || db.Dialector.Name() != "sqlite" {
		return errors.New("InitSQLiteSchema is restricted to sqlite test databases")
	}
	entities := []any{
		&model.Category{},
		&model.Product{},
		&model.ShopPolicy{},
		&model.SKU{},
		&model.ProductAsset{},
		&model.CardBatch{},
		&model.AssetAccount{},
		&model.Order{},
		&model.OrderItem{},
		&model.Card{},
		&model.AssetEntry{},
		&model.Settlement{},
		&model.Entitlement{},
		&model.Delivery{},
		&model.Request{},
		&model.DirectPurchase{},
		&model.UpgradeQuote{},
	}
	for _, entity := range entities {
		stmt := &gorm.Statement{DB: db}
		if err := stmt.Parse(entity); err != nil {
			return err
		}
		var columns []string
		for _, field := range stmt.Schema.Fields {
			typ := strings.ReplaceAll(db.Dialector.DataTypeOf(field), "datetime(3)", "datetime")
			decl := field.DBName + " " + typ
			if field.PrimaryKey {
				decl += " PRIMARY KEY"
			}
			if field.NotNull {
				decl += " NOT NULL"
			}
			if field.HasDefaultValue && field.DefaultValue != "" {
				decl += " DEFAULT " + formatSQLiteDefault(field.DefaultValue)
			}
			columns = append(columns, decl)
		}
		if err := db.WithContext(ctx).Exec("CREATE TABLE IF NOT EXISTS " + stmt.Schema.Table + " (" + strings.Join(columns, ",") + ")").Error; err != nil {
			return err
		}
	}

	// 若历史 SQLite 测试库已先建出 blade_commerce_order / blade_commerce_direct_purchase / blade_commerce_recharge_order，补齐增量列。
	orderCols := []struct {
		name string
		ddl  string
	}{
		{"balance_points", "bigint NOT NULL DEFAULT 0"},
		{"cash_points", "bigint NOT NULL DEFAULT 0"},
		{"cash_amount_fen", "bigint NOT NULL DEFAULT 0"},
		{"cash_method", "varchar(16) NOT NULL DEFAULT ''"},
		{"direct_purchase_id", "bigint NULL"},
		{"original_points", "bigint NOT NULL DEFAULT 0"},
		{"credit_points", "bigint NOT NULL DEFAULT 0"},
		{"credit_source_order_id", "bigint NULL"},
		{"credit_source_subscription_id", "bigint NULL"},
		{"credit_detail_json", "text NOT NULL DEFAULT ''"},
		{"upgrade_credit_locked", "boolean NOT NULL DEFAULT false"},
		{"vpn_change_action", "varchar(16) NOT NULL DEFAULT ''"},
	}
	for _, col := range orderCols {
		if !db.Migrator().HasColumn(&model.Order{}, col.name) {
			if err := db.WithContext(ctx).Exec("ALTER TABLE blade_commerce_order ADD COLUMN " + col.name + " " + col.ddl).Error; err != nil {
				return err
			}
		}
	}
	dpCols := []struct {
		name string
		ddl  string
	}{
		{"original_points", "bigint NOT NULL DEFAULT 0"},
		{"credit_points", "bigint NOT NULL DEFAULT 0"},
		{"credit_source_order_id", "bigint NULL"},
		{"credit_source_subscription_id", "bigint NULL"},
		{"credit_detail_json", "text NOT NULL DEFAULT ''"},
		{"quote_expires_at", "datetime NULL"},
		{"vpn_change_action", "varchar(16) NOT NULL DEFAULT ''"},
	}
	for _, col := range dpCols {
		if !db.Migrator().HasColumn(&model.DirectPurchase{}, col.name) {
			if err := db.WithContext(ctx).Exec("ALTER TABLE blade_commerce_direct_purchase ADD COLUMN " + col.name + " " + col.ddl).Error; err != nil {
				return err
			}
		}
	}
	if db.Migrator().HasTable("blade_commerce_recharge_order") && !db.Migrator().HasColumn("blade_commerce_recharge_order", "order_scene") {
		if err := db.WithContext(ctx).Exec("ALTER TABLE blade_commerce_recharge_order ADD COLUMN order_scene varchar(16) NOT NULL DEFAULT 'RECHARGE'").Error; err != nil {
			return err
		}
	}

	ddls := []string{
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_c_direct_purchase_recharge ON blade_commerce_direct_purchase (tenant_id, recharge_id)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uk_c_direct_purchase_order ON blade_commerce_direct_purchase (tenant_id, order_id) WHERE order_id IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS ix_c_direct_purchase_buyer ON blade_commerce_direct_purchase (tenant_id, buyer_id, create_time DESC, id DESC) WHERE is_deleted = 0`,
		`CREATE INDEX IF NOT EXISTS ix_c_direct_purchase_state ON blade_commerce_direct_purchase (tenant_id, intent_state, create_time DESC, id DESC) WHERE is_deleted = 0`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uk_c_order_direct_purchase ON blade_commerce_order (tenant_id, direct_purchase_id) WHERE direct_purchase_id IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS ix_c_order_settlement_method ON blade_commerce_order (tenant_id, settlement_method, completed_time DESC, id DESC) WHERE is_deleted = 0`,
		`CREATE INDEX IF NOT EXISTS ix_c_order_credit_source ON blade_commerce_order (tenant_id, credit_source_order_id, id) WHERE is_deleted = 0 AND credit_source_order_id IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS ix_c_order_credit_sub ON blade_commerce_order (tenant_id, credit_source_subscription_id, id) WHERE is_deleted = 0 AND credit_source_subscription_id IS NOT NULL`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_c_settlement_entry_active ON blade_commerce_settlement (rtrim(tenant_id), asset_entry_id) WHERE asset_entry_id IS NOT NULL`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_c_upgrade_quote_token ON blade_commerce_upgrade_quote (tenant_id, quote_token)`,
		`CREATE INDEX IF NOT EXISTS ix_c_upgrade_quote_buyer ON blade_commerce_upgrade_quote (tenant_id, buyer_id, expires_at DESC) WHERE is_deleted = 0`,
		`CREATE INDEX IF NOT EXISTS ix_c_upgrade_quote_expired_cleanup ON blade_commerce_upgrade_quote (tenant_id, expires_at, id) WHERE consumed_order_id IS NULL`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_c_asset_entry_payment_source ON blade_commerce_asset_entry (rtrim(tenant_id), source_type, source_id) WHERE source_type IN ('RECHARGE', 'DIRECT_PAY', 'REFUND_HOLD', 'REFUND_RELEASE')`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_c_asset_entry_reversal ON blade_commerce_asset_entry (tenant_id, reversal_of_id) WHERE reversal_of_id IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS ix_c_asset_entry_account_source ON blade_commerce_asset_entry (tenant_id, account_id, source_type, account_revision DESC)`,
	}
	if db.Migrator().HasTable("blade_commerce_recharge_order") {
		ddls = append(ddls,
			`CREATE INDEX IF NOT EXISTS ix_c_recharge_order_buyer_scene ON blade_commerce_recharge_order (tenant_id, buyer_id, order_scene, create_time DESC, id DESC) WHERE is_deleted = 0`,
			`CREATE INDEX IF NOT EXISTS ix_c_recharge_order_scene ON blade_commerce_recharge_order (tenant_id, order_scene, create_time DESC, id DESC) WHERE is_deleted = 0`,
		)
	}
	for _, ddl := range ddls {
		if err := db.WithContext(ctx).Exec(ddl).Error; err != nil {
			return err
		}
	}
	return nil
}

func formatSQLiteDefault(raw string) string {
	def := strings.TrimSpace(raw)
	if def == "" {
		return "''"
	}
	if strings.HasPrefix(def, "'") && strings.HasSuffix(def, "'") {
		return def
	}
	lower := strings.ToLower(def)
	if lower == "true" || lower == "false" || lower == "null" {
		return def
	}
	if _, err := strconv.ParseInt(def, 10, 64); err == nil {
		return def
	}
	return "'" + strings.ReplaceAll(def, "'", "''") + "'"
}

// GetCatalog 读取当前租户、未删除且在显式 DataScope 内的目录实体。
func (s *Store) GetCatalog(ctx context.Context, id snowflake.ID, dest any) error {
	ctx = database.WithSensitiveSQL(ctx)
	if _, err := s.actor(ctx); err != nil {
		return err
	}
	table, ok := catalogTable(dest)
	if !ok {
		return ErrImmutable
	}
	q, err := s.catalogQuery(ctx, table)
	if err != nil {
		return err
	}
	return q.Where("id = ?", id).Take(dest).Error
}

func catalogTable(e any) (string, bool) {
	v := reflect.ValueOf(e)
	if !v.IsValid() || v.Kind() != reflect.Pointer || v.IsNil() {
		return "", false
	}
	switch e.(type) {
	case *model.Category, *model.Product, *model.SKU:
		return tableName(e)
	default:
		return "", false
	}
}

func (s *Store) catalogQuery(ctx context.Context, table string) (*gorm.DB, error) {
	sql, args, err := catalogScope(ctx, "")
	if err != nil {
		return nil, err
	}
	return s.db.WithContext(ctx).Table(table).Where("tenant_id = ? AND is_deleted = 0", s.operatingTenant).Where(sql, args...), nil
}

// UpdateCatalog 以完整已加载目录模型执行白名单 CAS 更新，刷新真实操作者，不使用 Save。
func (s *Store) UpdateCatalog(ctx context.Context, entity any) error {
	ctx = database.WithSensitiveSQL(ctx)
	actor, err := s.actor(ctx)
	if err != nil {
		return err
	}
	table, ok := catalogTable(entity)
	if !ok {
		return ErrImmutable
	}
	v := reflect.ValueOf(entity).Elem()
	if v.FieldByName("TenantID").String() != s.operatingTenant {
		return ErrTenant
	}
	id := snowflake.ID(v.FieldByName("ID").Int())
	version := v.FieldByName("LockVersion").Int()
	if version <= 0 || version == int64(^uint64(0)>>1) {
		return ErrInvalidWrite
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		t := New(tx, s.operatingTenant)
		if err := t.checkReferences(ctx, entity); err != nil {
			return err
		}
		updates := map[string]any{"update_user": actor.UserID, "update_time": time.Now().UTC().Truncate(time.Millisecond), "lock_version": version + 1}
		switch e := entity.(type) {
		case *model.Category:
			updates["name"] = e.Name
			updates["parent_id"] = e.ParentID
			updates["sort"] = e.Sort
			updates["status"] = e.Status
		case *model.Product:
			var old model.Product
			if err := t.GetCatalog(ctx, id, &old); err != nil {
				return err
			}
			if old.Code != e.Code || old.DeliveryType != e.DeliveryType {
				return ErrInvalidWrite
			}
			updates["name"] = e.Name
			updates["category_id"] = e.CategoryID
			updates["description"] = e.Description
			updates["cover_attach_id"] = e.CoverAttachID
			updates["sort"] = e.Sort
			updates["status"] = e.Status
			highlights, err := json.Marshal(e.Highlights)
			if err != nil {
				return err
			}
			if e.Highlights == nil {
				highlights = []byte("[]")
			}
			updates["highlights"] = string(highlights)
			updates["notice_mode"] = e.NoticeMode
			updates["exchange_notice"] = e.ExchangeNotice
			updates["usage_button_text"] = e.UsageButtonText
			updates["redeem_url"] = e.RedeemURL
			updates["usage_guide"] = e.UsageGuide
			updates["refundable"] = e.Refundable
			updates["card_format_json"] = e.CardFormatJSON
		case *model.SKU:
			var old model.SKU
			if err := t.GetCatalog(ctx, id, &old); err != nil {
				return err
			}
			if old.Code != e.Code || old.ProductID != e.ProductID {
				return ErrInvalidWrite
			}
			updates["name"] = e.Name
			updates["points_price"] = e.PointsPrice
			updates["sort"] = e.Sort
			updates["status"] = e.Status
			updates["cover_attach_id"] = e.CoverAttachID
			updates["usage_button_text"] = e.UsageButtonText
			updates["redeem_url"] = e.RedeemURL
			updates["usage_guide_mode"] = e.UsageGuideMode
			updates["usage_guide"] = e.UsageGuide
			updates["notice_mode"] = e.NoticeMode
			updates["exchange_notice"] = e.ExchangeNotice
			updates["card_format_mode"] = e.CardFormatMode
			updates["card_format_json"] = e.CardFormatJSON
		}
		q, err := t.catalogQuery(ctx, table)
		if err != nil {
			return err
		}
		r := q.Where("id = ? AND lock_version = ?", id, version).Updates(updates)
		if r.Error != nil {
			return r.Error
		}
		if r.RowsAffected != 1 {
			return ErrConflict
		}
		return nil
	})
}

// DeleteCatalog 逻辑删除未被业务引用的目录对象，并以版本号防止并发覆盖。
func (s *Store) DeleteCatalog(ctx context.Context, entity any) error {
	ctx = database.WithSensitiveSQL(ctx)
	actor, err := s.actor(ctx)
	if err != nil {
		return err
	}
	table, ok := catalogTable(entity)
	if !ok {
		return ErrImmutable
	}
	v := reflect.ValueOf(entity).Elem()
	if v.FieldByName("TenantID").String() != s.operatingTenant {
		return ErrTenant
	}
	id := snowflake.ID(v.FieldByName("ID").Int())
	version := v.FieldByName("LockVersion").Int()
	if version <= 0 || version == int64(^uint64(0)>>1) {
		return ErrInvalidWrite
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		t := New(tx, s.operatingTenant)
		if _, sku := entity.(*model.SKU); sku {
			var current model.SKU
			if err := t.GetCatalog(ctx, id, &current); err != nil {
				return err
			}
			var product model.Product
			if err := t.reference(ctx, current.ProductID, &product); err != nil {
				return err
			}
		}
		q, err := t.catalogQuery(ctx, table)
		if err != nil {
			return err
		}
		if err := q.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ? AND lock_version = ?", id, version).Take(entity).Error; err != nil {
			return err
		}
		refs := map[string]string{}
		switch entity.(type) {
		case *model.Category:
			refs["blade_commerce_category"] = "parent_id = ? AND is_deleted = 0"
			refs["blade_commerce_product"] = "category_id = ? AND is_deleted = 0"
		case *model.Product:
			refs["blade_commerce_sku"] = "product_id = ? AND is_deleted = 0"
			refs["blade_commerce_order_item"] = "product_id = ?"
		case *model.SKU:
			refs["blade_commerce_order_item"] = "sku_id = ?"
			refs["blade_commerce_card"] = "sku_id = ? AND is_deleted = 0"
			refs["blade_commerce_product_asset"] = "sku_id = ?"
		}
		for ref, condition := range refs {
			var count int64
			if err := tx.Table(ref).Where("tenant_id = ?", s.operatingTenant).Where(condition, id).Count(&count).Error; err != nil {
				return err
			}
			if count > 0 {
				return ErrReference
			}
		}
		q, err = t.catalogQuery(ctx, table)
		if err != nil {
			return err
		}
		r := q.Where("id = ? AND lock_version = ?", id, version).Updates(map[string]any{"is_deleted": 1, "lock_version": version + 1, "update_user": actor.UserID, "update_time": time.Now().UTC().Truncate(time.Millisecond)})
		if r.Error != nil {
			return r.Error
		}
		if r.RowsAffected != 1 {
			return ErrConflict
		}
		return nil
	})
}
