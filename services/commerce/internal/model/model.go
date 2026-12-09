// Package model 定义商城内部的显式写模型；数据库结构由部署迁移维护。
package model

import (
	"github.com/go-blade/pkg/snowflake"
	"time"
)

// Category 保存类目树。
type Category struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// ParentID 表示父类目；根为空。
	ParentID *snowflake.ID `gorm:"column:parent_id;type:bigint" json:"parent_id"`
	// Name 表示类目名称。
	Name string `gorm:"column:name;type:varchar(100);not null" json:"name"`
	// Sort 表示展示顺序。
	Sort int32 `gorm:"column:sort;type:int;not null" json:"sort"`
	// LockVersion 表示编辑并发版本。
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null" json:"lock_version"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回Category的固定表名。
func (Category) TableName() string { return "blade_commerce_category" }

// Product 保存商品。
type Product struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// CategoryID 表示所属类目。
	CategoryID snowflake.ID `gorm:"column:category_id;type:bigint;not null" json:"category_id"`
	// Code 表示永久占用编码。
	Code string `gorm:"column:code;type:varchar(64);not null" json:"code"`
	// Name 表示商品名称。
	Name string `gorm:"column:name;type:varchar(200);not null" json:"name"`
	// DeliveryType 表示CARD或FILE。
	DeliveryType string `gorm:"column:delivery_type;type:varchar(8);not null" json:"delivery_type"`
	// Description 表示纯文本详情。
	Description string `gorm:"column:description;type:text;not null" json:"description"`
	// CoverAttachID 表示已验证公开封面引用。
	CoverAttachID *snowflake.ID `gorm:"column:cover_attach_id;type:bigint" json:"cover_attach_id"`
	// Sort 表示展示顺序。
	Sort int32 `gorm:"column:sort;type:int;not null" json:"sort"`
	// UsageButtonText 表示卡密主使用按钮文案。
	UsageButtonText string `gorm:"column:usage_button_text;type:varchar(40);not null" json:"usage_button_text"`
	// RedeemURL 表示卡密外部兑换链接模板。
	RedeemURL string `gorm:"column:redeem_url;type:varchar(500);not null" json:"redeem_url"`
	// UsageGuide 表示全品类使用指引说明。
	UsageGuide string `gorm:"column:usage_guide;type:text;not null" json:"usage_guide"`
	// Highlights 保存纯文本卖点的 JSON 数组。
	Highlights []string `gorm:"column:highlights;type:text;not null;serializer:json" json:"highlights"`
	// NoticeMode 表示兑换须知合并方式。
	NoticeMode string `gorm:"column:notice_mode;type:varchar(16);not null;default:default" json:"notice_mode"`
	// ExchangeNotice 表示商品自定义兑换须知。
	ExchangeNotice string `gorm:"column:exchange_notice;type:text;not null" json:"exchange_notice"`
	// Refundable 表示商品是否支持退换（新建与存量默认 false）。
	Refundable bool `gorm:"column:refundable;type:boolean;not null;default:false" json:"refundable"`
	// CardFormatJSON 表示商品默认卡密格式模板 JSON；空串表示单行原样 plain。
	CardFormatJSON string `gorm:"column:card_format_json;type:text;not null" json:"card_format_json"`
	// LockVersion 表示编辑并发版本。
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null" json:"lock_version"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回Product的固定表名。
func (Product) TableName() string { return "blade_commerce_product" }

// SKU 保存商品规格。
type SKU struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// ProductID 表示所属商品。
	ProductID snowflake.ID `gorm:"column:product_id;type:bigint;not null" json:"product_id"`
	// Code 表示租户内永久编码。
	Code string `gorm:"column:code;type:varchar(64);not null" json:"code"`
	// Name 表示规格名称。
	Name string `gorm:"column:name;type:varchar(200);not null" json:"name"`
	// PointsPrice 表示正整数积分单价。
	PointsPrice int64 `gorm:"column:points_price;type:bigint;not null" json:"points_price"`
	// SaleRevision 表示成交条件修订。
	SaleRevision int64 `gorm:"column:sale_revision;type:bigint;not null" json:"sale_revision"`
	// LockVersion 表示编辑并发版本。
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null" json:"lock_version"`
	// Sort 表示展示顺序。
	Sort int32 `gorm:"column:sort;type:int;not null" json:"sort"`
	// CoverAttachID 表示规格专属封面附件ID；为空表示沿用所属商品主图。
	CoverAttachID *snowflake.ID `gorm:"column:cover_attach_id;type:bigint" json:"cover_attach_id"`
	// UsageButtonText 表示规格专属卡密主使用按钮文案；空串表示继承商品默认。
	UsageButtonText string `gorm:"column:usage_button_text;type:varchar(40);not null" json:"usage_button_text"`
	// RedeemURL 表示规格专属卡密外部兑换链接模板；空串表示继承商品默认。
	RedeemURL string `gorm:"column:redeem_url;type:varchar(500);not null" json:"redeem_url"`
	// UsageGuideMode 表示规格使用说明模式：inherit 或 custom。
	UsageGuideMode string `gorm:"column:usage_guide_mode;type:varchar(16);not null;default:inherit" json:"usage_guide_mode"`
	// UsageGuide 表示规格独立使用说明（仅 custom 模式有效）。
	UsageGuide string `gorm:"column:usage_guide;type:text;not null" json:"usage_guide"`
	// NoticeMode 表示规格兑换须知模式：inherit、prepend 或 override。
	NoticeMode string `gorm:"column:notice_mode;type:varchar(16);not null;default:inherit" json:"notice_mode"`
	// ExchangeNotice 表示规格独立或前置追加的兑换须知正文。
	ExchangeNotice string `gorm:"column:exchange_notice;type:text;not null" json:"exchange_notice"`
	// CardFormatMode 表示规格卡密格式模式：inherit 或 custom。
	CardFormatMode string `gorm:"column:card_format_mode;type:varchar(16);not null;default:inherit" json:"card_format_mode"`
	// CardFormatJSON 表示规格独立卡密格式模板 JSON（仅 custom 模式有效）。
	CardFormatJSON string `gorm:"column:card_format_json;type:text;not null" json:"card_format_json"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回SKU的固定表名。
func (SKU) TableName() string { return "blade_commerce_sku" }

// ProductAsset 保存不可变资料绑定版本。
type ProductAsset struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// SKUID 表示资料规格。
	SKUID snowflake.ID `gorm:"column:sku_id;type:bigint;not null" json:"sku_id"`
	// Version 表示规格内递增资料版本。
	Version int64 `gorm:"column:version;type:bigint;not null" json:"version"`
	// AttachID 表示Resource私有附件引用。
	AttachID snowflake.ID `gorm:"column:attach_id;type:bigint;not null" json:"attach_id"`
	// ResourceVersion 表示Resource不可变对象版本。
	ResourceVersion string `gorm:"column:resource_version;type:varchar(64);not null" json:"resource_version"`
	// DisplayName 表示资料名称快照。
	DisplayName string `gorm:"column:display_name;type:varchar(200);not null" json:"display_name"`
	// ContentSHA256 表示已验证文件摘要。
	ContentSHA256 string `gorm:"column:content_sha256;type:char(64);not null" json:"content_sha256"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示事实记录主体。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示主体发生时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示事实发生时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
}

// TableName 返回ProductAsset的固定表名。
func (ProductAsset) TableName() string { return "blade_commerce_product_asset" }

// CardBatch 保存卡密导入批次。
type CardBatch struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// SKUID 表示目标规格。
	SKUID snowflake.ID `gorm:"column:sku_id;type:bigint;not null" json:"sku_id"`
	// RequestID 表示成功导入请求号。
	RequestID string `gorm:"column:request_id;type:varchar(64);not null" json:"request_id"`
	// SourceName 表示人工来源标签；非文件正文。
	SourceName string `gorm:"column:source_name;type:varchar(100);not null" json:"source_name"`
	// ContentDigest 表示规范化批次HMAC。
	ContentDigest string `gorm:"column:content_digest;type:char(64);not null" json:"-"`
	// CardCount 表示整批成功条数。
	CardCount int32 `gorm:"column:card_count;type:int;not null" json:"card_count"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回CardBatch的固定表名。
func (CardBatch) TableName() string { return "blade_commerce_card_batch" }

// AssetAccount 保存积分账户。
type AssetAccount struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// OwnerID 表示业务账户所有者。
	OwnerID snowflake.ID `gorm:"column:owner_id;type:bigint;not null" json:"owner_id"`
	// OwnerDeptID 表示开户时所有者部门快照。
	OwnerDeptID snowflake.ID `gorm:"column:owner_dept_id;type:bigint;not null" json:"owner_dept_id"`
	// AssetType 表示本期POINTS。
	AssetType string `gorm:"column:asset_type;type:varchar(16);not null" json:"asset_type"`
	// Available 表示可用积分。
	Available int64 `gorm:"column:available;type:bigint;not null" json:"available"`
	// LockVersion 表示记账修订号。
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null" json:"lock_version"`
	// StateRevision 表示冻结状态并发版本。
	StateRevision int64 `gorm:"column:state_revision;type:bigint;not null" json:"state_revision"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回AssetAccount的固定表名。
func (AssetAccount) TableName() string { return "blade_commerce_asset_account" }

const (
	// SettlementBalance 表示纯余额支付方式（兼容历史 POINTS）。
	SettlementBalance = "BALANCE"
	// SettlementDirectPay 表示商品纯在线直付方式。
	SettlementDirectPay = "DIRECT_PAY"
	// SettlementMixed 表示余额与现金组合支付方式。
	SettlementMixed = "MIXED"
)

// Order 保存已完成购买订单。
type Order struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// OrderNo 表示全局订单号。
	OrderNo string `gorm:"column:order_no;type:varchar(32);not null" json:"order_no"`
	// BuyerID 表示成交买家。
	BuyerID snowflake.ID `gorm:"column:buyer_id;type:bigint;not null" json:"buyer_id"`
	// BuyerDeptID 表示成交时买家部门。
	BuyerDeptID snowflake.ID `gorm:"column:buyer_dept_id;type:bigint;not null" json:"buyer_dept_id"`
	// SettlementMethod 表示付款方式（POINTS / BALANCE / DIRECT_PAY / MIXED）。
	SettlementMethod string `gorm:"column:settlement_method;type:varchar(16);not null" json:"settlement_method"`
	// Unit 表示本期POINT。
	Unit string `gorm:"column:unit;type:varchar(8);not null" json:"unit"`
	// TotalPoints 表示成交积分合计。
	TotalPoints int64 `gorm:"column:total_points;type:bigint;not null" json:"total_points"`
	// BalancePoints 表示订单中实际由余额支付/抵扣的金额（单位=分）。
	BalancePoints int64 `gorm:"column:balance_points;type:bigint;not null;default:0" json:"balance_points"`
	// CashPoints 表示订单中由直付现金折算的余额（与 CashAmountFen 等值）。
	CashPoints int64 `gorm:"column:cash_points;type:bigint;not null;default:0" json:"cash_points"`
	// CashAmountFen 表示订单中通过渠道实付的人民币分（0 表示纯余额）。
	CashAmountFen int64 `gorm:"column:cash_amount_fen;type:bigint;not null;default:0" json:"cash_amount_fen"`
	// CashMethod 表示渠道支付方式（ALIPAY / WECHAT / 空串）。
	CashMethod string `gorm:"column:cash_method;type:varchar(16);not null;default:''" json:"cash_method"`
	// DirectPurchaseID 表示关联的商品直付意图 ID（纯余额单为空）。
	DirectPurchaseID *snowflake.ID `gorm:"column:direct_purchase_id;type:bigint" json:"direct_purchase_id"`
	// OriginalPoints 表示折抵前商品原价积分。
	OriginalPoints int64 `gorm:"column:original_points;type:bigint;not null;default:0" json:"original_points"`
	// CreditPoints 表示升级折抵减免积分。
	CreditPoints int64 `gorm:"column:credit_points;type:bigint;not null;default:0" json:"credit_points"`
	// CreditSourceOrderID 表示升级折抵来源原订单 ID。
	CreditSourceOrderID *snowflake.ID `gorm:"column:credit_source_order_id;type:bigint" json:"credit_source_order_id"`
	// CreditSourceSubscriptionID 表示升级折抵来源源订阅 ID。
	CreditSourceSubscriptionID *snowflake.ID `gorm:"column:credit_source_subscription_id;type:bigint" json:"credit_source_subscription_id"`
	// CreditDetailJSON 表示升级折抵计算明细 JSON 快照。
	CreditDetailJSON string `gorm:"column:credit_detail_json;type:text;not null;default:''" json:"credit_detail_json"`
	// UpgradeCreditLocked 表示本订单已被后续升级消费折抵，禁止再退单。
	UpgradeCreditLocked bool `gorm:"column:upgrade_credit_locked;type:boolean;not null;default:false" json:"upgrade_credit_locked"`
	// VPNChangeAction 表示 VPN 套餐变更动作（activate/renew/upgrade/downgrade/空串）。
	VPNChangeAction string `gorm:"column:vpn_change_action;type:varchar(16);not null;default:''" json:"vpn_change_action"`
	// CompletedTime 表示完成时间。
	CompletedTime time.Time `gorm:"column:completed_time;precision:3;not null" json:"completed_time"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回Order的固定表名。
func (Order) TableName() string { return "blade_commerce_order" }

// OrderItem 保存不可变成交快照。
type OrderItem struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// OrderID 表示所属订单；本期一单一项。
	OrderID snowflake.ID `gorm:"column:order_id;type:bigint;not null" json:"order_id"`
	// ProductID 表示商品引用。
	ProductID snowflake.ID `gorm:"column:product_id;type:bigint;not null" json:"product_id"`
	// SKUID 表示规格引用。
	SKUID snowflake.ID `gorm:"column:sku_id;type:bigint;not null" json:"sku_id"`
	// ProductName 表示成交商品名。
	ProductName string `gorm:"column:product_name;type:varchar(200);not null" json:"product_name"`
	// SKUName 表示成交规格名。
	SKUName string `gorm:"column:sku_name;type:varchar(200);not null" json:"sku_name"`
	// SKUCode 表示成交规格编码。
	SKUCode string `gorm:"column:sku_code;type:varchar(64);not null" json:"sku_code"`
	// SaleRevision 表示成交条件修订。
	SaleRevision int64 `gorm:"column:sale_revision;type:bigint;not null" json:"sale_revision"`
	// DeliveryType 表示成交交付类型。
	DeliveryType string `gorm:"column:delivery_type;type:varchar(8);not null" json:"delivery_type"`
	// PointsPrice 表示成交单价。
	PointsPrice int64 `gorm:"column:points_price;type:bigint;not null" json:"points_price"`
	// Quantity 表示成交份数。
	Quantity int32 `gorm:"column:quantity;type:int;not null" json:"quantity"`
	// TotalPoints 表示成交小计。
	TotalPoints int64 `gorm:"column:total_points;type:bigint;not null" json:"total_points"`
	// ProductAssetID 表示FILE成交绑定版本。
	ProductAssetID *snowflake.ID `gorm:"column:product_asset_id;type:bigint" json:"product_asset_id"`
	// AssetDisplayName 表示FILE资料名快照。
	AssetDisplayName *string `gorm:"column:asset_display_name;type:varchar(200)" json:"asset_display_name"`
	// UsageButtonText 表示成交快照：卡密主使用按钮文案。
	UsageButtonText string `gorm:"column:usage_button_text;type:varchar(40);not null" json:"usage_button_text"`
	// RedeemURL 表示成交快照：卡密外部兑换链接模板。
	RedeemURL string `gorm:"column:redeem_url;type:varchar(500);not null" json:"redeem_url"`
	// UsageGuide 表示成交快照：全品类使用指引说明。
	UsageGuide string `gorm:"column:usage_guide;type:text;not null" json:"usage_guide"`
	// ExchangeNotice 表示成交时的生效兑换须知。
	ExchangeNotice string `gorm:"column:exchange_notice;type:text;not null" json:"exchange_notice"`
	// Refundable 表示成交时的商品是否支持退换快照。
	Refundable bool `gorm:"column:refundable;type:boolean;not null;default:false" json:"refundable"`
	// CardFormatJSON 表示成交快照：下单时生效的卡密格式模板 JSON（空串表示单行原样 plain）。
	CardFormatJSON string `gorm:"column:card_format_json;type:text;not null" json:"card_format_json"`
	// CoverAttachID 表示成交快照：下单时生效的规格或商品封面附件ID；历史存量或无封面为空。
	CoverAttachID *snowflake.ID `gorm:"column:cover_attach_id;type:bigint" json:"cover_attach_id"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示事实记录主体。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示主体发生时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示事实发生时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
}

// TableName 返回OrderItem的固定表名。
func (OrderItem) TableName() string { return "blade_commerce_order_item" }

// Card 保存加密卡密库存。
type Card struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// SKUID 表示目标规格。
	SKUID snowflake.ID `gorm:"column:sku_id;type:bigint;not null" json:"sku_id"`
	// BatchID 表示导入批次。
	BatchID snowflake.ID `gorm:"column:batch_id;type:bigint;not null" json:"batch_id"`
	// Ciphertext 表示nonce与密文；仅内存解密。
	Ciphertext []byte `gorm:"column:ciphertext;not null" json:"-"`
	// KeyVersion 表示持久加密密钥版本。
	KeyVersion string `gorm:"column:key_version;type:varchar(32);not null" json:"key_version"`
	// ContentHash 表示租户和规格绑定HMAC。
	ContentHash string `gorm:"column:content_hash;type:char(64);not null" json:"-"`
	// OrderItemID 表示已售订单项。
	OrderItemID *snowflake.ID `gorm:"column:order_item_id;type:bigint" json:"order_item_id"`
	// SoldTime 表示出售时间。
	SoldTime *time.Time `gorm:"column:sold_time;precision:3" json:"sold_time"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回Card的固定表名。
func (Card) TableName() string { return "blade_commerce_card" }

// SourceDirectPay 表示商品在线直付收款入账账本来源。
const SourceDirectPay = "DIRECT_PAY"

// AssetEntry 保存不可变资产账本。
type AssetEntry struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// AccountID 表示资产账户。
	AccountID snowflake.ID `gorm:"column:account_id;type:bigint;not null" json:"account_id"`
	// AccountRevision 表示入账后账户修订。
	AccountRevision int64 `gorm:"column:account_revision;type:bigint;not null" json:"account_revision"`
	// Delta 表示带符号积分变动。
	Delta int64 `gorm:"column:delta;type:bigint;not null" json:"delta"`
	// BeforeValue 表示变动前积分。
	BeforeValue int64 `gorm:"column:before_value;type:bigint;not null" json:"before_value"`
	// AfterValue 表示变动后积分。
	AfterValue int64 `gorm:"column:after_value;type:bigint;not null" json:"after_value"`
	// SourceType 表示调账、冲正、兑换、充值、退款占用或退款占用恢复。
	SourceType string `gorm:"column:source_type;type:varchar(16);not null" json:"source_type"`
	// SourceID 表示该来源对应的请求、条目、订单、履约任务或退款单 ID。
	SourceID snowflake.ID `gorm:"column:source_id;type:bigint;not null" json:"source_id"`
	// Reason 表示记账原因；不含敏感内容。
	Reason string `gorm:"column:reason;type:varchar(500);not null" json:"reason"`
	// ReversalOfID 指向整笔冲正的原调账或兑换扣款条目。
	ReversalOfID *snowflake.ID `gorm:"column:reversal_of_id;type:bigint" json:"reversal_of_id"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示事实记录主体。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示主体发生时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示事实发生时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
}

// TableName 返回AssetEntry的固定表名。
func (AssetEntry) TableName() string { return "blade_commerce_asset_entry" }

// Settlement 保存不可变结算事实。
type Settlement struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// OrderID 表示结算订单。
	OrderID snowflake.ID `gorm:"column:order_id;type:bigint;not null" json:"order_id"`
	// Method 表示本期POINTS。
	Method string `gorm:"column:method;type:varchar(16);not null" json:"method"`
	// Unit 表示本期POINT。
	Unit string `gorm:"column:unit;type:varchar(8);not null" json:"unit"`
	// Amount 表示成交分值；非货币。
	Amount int64 `gorm:"column:amount;type:bigint;not null" json:"amount"`
	// AssetEntryID 表示兑换扣分条目（0 元全额折抵升级单为空）。
	AssetEntryID *snowflake.ID `gorm:"column:asset_entry_id;type:bigint" json:"asset_entry_id"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示事实记录主体。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示主体发生时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示事实发生时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
}

// TableName 返回Settlement的固定表名。
func (Settlement) TableName() string { return "blade_commerce_settlement" }

// Entitlement 保存成交资料权益。
type Entitlement struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// BuyerID 表示权益买家。
	BuyerID snowflake.ID `gorm:"column:buyer_id;type:bigint;not null" json:"buyer_id"`
	// BuyerDeptID 表示成交时买家部门。
	BuyerDeptID snowflake.ID `gorm:"column:buyer_dept_id;type:bigint;not null" json:"buyer_dept_id"`
	// OrderItemID 表示成交订单项。
	OrderItemID snowflake.ID `gorm:"column:order_item_id;type:bigint;not null" json:"order_item_id"`
	// ProductAssetID 表示不可变资料绑定版本。
	ProductAssetID snowflake.ID `gorm:"column:product_asset_id;type:bigint;not null" json:"product_asset_id"`
	// FirstDownloadedAt 表示资料首次签名下载时间。
	FirstDownloadedAt *time.Time `gorm:"column:first_downloaded_at;precision:3" json:"first_downloaded_at"`
	// DownloadCount 表示资料累计签名下载次数。
	DownloadCount int32 `gorm:"column:download_count;type:int;not null;default:0" json:"download_count"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示创建人。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示创建时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示创建时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
	// UpdateUser 表示最近修改人。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null" json:"update_user"`
	// UpdateTime 表示最近修改时间。
	UpdateTime time.Time `gorm:"column:update_time;precision:3;not null;autoUpdateTime:false" json:"update_time"`
	// Status 表示业务状态。
	Status int16 `gorm:"column:status;type:smallint;not null" json:"status"`
	// IsDeleted 表示逻辑删除。
	IsDeleted int16 `gorm:"column:is_deleted;type:smallint;not null" json:"is_deleted"`
}

// TableName 返回Entitlement的固定表名。
func (Entitlement) TableName() string { return "blade_commerce_entitlement" }

// Delivery 保存不可变逐份交付事实。
type Delivery struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// OrderItemID 表示成交订单项。
	OrderItemID snowflake.ID `gorm:"column:order_item_id;type:bigint;not null" json:"order_item_id"`
	// UnitNo 表示从1开始份序号。
	UnitNo int32 `gorm:"column:unit_no;type:int;not null" json:"unit_no"`
	// DeliveryType 表示CARD或FILE。
	DeliveryType string `gorm:"column:delivery_type;type:varchar(8);not null" json:"delivery_type"`
	// CardID 表示卡密引用。
	CardID *snowflake.ID `gorm:"column:card_id;type:bigint" json:"card_id"`
	// EntitlementID 表示资料权益引用。
	EntitlementID *snowflake.ID `gorm:"column:entitlement_id;type:bigint" json:"entitlement_id"`
	// BuyerUsedTime 表示买家自助标记卡密已使用时间。
	BuyerUsedTime *time.Time `gorm:"column:buyer_used_time;precision:3" json:"buyer_used_time"`
	// FirstViewedAt 表示买家首次查看解密卡密时间。
	FirstViewedAt *time.Time `gorm:"column:first_viewed_at;precision:3" json:"first_viewed_at"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示事实记录主体。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示主体发生时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示事实发生时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
}

// TableName 返回Delivery的固定表名。
func (Delivery) TableName() string { return "blade_commerce_delivery" }

// Request 保存成功业务幂等凭据。
type Request struct {
	// ID 表示雪花主键。
	ID snowflake.ID `gorm:"column:id;type:bigint;primaryKey;autoIncrement:false;not null" json:"id"`
	// ActorID 表示授权操作者。
	ActorID snowflake.ID `gorm:"column:actor_id;type:bigint;not null" json:"actor_id"`
	// Operation 表示固定业务操作名。
	Operation string `gorm:"column:operation;type:varchar(32);not null" json:"operation"`
	// RequestID 表示客户端确认请求号。
	RequestID string `gorm:"column:request_id;type:varchar(64);not null" json:"request_id"`
	// ParamsDigest 表示规范参数SHA256或卡密HMAC。
	ParamsDigest string `gorm:"column:params_digest;type:char(64);not null" json:"-"`
	// ResultType 表示ORDER/ENTRY/BATCH。
	ResultType string `gorm:"column:result_type;type:varchar(16);not null" json:"result_type"`
	// ResultID 表示原成功结果引用。
	ResultID snowflake.ID `gorm:"column:result_id;type:bigint;not null" json:"result_id"`
	// TenantID 表示授权租户。
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null" json:"tenant_id"`
	// CreateUser 表示事实记录主体。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null" json:"create_user"`
	// CreateDept 表示主体发生时部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null" json:"create_dept"`
	// CreateTime 表示事实发生时间。
	CreateTime time.Time `gorm:"column:create_time;precision:3;not null;autoCreateTime:false" json:"create_time"`
}

// TableName 返回Request的固定表名。
func (Request) TableName() string { return "blade_commerce_request" }
