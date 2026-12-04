// Package model 定义商城的内部持久化状态。
package model

const (
	// CategoryEnabled 表示可用类目。
	CategoryEnabled int16 = 1
	// CategoryDisabled 表示停用类目。
	CategoryDisabled int16 = 2
	// ProductDraft 表示商品草稿。
	ProductDraft int16 = 1
	// ProductPublished 表示商品已上架。
	ProductPublished int16 = 2
	// ProductUnpublished 表示商品已下架。
	ProductUnpublished int16 = 3
	// SKUEnabled 表示可用规格。
	SKUEnabled int16 = 1
	// SKUDisabled 表示停用规格。
	SKUDisabled int16 = 2
	// AccountActive 表示可用积分账户。
	AccountActive int16 = 1
	// AccountFrozen 表示冻结积分账户。
	AccountFrozen int16 = 2
	// CardAvailable 表示可售卡密。
	CardAvailable int16 = 1
	// CardSold 表示已售卡密。
	CardSold int16 = 2
	// CardDisabled 表示停用卡密。
	CardDisabled int16 = 3
	// AssetPoints 是首期唯一资产类型。
	AssetPoints = "POINTS"
	// UnitPoint 是积分计量单位。
	UnitPoint = "POINT"
	// DeliveryCard 是卡密交付类型。
	DeliveryCard = "CARD"
	// DeliveryFile 是资料权益交付类型。
	DeliveryFile = "FILE"
	// DeliveryService 是业务服务履约类型。
	DeliveryService = "SERVICE"
)
