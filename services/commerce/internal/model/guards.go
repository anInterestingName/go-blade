// Package model 通过 ORM 钩子拒绝通用 Save/物理删除；实际写入统一走显式持久化入口。
package model

import (
	"errors"
	"gorm.io/gorm"
)

// ErrManagedWrite 表示该操作必须通过显式租户、元数据及并发条件的持久化入口。
var ErrManagedWrite = errors.New("commerce models require managed mutation paths")

// BeforeUpdate 拒绝Category的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Category) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Category的普通物理删除，保留关联与历史事实。
func (*Category) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝Product的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Product) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Product的普通物理删除，保留关联与历史事实。
func (*Product) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝SKU的通用模型更新，专用写入使用带完整条件的列白名单。
func (*SKU) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝SKU的普通物理删除，保留关联与历史事实。
func (*SKU) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝ProductAsset的通用模型更新，专用写入使用带完整条件的列白名单。
func (*ProductAsset) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝ProductAsset的普通物理删除，保留关联与历史事实。
func (*ProductAsset) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝CardBatch的通用模型更新，专用写入使用带完整条件的列白名单。
func (*CardBatch) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝CardBatch的普通物理删除，保留关联与历史事实。
func (*CardBatch) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝AssetAccount的通用模型更新，专用写入使用带完整条件的列白名单。
func (*AssetAccount) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝AssetAccount的普通物理删除，保留关联与历史事实。
func (*AssetAccount) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝Order的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Order) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Order的普通物理删除，保留关联与历史事实。
func (*Order) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝OrderItem的通用模型更新，专用写入使用带完整条件的列白名单。
func (*OrderItem) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝OrderItem的普通物理删除，保留关联与历史事实。
func (*OrderItem) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝Card的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Card) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Card的普通物理删除，保留关联与历史事实。
func (*Card) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝AssetEntry的通用模型更新，专用写入使用带完整条件的列白名单。
func (*AssetEntry) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝AssetEntry的普通物理删除，保留关联与历史事实。
func (*AssetEntry) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝Settlement的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Settlement) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Settlement的普通物理删除，保留关联与历史事实。
func (*Settlement) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝Entitlement的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Entitlement) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Entitlement的普通物理删除，保留关联与历史事实。
func (*Entitlement) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝Delivery的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Delivery) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Delivery的普通物理删除，保留关联与历史事实。
func (*Delivery) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝Request的通用模型更新，专用写入使用带完整条件的列白名单。
func (*Request) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝Request的普通物理删除，保留关联与历史事实。
func (*Request) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }

// BeforeUpdate 拒绝UpgradeQuote的通用模型更新，专用写入使用带完整条件的列白名单。
func (*UpgradeQuote) BeforeUpdate(*gorm.DB) error { return ErrManagedWrite }

// BeforeDelete 拒绝UpgradeQuote的普通物理删除，保留关联与历史事实。
func (*UpgradeQuote) BeforeDelete(*gorm.DB) error { return ErrManagedWrite }
