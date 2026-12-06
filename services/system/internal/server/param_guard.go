// Package server 提供通用参数保留前缀防护与受管参数过滤能力。
package server

import (
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/database"
	"gorm.io/gorm"
)

func isReservedParamKey(raw string) bool {
	return settingsv1.IsReservedParamKey(raw)
}

func excludeManagedParamRows(db, query *gorm.DB) *gorm.DB {
	if db != nil && db.Dialector.Name() == database.DriverPostgres {
		return query.Where(`lower(trim(translate(param_key, E'\t\r\n', '   '))) NOT LIKE ?`, settingsv1.StoragePrefix+"%")
	}
	return query.Where("LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, char(9), ' '), char(10), ' '), char(13), ' '))) NOT LIKE ?", settingsv1.StoragePrefix+"%")
}

func managedParamKeyFilter(db, query *gorm.DB, storageKey string) *gorm.DB {
	if db != nil && db.Dialector.Name() == database.DriverPostgres {
		return query.Where(`lower(trim(translate(param_key, E'\t\r\n', '   '))) COLLATE "C" = ? AND lower(trim(translate(param_key, E'\t\r\n', '   '))) LIKE 'settings.%'`, storageKey)
	}
	return query.Where("LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, char(9), ' '), char(10), ' '), char(13), ' '))) = ?", storageKey)
}

func paramTenantFilter(db, query *gorm.DB, tenantID string) *gorm.DB {
	query = query.Where("tenant_id = ?", tenantID)
	switch db.Dialector.Name() {
	case database.DriverPostgres:
		query = query.Where(`tenant_id COLLATE "C" = ?`, tenantID)
	}
	return query
}
