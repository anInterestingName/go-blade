package tenant

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

type User struct {
	ID       uint   `gorm:"primaryKey"`
	TenantID string `gorm:"column:tenant_id"`
	Name     string
}

type SysConfig struct {
	ID    uint `gorm:"primaryKey"`
	Key   string
	Value string
}

func setupTestDB(t *testing.T) *gorm.DB {
	db, err := gorm.Open(sqlite.Open("file::memory:?cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("failed to open sqlite: %v", err)
	}

	plugin := NewTenantPlugin("sys_config")
	if err := db.Use(plugin); err != nil {
		t.Fatalf("failed to use tenant plugin: %v", err)
	}

	if err := db.AutoMigrate(&User{}, &SysConfig{}); err != nil {
		t.Fatalf("auto migrate failed: %v", err)
	}

	return db
}

func TestTenantContext(t *testing.T) {
	ctx := context.Background()
	if FromTenant(ctx) != DefaultTenantID {
		t.Fatalf("expected default tenant %s, got %s", DefaultTenantID, FromTenant(ctx))
	}

	customTenant := "100001"
	ctx = WithTenant(ctx, customTenant)
	if FromTenant(ctx) != customTenant {
		t.Fatalf("expected custom tenant %s, got %s", customTenant, FromTenant(ctx))
	}

	// 测试 HTTP 中间件
	handler := TenantMiddleware(func(w http.ResponseWriter, r *http.Request) {
		tenant := FromTenant(r.Context())
		w.Write([]byte(tenant))
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set(HeaderTenantID, "tenant_888")
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Body.String() != "tenant_888" {
		t.Fatalf("expected tenant_888 from header, got %s", rec.Body.String())
	}
}

func TestTenantPlugin_CRUD(t *testing.T) {
	db := setupTestDB(t)

	ctxTenantA := WithTenant(context.Background(), "TENANT_A")
	ctxTenantB := WithTenant(context.Background(), "TENANT_B")

	// 1. 测试单条插入自动注入租户 ID
	userA1 := User{Name: "Alice"}
	if err := db.WithContext(ctxTenantA).Create(&userA1).Error; err != nil {
		t.Fatalf("create userA1 failed: %v", err)
	}
	if userA1.TenantID != "TENANT_A" {
		t.Fatalf("expected tenant_id TENANT_A, got %s", userA1.TenantID)
	}

	// 2. 测试批量插入自动注入租户 ID
	usersA := []User{
		{Name: "Bob"},
		{Name: "Charlie"},
	}
	if err := db.WithContext(ctxTenantA).Create(&usersA).Error; err != nil {
		t.Fatalf("batch create usersA failed: %v", err)
	}
	for _, u := range usersA {
		if u.TenantID != "TENANT_A" {
			t.Fatalf("batch item expected tenant_id TENANT_A, got %s", u.TenantID)
		}
	}

	// 3. 租户 B 插入单条
	userB1 := User{Name: "David"}
	if err := db.WithContext(ctxTenantB).Create(&userB1).Error; err != nil {
		t.Fatalf("create userB1 failed: %v", err)
	}

	// 4. 查询隔离验证
	var countA int64
	if err := db.WithContext(ctxTenantA).Model(&User{}).Count(&countA).Error; err != nil {
		t.Fatalf("count A failed: %v", err)
	}
	if countA != 3 {
		t.Fatalf("expected 3 users for TENANT_A, got %d", countA)
	}

	var countB int64
	if err := db.WithContext(ctxTenantB).Model(&User{}).Count(&countB).Error; err != nil {
		t.Fatalf("count B failed: %v", err)
	}
	if countB != 1 {
		t.Fatalf("expected 1 user for TENANT_B, got %d", countB)
	}

	// 5. 更新隔离验证：租户 B 尝试更新租户 A 的用户
	res := db.WithContext(ctxTenantB).Model(&User{}).Where("id = ?", userA1.ID).Update("name", "HackedName")
	if res.Error != nil {
		t.Fatalf("update failed: %v", res.Error)
	}
	if res.RowsAffected != 0 {
		t.Fatalf("expected 0 rows affected when tenant B updates tenant A, got %d", res.RowsAffected)
	}

	// 验证 Alice 名字未被篡改
	var checkA User
	db.WithContext(ctxTenantA).First(&checkA, userA1.ID)
	if checkA.Name != "Alice" {
		t.Fatalf("user was unexpectedly modified to %s", checkA.Name)
	}

	// 6. 删除隔离验证：租户 B 尝试删除租户 A 的用户
	delRes := db.WithContext(ctxTenantB).Where("id = ?", userA1.ID).Delete(&User{})
	if delRes.Error != nil {
		t.Fatalf("delete failed: %v", delRes.Error)
	}
	if delRes.RowsAffected != 0 {
		t.Fatalf("expected 0 rows affected when tenant B deletes tenant A, got %d", delRes.RowsAffected)
	}

	// 7. 白名单表忽略租户过滤验证
	cfg := SysConfig{Key: "site_name", Value: "GoBlade"}
	if err := db.WithContext(ctxTenantA).Create(&cfg).Error; err != nil {
		t.Fatalf("create sys_config failed: %v", err)
	}
	var readCfg SysConfig
	if err := db.WithContext(ctxTenantB).Where("key = ?", "site_name").First(&readCfg).Error; err != nil {
		t.Fatalf("failed to query ignored table across tenant: %v", err)
	}
	if readCfg.Value != "GoBlade" {
		t.Fatalf("unexpected config value: %s", readCfg.Value)
	}
}

func TestIsValidTenantID(t *testing.T) {
	for _, valid := range []string{"000000", "a", "shop", "tenant_01-A", "123456789012"} {
		if !IsValidTenantID(valid) {
			t.Fatalf("expected valid tenant id %q", valid)
		}
	}
	for _, invalid := range []string{"", " ", " 000000", "000000 ", "1234567890123", "tenant.1", "tenant/1", "租户1"} {
		if IsValidTenantID(invalid) {
			t.Fatalf("expected invalid tenant id %q", invalid)
		}
	}
}

func TestTenantPlugin_CrossTenantAndUpdateProtection(t *testing.T) {
	db := setupTestDB(t)
	ctxA := WithTenant(context.Background(), "TENANT_A")
	ctxB := WithTenant(context.Background(), "TENANT_B")

	// 1. 普通创建拒绝写入与当前上下文不一致的 tenant_id（单条、批量、map）
	if err := db.WithContext(ctxA).Create(&User{Name: "CrossSingle", TenantID: "TENANT_B"}).Error; !errors.Is(err, ErrCrossTenantWrite) {
		t.Fatalf("expected ErrCrossTenantWrite for single struct, got %v", err)
	}
	batch := []User{{Name: "BatchOK"}, {Name: "BatchCross", TenantID: "TENANT_B"}}
	if err := db.WithContext(ctxA).Create(&batch).Error; !errors.Is(err, ErrCrossTenantWrite) {
		t.Fatalf("expected ErrCrossTenantWrite for batch slice, got %v", err)
	}
	if err := db.WithContext(ctxA).Model(&User{}).Create(map[string]any{"name": "MapCross", "tenant_id": "TENANT_B"}).Error; !errors.Is(err, ErrCrossTenantWrite) {
		t.Fatalf("expected ErrCrossTenantWrite for map create, got %v", err)
	}

	// map 未传 tenant_id 时自动注入当前租户
	okMap := map[string]any{"name": "MapOK"}
	if err := db.WithContext(ctxA).Model(&User{}).Create(okMap).Error; err != nil {
		t.Fatalf("map create with auto tenant failed: %v", err)
	}
	if okMap["tenant_id"] != "TENANT_A" {
		t.Fatalf("expected map tenant_id TENANT_A, got %v", okMap["tenant_id"])
	}

	// 2. WithCrossTenant 允许显式跨租户管理写入
	if err := db.WithContext(WithCrossTenant(ctxA)).Create(&User{Name: "CrossAllowed", TenantID: "TENANT_B"}).Error; err != nil {
		t.Fatalf("WithCrossTenant create failed: %v", err)
	}
	var countB int64
	if err := db.WithContext(ctxB).Model(&User{}).Where("name = ?", "CrossAllowed").Count(&countB).Error; err != nil || countB != 1 {
		t.Fatalf("expected CrossAllowed in TENANT_B, count=%d err=%v", countB, err)
	}

	// 3. 普通更新拒绝修改 tenant_id（Update / Updates(map) / Save）
	seed := User{Name: "Protected"}
	if err := db.WithContext(ctxA).Create(&seed).Error; err != nil {
		t.Fatalf("seed user failed: %v", err)
	}
	if err := db.WithContext(ctxA).Model(&User{}).Where("id = ?", seed.ID).Update("tenant_id", "TENANT_B").Error; !errors.Is(err, ErrTenantModification) {
		t.Fatalf("expected ErrTenantModification on Update(tenant_id), got %v", err)
	}
	if err := db.WithContext(ctxA).Model(&User{}).Where("id = ?", seed.ID).Updates(map[string]any{"name": "Changed", "tenant_id": "TENANT_B"}).Error; !errors.Is(err, ErrTenantModification) {
		t.Fatalf("expected ErrTenantModification on Updates(map), got %v", err)
	}
	if err := db.WithContext(ctxA).Model(&User{}).Where("id = ?", seed.ID).Updates(map[string]any{"TenantID": "TENANT_B"}).Error; !errors.Is(err, ErrTenantModification) {
		t.Fatalf("expected ErrTenantModification on Updates(TenantID), got %v", err)
	}

	tampered := seed
	tampered.TenantID = "TENANT_B"
	tampered.Name = "TamperedSave"
	if err := db.WithContext(ctxA).Save(&tampered).Error; !errors.Is(err, ErrTenantModification) {
		t.Fatalf("expected ErrTenantModification on Save changing tenant_id, got %v", err)
	}

	// 同租户正常 Save 应允许成功并保持原租户
	legit := seed
	legit.Name = "LegitSave"
	if err := db.WithContext(ctxA).Save(&legit).Error; err != nil {
		t.Fatalf("legit Save failed: %v", err)
	}
	var reloaded User
	if err := db.WithContext(ctxA).First(&reloaded, seed.ID).Error; err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	if reloaded.Name != "LegitSave" || reloaded.TenantID != "TENANT_A" {
		t.Fatalf("unexpected reloaded user after legit Save: %+v", reloaded)
	}
}

func TestTenantPlugin_WithCrossTenantQueryUpdateDelete(t *testing.T) {
	db := setupTestDB(t)
	ctxA := WithTenant(context.Background(), "CROSS_A")
	ctxB := WithTenant(context.Background(), "CROSS_B")

	if err := db.WithContext(ctxA).Create(&User{Name: "SharedTargetA"}).Error; err != nil {
		t.Fatalf("create SharedTargetA failed: %v", err)
	}
	if err := db.WithContext(ctxB).Create(&User{Name: "SharedTargetB"}).Error; err != nil {
		t.Fatalf("create SharedTargetB failed: %v", err)
	}

	// 1. Query: 普通租户仅看到本租户；WithCrossTenant 可跨租户查询全部记录。
	var normalCount int64
	if err := db.WithContext(ctxA).Model(&User{}).Where("name LIKE ?", "SharedTarget%").Count(&normalCount).Error; err != nil {
		t.Fatalf("normal query failed: %v", err)
	}
	if normalCount != 1 {
		t.Fatalf("expected normal query count 1, got %d", normalCount)
	}
	var crossUsers []User
	if err := db.WithContext(WithCrossTenant(ctxA)).Where("name LIKE ?", "SharedTarget%").Order("id asc").Find(&crossUsers).Error; err != nil {
		t.Fatalf("cross-tenant query failed: %v", err)
	}
	if len(crossUsers) != 2 {
		t.Fatalf("expected cross-tenant query count 2, got %d", len(crossUsers))
	}

	// 2. Update: WithCrossTenant 可跨租户批量更新多个租户的匹配记录。
	updRes := db.WithContext(WithCrossTenant(ctxA)).Model(&User{}).Where("name LIKE ?", "SharedTarget%").Update("name", "UpdatedAcrossTenants")
	if updRes.Error != nil {
		t.Fatalf("cross-tenant update failed: %v", updRes.Error)
	}
	if updRes.RowsAffected != 2 {
		t.Fatalf("expected 2 rows updated across tenants, got %d", updRes.RowsAffected)
	}

	// 3. Delete: WithCrossTenant 可跨租户批量删除多个租户的匹配记录。
	delRes := db.WithContext(WithCrossTenant(ctxA)).Where("name = ?", "UpdatedAcrossTenants").Delete(&User{})
	if delRes.Error != nil {
		t.Fatalf("cross-tenant delete failed: %v", delRes.Error)
	}
	if delRes.RowsAffected != 2 {
		t.Fatalf("expected 2 rows deleted across tenants, got %d", delRes.RowsAffected)
	}

	var remaining int64
	if err := db.WithContext(WithCrossTenant(ctxA)).Model(&User{}).Where("name IN ?", []string{"SharedTargetA", "SharedTargetB", "UpdatedAcrossTenants"}).Count(&remaining).Error; err != nil {
		t.Fatalf("remaining count failed: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("expected 0 remaining users after cross-tenant delete, got %d", remaining)
	}
}
