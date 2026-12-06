package database

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"gorm.io/gorm"
)

// auditBusinessRecord 测试标准业务实体（使用 snowflake.ID 与 int64 混合测试）
type auditBusinessRecord struct {
	ID         int64        `gorm:"primaryKey;autoIncrement;column:id"`
	TenantID   string       `gorm:"column:tenant_id"`
	Title      string       `gorm:"column:title"`
	DeptID     int64        `gorm:"column:dept_id"`
	CreateUser snowflake.ID `gorm:"column:create_user"`
	CreateDept snowflake.ID `gorm:"column:create_dept"`
	CreateTime time.Time    `gorm:"column:create_time"`
	UpdateUser int64        `gorm:"column:update_user"`
	UpdateTime time.Time    `gorm:"column:update_time"`
	Status     int          `gorm:"column:status"`
	IsDeleted  int          `gorm:"column:is_deleted"`
}

func (auditBusinessRecord) TableName() string {
	return "blade_audit_record"
}

func setupAuditAndDataScopeDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatalf("failed to open sqlite memory db: %v", err)
	}

	if err := db.Use(tenant.NewTenantPlugin()); err != nil {
		t.Fatalf("failed to register TenantPlugin: %v", err)
	}
	if err := db.Use(NewAuditPlugin()); err != nil {
		t.Fatalf("failed to register AuditPlugin: %v", err)
	}
	if err := db.Use(NewDataScopePlugin()); err != nil {
		t.Fatalf("failed to register DataScopePlugin: %v", err)
	}

	if err := db.AutoMigrate(&auditBusinessRecord{}); err != nil {
		t.Fatalf("failed to auto migrate: %v", err)
	}
	return db
}

func TestAuditPlugin_CreateAndUpdate(t *testing.T) {
	db := setupAuditAndDataScopeDB(t)

	claimsCreator := &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   1001,
		DeptID:   2001,
		Account:  "creator",
	}
	ctxCreate := tenant.WithTenant(context.Background(), "000000")
	ctxCreate = jwt.WithClaims(ctxCreate, claimsCreator)

	// 1. 单条插入自动填充 create_user, create_dept, update_user, create_time, update_time；并保留合法零值 status=0
	single := auditBusinessRecord{
		Title:  "Single Doc",
		DeptID: 2001,
	}
	if err := db.WithContext(ctxCreate).Create(&single).Error; err != nil {
		t.Fatalf("single create failed: %v", err)
	}
	if single.CreateUser != snowflake.ID(1001) {
		t.Fatalf("expected create_user=1001, got %d", single.CreateUser)
	}
	if single.CreateDept != snowflake.ID(2001) {
		t.Fatalf("expected create_dept=2001, got %d", single.CreateDept)
	}
	if single.UpdateUser != 1001 {
		t.Fatalf("expected update_user=1001, got %d", single.UpdateUser)
	}
	if single.CreateTime.IsZero() || single.UpdateTime.IsZero() {
		t.Fatalf("expected non-zero create_time and update_time")
	}
	if single.Status != 0 {
		t.Fatalf("expected zero status=0 to be preserved, got %d", single.Status)
	}
	if single.IsDeleted != 0 {
		t.Fatalf("expected default is_deleted=0, got %d", single.IsDeleted)
	}

	// 2. 批量切片插入 & 显式赋值不覆盖验证
	batch := []auditBusinessRecord{
		{Title: "Batch Item 1", DeptID: 2001},
		{Title: "Batch Item 2", DeptID: 2002, CreateUser: snowflake.ID(9999), CreateDept: snowflake.ID(8888)},
	}
	if err := db.WithContext(ctxCreate).Create(&batch).Error; err != nil {
		t.Fatalf("batch create failed: %v", err)
	}
	if batch[0].CreateUser != snowflake.ID(1001) || batch[0].CreateDept != snowflake.ID(2001) || batch[0].UpdateUser != 1001 {
		t.Fatalf("batch[0] audit fields not auto-filled properly: %+v", batch[0])
	}
	if batch[0].CreateTime.IsZero() {
		t.Fatalf("batch[0] create_time is zero")
	}
	// 验证 batch[1] 显式指定的 CreateUser / CreateDept 未被覆盖
	if batch[1].CreateUser != snowflake.ID(9999) || batch[1].CreateDept != snowflake.ID(8888) {
		t.Fatalf("batch[1] explicit audit fields should not be overwritten, got: %+v", batch[1])
	}
	if batch[1].UpdateUser != 1001 {
		t.Fatalf("batch[1] update_user expected 1001, got %d", batch[1].UpdateUser)
	}

	// 3. 更新时自动刷新 update_user 与 update_time
	claimsUpdater := &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   3003,
		DeptID:   4004,
		Account:  "updater",
	}
	ctxUpdate := tenant.WithTenant(context.Background(), "000000")
	ctxUpdate = jwt.WithClaims(ctxUpdate, claimsUpdater)

	if err := db.WithContext(ctxUpdate).
		Model(&auditBusinessRecord{}).
		Where("id = ?", single.ID).
		Update("title", "Updated Single Doc").Error; err != nil {
		t.Fatalf("update failed: %v", err)
	}

	var updated auditBusinessRecord
	if err := db.WithContext(ctxUpdate).First(&updated, single.ID).Error; err != nil {
		t.Fatalf("query updated record failed: %v", err)
	}
	if updated.Title != "Updated Single Doc" {
		t.Fatalf("expected updated title, got %s", updated.Title)
	}
	if updated.UpdateUser != 3003 {
		t.Fatalf("expected update_user=3003 after update, got %d", updated.UpdateUser)
	}
	if updated.CreateUser != snowflake.ID(1001) {
		t.Fatalf("expected create_user to remain 1001, got %d", updated.CreateUser)
	}
}

func TestDataScopePlugin_FiveLevelsAndTenantOverlay(t *testing.T) {
	db := setupAuditAndDataScopeDB(t)

	// 准备测试数据：
	// 租户 000000 下：
	// - 记录 1: dept_id=10, create_user=101
	// - 记录 2: dept_id=11 (10 的子部门), create_user=102
	// - 记录 3: dept_id=20 (其他部门), create_user=103
	// 租户 999999 下：
	// - 记录 4: dept_id=10, create_user=101 (跨租户同部门同用户，用于验证与 TenantPlugin 叠加隔离)
	seedTenant0 := tenant.WithTenant(context.Background(), "000000")
	recordsT0 := []auditBusinessRecord{
		{Title: "Dept10-User101", DeptID: 10, CreateUser: 101, CreateDept: 10},
		{Title: "Dept11-User102", DeptID: 11, CreateUser: 102, CreateDept: 11},
		{Title: "Dept20-User103", DeptID: 20, CreateUser: 103, CreateDept: 20},
	}
	if err := db.WithContext(seedTenant0).Create(&recordsT0).Error; err != nil {
		t.Fatalf("seed tenant 000000 failed: %v", err)
	}

	seedTenant9 := tenant.WithTenant(context.Background(), "999999")
	recordT9 := auditBusinessRecord{Title: "OtherTenant-Dept10", DeptID: 10, CreateUser: 101, CreateDept: 10}
	if err := db.WithContext(seedTenant9).Create(&recordT9).Error; err != nil {
		t.Fatalf("seed tenant 999999 failed: %v", err)
	}

	baseCtx := tenant.WithTenant(context.Background(), "000000")
	baseCtx = jwt.WithClaims(baseCtx, &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   101,
		DeptID:   10,
	})

	// 1. DataScopeAll (全部数据权限：可见当前租户下全部 3 条，不含其他租户)
	t.Run("DataScopeAll", func(t *testing.T) {
		ctx := WithDataScope(baseCtx, DataScope{Type: DataScopeAll})
		var list []auditBusinessRecord
		if err := db.WithContext(ctx).Find(&list).Error; err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if len(list) != 3 {
			t.Fatalf("expected 3 records for DataScopeAll, got %d", len(list))
		}
	})

	// 2. DataScopeCustom (自定义部门数据权限：指定 dept_id IN (10, 20)，可见 2 条)
	t.Run("DataScopeCustom", func(t *testing.T) {
		ctx := WithDataScope(baseCtx, DataScope{
			Type:    DataScopeCustom,
			DeptIDs: []int64{10, 20},
		})
		var list []auditBusinessRecord
		if err := db.WithContext(ctx).Find(&list).Error; err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if len(list) != 2 {
			t.Fatalf("expected 2 records for DataScopeCustom [10, 20], got %d", len(list))
		}
	})

	// 3. DataScopeDept (本级部门数据权限：自动从 BladeClaims.DeptID=10 回退，可见 1 条)
	t.Run("DataScopeDept", func(t *testing.T) {
		ctx := WithDataScope(baseCtx, DataScope{
			Type: DataScopeDept,
		})
		var list []auditBusinessRecord
		if err := db.WithContext(ctx).Find(&list).Error; err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if len(list) != 1 || list[0].DeptID != 10 {
			t.Fatalf("expected 1 record with dept_id=10 for DataScopeDept, got %+v", list)
		}
	})

	// 4. DataScopeDeptAndChild (本级及子部门数据权限：dept_id IN (10, 11)，可见 2 条)
	t.Run("DataScopeDeptAndChild", func(t *testing.T) {
		ctx := WithDataScope(baseCtx, DataScope{
			Type:    DataScopeDeptAndChild,
			DeptIDs: []int64{10, 11},
		})
		var list []auditBusinessRecord
		if err := db.WithContext(ctx).Find(&list).Error; err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if len(list) != 2 {
			t.Fatalf("expected 2 records for DataScopeDeptAndChild [10, 11], got %d", len(list))
		}
	})

	// 5. DataScopeSelf (仅本人数据权限：自动从 BladeClaims.UserID=101 回退，匹配 create_user=101，可见 1 条)
	t.Run("DataScopeSelf", func(t *testing.T) {
		ctx := WithDataScope(baseCtx, DataScope{
			Type: DataScopeSelf,
		})
		var list []auditBusinessRecord
		if err := db.WithContext(ctx).Find(&list).Error; err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if len(list) != 1 || list[0].CreateUser != snowflake.ID(101) {
			t.Fatalf("expected 1 record with create_user=101 for DataScopeSelf, got %+v", list)
		}
	})

	// 6. 复杂 OR 查询条件与 DataScope + TenantPlugin 叠加（防止 OR 运算符优先级导致跨租户/跨部门越权泄露）
	t.Run("ComplexOrCondition_NoCrossTenantOrCrossScopeLeak", func(t *testing.T) {
		ctx := WithDataScope(baseCtx, DataScope{
			Type: DataScopeDept, // 仅限本部门 dept_id=10
		})
		var list []auditBusinessRecord
		// 业务层传入含 OR 的条件，尝试命中 dept_id=20 或其他租户的标题
		err := db.WithContext(ctx).
			Where("title = ? OR title = ? OR title = ?", "Dept10-User101", "Dept20-User103", "OtherTenant-Dept10").
			Find(&list).Error
		if err != nil {
			t.Fatalf("complex OR query failed: %v", err)
		}
		if len(list) != 1 || list[0].TenantID != "000000" || list[0].DeptID != 10 {
			t.Fatalf("OR condition bypassed Tenant or DataScope isolation! got: %+v", list)
		}
	})

	// 7. DataScopeCustom 空部门列表防越权兜底（未分配任何部门时返回 0 条，绝不能退化为查全表）
	t.Run("DataScopeCustom_EmptyDeptIDs_ReturnsZero", func(t *testing.T) {
		ctx := WithDataScope(baseCtx, DataScope{
			Type:    DataScopeCustom,
			DeptIDs: []int64{},
		})
		var list []auditBusinessRecord
		if err := db.WithContext(ctx).Find(&list).Error; err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if len(list) != 0 {
			t.Fatalf("expected 0 records when DataScopeCustom has empty DeptIDs, got %d", len(list))
		}
	})
}

func TestAuditPlugin_UpdateRefreshesAndProtectsImmutableMetadata(t *testing.T) {
	db := setupAuditAndDataScopeDB(t)

	type embeddedTenantDoc struct {
		TenantEntity
		Title string `gorm:"column:title"`
	}
	if err := db.AutoMigrate(&embeddedTenantDoc{}); err != nil {
		t.Fatalf("auto migrate embeddedTenantDoc failed: %v", err)
	}

	ctxCreator := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   1001,
		DeptID:   2001,
	})
	doc := embeddedTenantDoc{
		TenantEntity: TenantEntity{
			BaseEntity: BaseEntity{
				ID:     snowflake.ID(5001),
				Status: 2,
			},
		},
		Title: "Initial",
	}
	if err := db.WithContext(ctxCreator).Create(&doc).Error; err != nil {
		t.Fatalf("create doc failed: %v", err)
	}
	if doc.TenantID != "100001" || doc.CreateUser != snowflake.ID(1001) || doc.CreateDept != snowflake.ID(2001) || doc.UpdateUser != snowflake.ID(1001) {
		t.Fatalf("unexpected initial audit fields: %+v", doc)
	}
	if doc.Status != 2 || doc.IsDeleted != 0 {
		t.Fatalf("expected explicit status=2 and is_deleted=0, got status=%d is_deleted=%d", doc.Status, doc.IsDeleted)
	}

	origCreateTime := doc.CreateTime
	origUpdateTime := doc.UpdateTime
	time.Sleep(5 * time.Millisecond)

	// 1. 先查后 Save：必须刷新 update_user / update_time，且不得覆盖 create_user / create_dept / create_time
	var loaded embeddedTenantDoc
	if err := db.WithContext(ctxCreator).First(&loaded, doc.ID).Error; err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	loaded.Title = "SavedByEditor"
	loaded.CreateUser = snowflake.ID(9999)
	loaded.CreateDept = snowflake.ID(8888)
	loaded.CreateTime = time.Unix(100, 0).UTC()

	ctxEditor := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   3003,
		DeptID:   4004,
	})
	if err := db.WithContext(ctxEditor).Save(&loaded).Error; err != nil {
		t.Fatalf("save failed: %v", err)
	}

	var afterSave embeddedTenantDoc
	if err := db.WithContext(ctxEditor).First(&afterSave, doc.ID).Error; err != nil {
		t.Fatalf("query after save failed: %v", err)
	}
	if afterSave.Title != "SavedByEditor" {
		t.Fatalf("expected title SavedByEditor, got %s", afterSave.Title)
	}
	if afterSave.UpdateUser != snowflake.ID(3003) {
		t.Fatalf("expected update_user=3003 on Save, got %d", afterSave.UpdateUser)
	}
	if !afterSave.UpdateTime.After(origUpdateTime) {
		t.Fatalf("expected update_time to advance after Save: orig=%v, new=%v", origUpdateTime, afterSave.UpdateTime)
	}
	if afterSave.CreateUser != snowflake.ID(1001) || afterSave.CreateDept != snowflake.ID(2001) || !afterSave.CreateTime.Equal(origCreateTime) {
		t.Fatalf("immutable create metadata mutated on Save: got user=%d dept=%d time=%v (want 1001/2001/%v)", afterSave.CreateUser, afterSave.CreateDept, afterSave.CreateTime, origCreateTime)
	}

	// 2. Updates(map) 尝试篡改 create_* 与旧 update_user 时，必须保护 create_* 并刷新为当前用户
	time.Sleep(5 * time.Millisecond)
	ctxSecond := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   5005,
		DeptID:   6006,
	})
	if err := db.WithContext(ctxSecond).Model(&embeddedTenantDoc{}).Where("id = ?", doc.ID).Updates(map[string]any{
		"title":       "MapUpdated",
		"create_user": int64(9999),
		"create_dept": int64(8888),
		"create_time": time.Unix(200, 0).UTC(),
		"update_user": int64(7777),
	}).Error; err != nil {
		t.Fatalf("map update failed: %v", err)
	}

	var afterMap embeddedTenantDoc
	if err := db.WithContext(ctxSecond).First(&afterMap, doc.ID).Error; err != nil {
		t.Fatalf("query after map update failed: %v", err)
	}
	if afterMap.Title != "MapUpdated" || afterMap.UpdateUser != snowflake.ID(5005) {
		t.Fatalf("expected title MapUpdated and update_user=5005, got title=%s update_user=%d", afterMap.Title, afterMap.UpdateUser)
	}
	if afterMap.CreateUser != snowflake.ID(1001) || afterMap.CreateDept != snowflake.ID(2001) || !afterMap.CreateTime.Equal(origCreateTime) {
		t.Fatalf("immutable create metadata mutated on map update: got %+v", afterMap)
	}

	// 3. WithSkipAudit 允许显式跳过 AuditPlugin 更新审计刷新（验证无 autoUpdateTime 标签的模型保持原 update_user 与 update_time）
	skipRec := auditBusinessRecord{Title: "SkipBase", DeptID: 2001}
	if err := db.WithContext(ctxCreator).Create(&skipRec).Error; err != nil {
		t.Fatalf("create skipRec failed: %v", err)
	}
	prevUpdateTime := skipRec.UpdateTime
	time.Sleep(5 * time.Millisecond)
	if err := db.WithContext(WithSkipAudit(ctxEditor)).Model(&auditBusinessRecord{}).Where("id = ?", skipRec.ID).Update("title", "SkipAuditTitle").Error; err != nil {
		t.Fatalf("skip audit update failed: %v", err)
	}
	var afterSkip auditBusinessRecord
	if err := db.WithContext(ctxEditor).First(&afterSkip, skipRec.ID).Error; err != nil {
		t.Fatalf("query after skip audit failed: %v", err)
	}
	if afterSkip.Title != "SkipAuditTitle" || afterSkip.UpdateUser != int64(1001) || !afterSkip.UpdateTime.Equal(prevUpdateTime) {
		t.Fatalf("expected WithSkipAudit to preserve update_user=1001 and update_time=%v, got %+v", prevUpdateTime, afterSkip)
	}
}

func TestAuditPlugin_CST8TimezoneAlwaysPersistsUTC(t *testing.T) {
	origLocal := time.Local
	time.Local = time.FixedZone("CST", 8*3600)
	t.Cleanup(func() {
		time.Local = origLocal
	})

	cfg := Config{TablePrefix: "blade_"}
	cfg.applyDefaults()
	gormCfg := newGormConfig(cfg, nil)
	if gormCfg.NowFunc == nil {
		t.Fatal("expected InitGorm config to set NowFunc")
	}
	if loc := gormCfg.NowFunc().Location(); loc != time.UTC {
		t.Fatalf("expected gorm NowFunc to return UTC, got %v", loc)
	}

	db, err := gorm.Open(sqlite.Open(":memory:"), gormCfg)
	if err != nil {
		t.Fatalf("failed to open sqlite memory db: %v", err)
	}
	if err := db.Use(tenant.NewTenantPlugin()); err != nil {
		t.Fatalf("failed to register TenantPlugin: %v", err)
	}
	if err := db.Use(NewAuditPlugin()); err != nil {
		t.Fatalf("failed to register AuditPlugin: %v", err)
	}

	type cstTenantDoc struct {
		TenantEntity
		Title string `gorm:"column:title"`
	}
	if err := db.AutoMigrate(&cstTenantDoc{}); err != nil {
		t.Fatalf("auto migrate cstTenantDoc failed: %v", err)
	}

	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   1001,
		DeptID:   2001,
	})

	beforeUTC := time.Now().UTC()
	doc := cstTenantDoc{
		TenantEntity: TenantEntity{
			BaseEntity: BaseEntity{
				ID: snowflake.ID(6001),
			},
		},
		Title: "CST8-Create",
	}
	if err := db.WithContext(ctx).Create(&doc).Error; err != nil {
		t.Fatalf("create failed: %v", err)
	}
	afterUTC := time.Now().UTC()

	assertUTCWallClock := func(label string, ts time.Time) {
		t.Helper()
		if ts.Location() != time.UTC {
			t.Fatalf("%s expected UTC location, got %v (%v)", label, ts.Location(), ts)
		}
		// 模拟 PostgreSQL TIMESTAMP WITHOUT TIME ZONE 剥离偏移后再按 UTC 读回的场景：
		// 若写入的是 CST(+8) 本地时间，剥离偏移后按 UTC 解释会超前 8 小时。
		stripped := time.Date(ts.Year(), ts.Month(), ts.Day(), ts.Hour(), ts.Minute(), ts.Second(), ts.Nanosecond(), time.UTC)
		if stripped.Before(beforeUTC.Add(-time.Second)) || stripped.After(afterUTC.Add(time.Second)) {
			t.Fatalf("%s wall clock drifted from UTC window [%v, %v]: got %v", label, beforeUTC, afterUTC, stripped)
		}
	}

	assertUTCWallClock("Create.CreateTime", doc.CreateTime)
	assertUTCWallClock("Create.UpdateTime", doc.UpdateTime)

	time.Sleep(5 * time.Millisecond)
	beforeSaveUTC := time.Now().UTC()
	doc.Title = "CST8-Save"
	if err := db.WithContext(ctx).Save(&doc).Error; err != nil {
		t.Fatalf("save failed: %v", err)
	}
	afterSaveUTC := time.Now().UTC()
	if doc.UpdateTime.Location() != time.UTC {
		t.Fatalf("Save.UpdateTime expected UTC location, got %v", doc.UpdateTime.Location())
	}
	strippedSave := time.Date(doc.UpdateTime.Year(), doc.UpdateTime.Month(), doc.UpdateTime.Day(), doc.UpdateTime.Hour(), doc.UpdateTime.Minute(), doc.UpdateTime.Second(), doc.UpdateTime.Nanosecond(), time.UTC)
	if strippedSave.Before(beforeSaveUTC.Add(-time.Second)) || strippedSave.After(afterSaveUTC.Add(time.Second)) {
		t.Fatalf("Save.UpdateTime wall clock drifted from UTC window [%v, %v]: got %v", beforeSaveUTC, afterSaveUTC, strippedSave)
	}

	time.Sleep(5 * time.Millisecond)
	beforeUpdatesUTC := time.Now().UTC()
	if err := db.WithContext(ctx).Model(&cstTenantDoc{}).Where("id = ?", doc.ID).Update("title", "CST8-Update").Error; err != nil {
		t.Fatalf("update failed: %v", err)
	}
	afterUpdatesUTC := time.Now().UTC()

	var reloaded cstTenantDoc
	if err := db.WithContext(ctx).First(&reloaded, doc.ID).Error; err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	strippedReloaded := time.Date(reloaded.UpdateTime.Year(), reloaded.UpdateTime.Month(), reloaded.UpdateTime.Day(), reloaded.UpdateTime.Hour(), reloaded.UpdateTime.Minute(), reloaded.UpdateTime.Second(), reloaded.UpdateTime.Nanosecond(), time.UTC)
	if strippedReloaded.Before(beforeUpdatesUTC.Add(-time.Second)) || strippedReloaded.After(afterUpdatesUTC.Add(time.Second)) {
		t.Fatalf("Update.UpdateTime wall clock drifted from UTC window [%v, %v]: got %v", beforeUpdatesUTC, afterUpdatesUTC, strippedReloaded)
	}
}
