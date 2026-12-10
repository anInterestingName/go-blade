// Package database 提供 GORM 数据库连接配置、多租户隔离、自动审计与行级数据权限驱动支持。
package database

import (
	"context"
	"reflect"
	"strings"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

const (
	// AuditColumnCreateUser 创建人 ID 标准列名 ("create_user")
	AuditColumnCreateUser = "create_user"
	// AuditColumnCreateDept 创建部门 ID 标准列名 ("create_dept")
	AuditColumnCreateDept = "create_dept"
	// AuditColumnCreateTime 创建时间标准列名 ("create_time")
	AuditColumnCreateTime = "create_time"
	// AuditColumnUpdateUser 更新人 ID 标准列名 ("update_user")
	AuditColumnUpdateUser = "update_user"
	// AuditColumnUpdateTime 更新时间标准列名 ("update_time")
	AuditColumnUpdateTime = "update_time"
	// AuditColumnIsDeleted 逻辑删除标准列名 ("is_deleted")
	AuditColumnIsDeleted = "is_deleted"
	// AuditColumnStatus 业务状态标准列名 ("status")
	AuditColumnStatus = "status"
)

// AuditPlugin GORM 自动审计插件：在数据创建与更新阶段，自动从上下文 BladeClaims 提取当前登录用户身份，
// 填充 create_user、create_dept、update_user、create_time、update_time 与 is_deleted 等标准审计字段，
// 并在更新阶段保护创建期只读元数据不被篡改。
type AuditPlugin struct{}

type skipAuditContextKey struct{}

// WithSkipAudit 标记当前数据库上下文跳过更新审计自动覆盖，仅用于经授权的内部维护或历史补偿任务。
func WithSkipAudit(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, skipAuditContextKey{}, true)
}

// ShouldSkipAudit 判断上下文是否显式声明跳过更新审计覆盖。
func ShouldSkipAudit(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(skipAuditContextKey{}).(bool)
	return v
}

// NewAuditPlugin 构造并返回一个 AuditPlugin 自动审计插件实例。
func NewAuditPlugin() *AuditPlugin {
	return &AuditPlugin{}
}

// Name 返回当前审计插件在 GORM 中的唯一注册名称。
func (p *AuditPlugin) Name() string {
	return "blade_audit_plugin"
}

// Initialize 向 GORM 注册 Create 与 Update 生命周期的前置审计钩子。
func (p *AuditPlugin) Initialize(db *gorm.DB) error {
	_ = db.Callback().Create().Before("gorm:create").Register("blade:audit_create", p.createCallback)
	_ = db.Callback().Update().Before("gorm:update").Register("blade:audit_update", p.updateCallback)
	return nil
}

var (
	immutableCreateCols = []string{AuditColumnCreateUser, AuditColumnCreateDept, AuditColumnCreateTime}
	snowflakeIDType     = reflect.TypeOf(snowflake.ID(0))
	int64Type           = reflect.TypeOf(int64(0))
)

type auditCreateFields struct {
	createUser *schema.Field
	updateUser *schema.Field
	createDept *schema.Field
	createTime *schema.Field
	updateTime *schema.Field
	isDeleted  *schema.Field
}

func resolveAuditCreateFields(s *schema.Schema) auditCreateFields {
	return auditCreateFields{
		createUser: s.LookUpField(AuditColumnCreateUser),
		updateUser: s.LookUpField(AuditColumnUpdateUser),
		createDept: s.LookUpField(AuditColumnCreateDept),
		createTime: s.LookUpField(AuditColumnCreateTime),
		updateTime: s.LookUpField(AuditColumnUpdateTime),
		isDeleted:  s.LookUpField(AuditColumnIsDeleted),
	}
}

// createCallback 插入前置钩子：支持单条结构体与批量切片/数组模型插入的审计字段自动填充。
func (p *AuditPlugin) createCallback(db *gorm.DB) {
	stmt := db.Statement
	if stmt == nil || stmt.Schema == nil {
		return
	}

	claims := jwt.FromClaims(stmt.Context)
	now := time.Now().UTC()

	val := stmt.ReflectValue
	for val.Kind() == reflect.Pointer || val.Kind() == reflect.Interface {
		if val.IsNil() {
			return
		}
		val = val.Elem()
	}

	fields := resolveAuditCreateFields(stmt.Schema)
	switch val.Kind() {
	case reflect.Slice, reflect.Array:
		for i := 0; i < val.Len(); i++ {
			p.applyCreateAuditToStruct(stmt.Context, &fields, val.Index(i), claims, now)
		}
	case reflect.Struct:
		p.applyCreateAuditToStruct(stmt.Context, &fields, val, claims, now)
	}
}

// applyCreateAuditToStruct 对单个结构体实例按需填充创建期审计字段（仅在字段为零值时注入，不覆盖显式赋值）。
func (p *AuditPlugin) applyCreateAuditToStruct(
	ctx context.Context,
	fields *auditCreateFields,
	val reflect.Value,
	claims *jwt.BladeClaims,
	now time.Time,
) {
	for val.Kind() == reflect.Pointer || val.Kind() == reflect.Interface {
		if val.IsNil() {
			return
		}
		val = val.Elem()
	}
	if !val.IsValid() || val.Kind() != reflect.Struct {
		return
	}

	if claims != nil {
		if claims.UserID > 0 {
			setIntFieldIfZero(ctx, fields.createUser, val, claims.UserID)
			setIntFieldIfZero(ctx, fields.updateUser, val, claims.UserID)
		}
		if claims.DeptID > 0 {
			setIntFieldIfZero(ctx, fields.createDept, val, claims.DeptID)
		}
	}

	setTimeFieldIfZero(ctx, fields.createTime, val, now)
	setTimeFieldIfZero(ctx, fields.updateTime, val, now)

	// 初始化逻辑删除标记 is_deleted = 0；不再强行改写合法零值 status。
	setIntFieldIfZero(ctx, fields.isDeleted, val, 0)
}

// updateCallback 更新前置钩子：保护创建期只读元数据，并刷新 update_user 与 update_time。
func (p *AuditPlugin) updateCallback(db *gorm.DB) {
	stmt := db.Statement
	if stmt == nil || stmt.Schema == nil {
		return
	}
	if ShouldSkipAudit(stmt.Context) {
		return
	}

	claims := jwt.FromClaims(stmt.Context)
	now := time.Now().UTC()

	// 1. 保护创建期只读元数据：禁止普通更新路径（含 Save、结构体 Updates 与 map Updates）篡改 create_user、create_dept、create_time。
	protectImmutableCreateColumns(stmt)

	val := stmt.ReflectValue
	for val.Kind() == reflect.Pointer || val.Kind() == reflect.Interface {
		if val.IsNil() {
			break
		}
		val = val.Elem()
	}

	// 2. 当上下文存在有效用户身份时，无论结构体现有 UpdateUser 是否非零（如先查后 Save），一律刷新为当前操作人。
	if fUpdateUser := stmt.Schema.LookUpField(AuditColumnUpdateUser); fUpdateUser != nil && claims != nil && claims.UserID > 0 {
		converted := convertIntValueForField(fUpdateUser, claims.UserID)
		if val.IsValid() && val.Kind() == reflect.Struct {
			_ = fUpdateUser.Set(stmt.Context, val, converted)
		}
		setDestUpdateColumn(stmt, fUpdateUser, AuditColumnUpdateUser, converted)
	}

	// 3. 无条件刷新 update_time 为当前时间（而非仅在零值时填充）。
	if fUpdateTime := stmt.Schema.LookUpField(AuditColumnUpdateTime); fUpdateTime != nil {
		if val.IsValid() && val.Kind() == reflect.Struct {
			_ = fUpdateTime.Set(stmt.Context, val, now)
		}
		setDestUpdateColumn(stmt, fUpdateTime, AuditColumnUpdateTime, now)
	}
}

// protectImmutableCreateColumns 阻止普通更新路径覆盖 create_user、create_dept、create_time。
func protectImmutableCreateColumns(stmt *gorm.Statement) {
	stmt.Omit(immutableCreateCols...)

	destMap, isDestMap := stmt.Dest.(map[string]any)
	if len(stmt.Selects) == 0 && !isDestMap {
		return
	}

	var fieldNames [3]string
	if stmt.Schema != nil {
		for i, col := range immutableCreateCols {
			if f := stmt.Schema.LookUpField(col); f != nil {
				fieldNames[i] = f.Name
			}
		}
	}

	if len(stmt.Selects) > 0 {
		filtered := stmt.Selects[:0]
		for _, sel := range stmt.Selects {
			if isImmutableCreateKey(sel, fieldNames) {
				continue
			}
			filtered = append(filtered, sel)
		}
		stmt.Selects = filtered
	}

	if isDestMap {
		for k := range destMap {
			if isImmutableCreateKey(k, fieldNames) {
				delete(destMap, k)
			}
		}
	}
}

func isImmutableCreateKey(key string, fieldNames [3]string) bool {
	trimmed := strings.TrimSpace(key)
	for i, col := range immutableCreateCols {
		if strings.EqualFold(trimmed, col) {
			return true
		}
		if fieldNames[i] != "" && strings.EqualFold(trimmed, fieldNames[i]) {
			return true
		}
	}
	return false
}

// setDestUpdateColumn 将最新的更新审计值写入当前 Statement 的更新目标（map 直接覆写，其余走 SetColumn）。
func setDestUpdateColumn(stmt *gorm.Statement, field *schema.Field, colName string, val any) {
	if d, ok := stmt.Dest.(map[string]any); ok {
		if field != nil && field.Name != "" && field.Name != colName {
			delete(d, field.Name)
		}
		d[colName] = val
		return
	}
	stmt.SetColumn(colName, val, true)
}

// convertIntValueForField 将 int64 审计值转换为目标字段匹配的底层 Go 类型（兼容 snowflake.ID、int64、int 等）。
func convertIntValueForField(field *schema.Field, v int64) any {
	if field == nil || field.FieldType == nil {
		return v
	}
	ft := field.FieldType
	for ft.Kind() == reflect.Pointer {
		ft = ft.Elem()
	}
	if ft == snowflakeIDType {
		return snowflake.ID(v)
	}
	if ft == int64Type {
		return v
	}
	switch ft.Kind() {
	case reflect.Int64:
		return reflect.ValueOf(v).Convert(ft).Interface()
	case reflect.Int:
		return int(v)
	case reflect.Int32:
		return int32(v)
	case reflect.Uint64:
		return uint64(v)
	case reflect.Uint:
		return uint(v)
	default:
		return v
	}
}

// setIntFieldIfZero 当目标整型字段存在且当前为零值时，自动注入指定整型值（兼容 int64、snowflake.ID、int、int32 等）。
func setIntFieldIfZero(ctx context.Context, field *schema.Field, structVal reflect.Value, target int64) {
	if field == nil || !structVal.IsValid() {
		return
	}
	_, isZero := field.ValueOf(ctx, structVal)
	if !isZero {
		return
	}
	_ = field.Set(ctx, structVal, convertIntValueForField(field, target))
}

// setTimeFieldIfZero 当目标时间字段存在且当前为零值时，自动注入指定时间。
func setTimeFieldIfZero(ctx context.Context, field *schema.Field, structVal reflect.Value, now time.Time) {
	if field == nil || !structVal.IsValid() {
		return
	}
	_, isZero := field.ValueOf(ctx, structVal)
	if !isZero {
		return
	}
	_ = field.Set(ctx, structVal, now)
}
