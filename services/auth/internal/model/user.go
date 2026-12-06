// Package model 定义认证服务的数据持久化模型。
package model

import (
	"time"

	"github.com/go-blade/pkg/snowflake"
	"golang.org/x/crypto/bcrypt"
)

// User 系统用户实体，映射数据库表 `blade_user`。
// 主键与关键外键采用 snowflake.ID，序列化至 JSON 时自动转换为字符串，防止前端精度溢出。
type User struct {
	// ID 雪花算法主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号，配合 pkg/tenant 插件进行自动物理隔离
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000'" json:"tenant_id"`
	// Account 登录账号
	Account string `gorm:"column:account;type:varchar(254);not null;index" json:"account"`
	// Password 加密密码（bcrypt 密文）
	Password string `gorm:"column:password;type:varchar(100);not null" json:"-"`
	// Name 用户姓名
	Name string `gorm:"column:name;type:varchar(20);not null" json:"name"`
	// RealName 真实别名
	RealName string `gorm:"column:real_name;type:varchar(20)" json:"real_name"`
	// Avatar 用户头像 URL
	Avatar string `gorm:"column:avatar;type:varchar(500)" json:"avatar"`
	// Email 电子邮箱
	Email string `gorm:"column:email;type:varchar(254)" json:"email"`
	// EmailRevision 资料邮箱修订号，修改资料不能复活历史登录绑定。
	EmailRevision int64 `gorm:"column:email_revision;not null;default:0" json:"-"`
	// SecurityRevision 单调递增的安全修订，密码和账号安全变更与其原子写入。
	SecurityRevision int64 `gorm:"column:security_revision;not null;default:0" json:"-"`
	// Phone 联系手机号
	Phone string `gorm:"column:phone;type:varchar(45)" json:"phone"`
	// DeptID 所属部门主键
	DeptID snowflake.ID `gorm:"column:dept_id" json:"dept_id"`
	// RoleID 拥有角色主键（多个以逗号拼接）
	RoleID string `gorm:"column:role_id;type:varchar(255)" json:"role_id"`
	// Status 账号状态（1: 正常, 2: 冻结/禁用）
	Status int `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除标记（0: 正常, 1: 已删除）
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID，匿名注册时为0。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建时部门 ID，匿名注册或无部门时为0。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 最近修改人 ID，系统或匿名流程为0。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 最后更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 显式指定表名，对标 SpringBlade 默认表名。
func (User) TableName() string {
	return "blade_user"
}

// CheckPassword 使用 bcrypt 比对明文密码与库中哈希值是否匹配。
func (u *User) CheckPassword(plainPassword string) bool {
	err := bcrypt.CompareHashAndPassword([]byte(u.Password), []byte(plainPassword))
	return err == nil
}

// HashPassword 生成 bcrypt 哈希密文。
func HashPassword(plainPassword string) (string, error) {
	bytes, err := bcrypt.GenerateFromPassword([]byte(plainPassword), bcrypt.DefaultCost)
	return string(bytes), err
}

// Role 系统角色实体，映射数据库表 `blade_role`。
type Role struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000'" json:"tenant_id"`
	// ParentID 父角色主键 ID
	ParentID snowflake.ID `gorm:"column:parent_id;default:0" json:"parent_id"`
	// RoleName 角色名称
	RoleName string `gorm:"column:role_name;type:varchar(50);not null" json:"role_name"`
	// RoleAlias 角色别名（如 administrator, user）
	RoleAlias string `gorm:"column:role_alias;type:varchar(50);not null" json:"role_alias"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:0" json:"sort"`
	// Status 角色业务状态（1: 正常, 2: 停用）
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除标记（0: 正常, 1: 已删除）
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
}

// TableName 显式指定角色表名。
func (Role) TableName() string {
	return "blade_role"
}

// Tenant 系统租户实体，映射数据库表 `blade_tenant`。
type Tenant struct {
	// SecurityRevision 使禁用后再启用的租户也不能复活旧浏览器授权。
	SecurityRevision int64 `gorm:"column:security_revision;not null;default:0" json:"-"`
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 租户编号 (如 "000000")
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex" json:"tenant_id"`
	// TenantName 租户名称
	TenantName string `gorm:"column:tenant_name;type:varchar(50);not null" json:"tenant_name"`
	// Status 状态 (1: 正常, 2: 冻结)
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0" json:"is_deleted"`
}

// TableName 显式指定租户表名。
func (Tenant) TableName() string {
	return "blade_tenant"
}

// Param 系统动态参数实体，映射数据库表 `blade_param`。
type Param struct {
	// ID 参数雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index:idx_param_tenant_key" json:"tenant_id"`
	// ParamName 参数名称
	ParamName string `gorm:"column:param_name;type:varchar(100);not null" json:"param_name"`
	// ParamKey 参数键名
	ParamKey string `gorm:"column:param_key;type:varchar(100);not null;index:idx_param_tenant_key" json:"param_key"`
	// ParamValue 参数键值
	ParamValue string `gorm:"column:param_value;type:varchar(500);not null;default:''" json:"param_value"`
	// Status 状态 (1: 正常, 2: 停用)
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
}

// TableName 显式指定系统动态参数表名。
func (Param) TableName() string {
	return "blade_param"
}
