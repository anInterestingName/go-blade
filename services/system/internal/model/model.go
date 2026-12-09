// Package model 定义系统服务的数据持久化模型（租户、用户、部门、角色、菜单、字典）。
package model

import (
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
)

// Tenant 系统租户实体，映射数据库表 `blade_tenant`。
type Tenant struct {
	// SecurityRevision 记录租户安全状态变化，禁止旧会话在重新启用后恢复。
	SecurityRevision int64 `gorm:"column:security_revision;not null;default:0" json:"-"`
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 租户编号 (如 "000000")
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;uniqueIndex" json:"tenant_id"`
	// TenantName 租户名称
	TenantName string `gorm:"column:tenant_name;type:varchar(50);not null" json:"tenant_name"`
	// Linkman 联系人
	Linkman string `gorm:"column:linkman;type:varchar(20)" json:"linkman"`
	// ContactNumber 联系电话
	ContactNumber string `gorm:"column:contact_number;type:varchar(20)" json:"contact_number"`
	// Address 联系地址
	Address string `gorm:"column:address;type:varchar(255)" json:"address"`
	// CreateUser 创建人 ID，0 表示历史未知或系统主体。
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建时部门 ID，0 表示无部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 最近修改人 ID，0 表示历史未知或系统主体。
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// Status 状态 (1: 正常, 2: 冻结)
	Status int `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0" json:"is_deleted"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定租户数据表名。
func (Tenant) TableName() string {
	return "blade_tenant"
}

// Menu 菜单与权限按钮实体，映射数据库表 `blade_menu`。
type Menu struct {
	// ID 雪花算法主键
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// ParentID 父级菜单 ID (顶级为 0)
	ParentID snowflake.ID `gorm:"column:parent_id;default:0;index" json:"parent_id"`
	// Code 路由/菜单编码
	Code string `gorm:"column:code;type:varchar(255);not null" json:"code"`
	// Name 菜单显示名称
	Name string `gorm:"column:name;type:varchar(50);not null" json:"name"`
	// Path 路由路径
	Path string `gorm:"column:path;type:varchar(255)" json:"path"`
	// Component 前端组件名/路径
	Component string `gorm:"column:component;type:varchar(255)" json:"component"`
	// Icon 图标类名
	Icon string `gorm:"column:icon;type:varchar(50)" json:"icon"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:0" json:"sort"`
	// Category 类别 (1: 菜单, 2: 按钮权限)
	Category int `gorm:"column:category;type:smallint;default:1" json:"category"`
	// Action 权限操作标识 (如 "user:add")
	Action string `gorm:"column:action;type:varchar(50)" json:"action"`
	// Status 菜单业务状态（1:正常，2:停用）。
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除标记
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定菜单数据表名。
func (Menu) TableName() string {
	return "blade_menu"
}

// User 系统用户实体，映射数据库表 `blade_user`。
type User struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000'" json:"tenant_id"`
	// Account 登录账号
	Account string `gorm:"column:account;type:varchar(254);not null;index" json:"account"`
	// Password 加密密码
	Password string `gorm:"column:password;type:varchar(100);not null" json:"-"`
	// Name 用户姓名
	Name string `gorm:"column:name;type:varchar(20);not null" json:"name"`
	// RealName 真实别名
	RealName string `gorm:"column:real_name;type:varchar(20)" json:"real_name"`
	// Avatar 用户头像 URL 或对象引用
	Avatar string `gorm:"column:avatar;type:varchar(500);default:''" json:"avatar"`
	// Email 电子邮箱
	Email string `gorm:"column:email;type:varchar(254)" json:"email"`
	// EmailRevision 每次修改资料邮箱时递增，使历史验证绑定失效。
	EmailRevision int64 `gorm:"column:email_revision;not null;default:0" json:"-"`
	// SecurityRevision 随密码或账号安全状态原子递增。
	SecurityRevision int64 `gorm:"column:security_revision;not null;default:0" json:"-"`
	// Phone 联系手机号
	Phone string `gorm:"column:phone;type:varchar(45)" json:"phone"`
	// DeptID 所属部门主键
	DeptID snowflake.ID `gorm:"column:dept_id" json:"dept_id"`
	// PostID 所属岗位主键（多个以逗号拼接）
	PostID string `gorm:"column:post_id;type:varchar(255);default:''" json:"post_id"`
	// RoleID 拥有角色主键（多个以逗号拼接）
	RoleID string `gorm:"column:role_id;type:varchar(255)" json:"role_id"`
	// Status 账号状态 (1: 正常, 2: 冻结)
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定用户数据表名。
func (User) TableName() string {
	return "blade_user"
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
	// RoleAlias 角色别名
	RoleAlias string `gorm:"column:role_alias;type:varchar(50);not null" json:"role_alias"`
	// DataScopeType 数据权限类型 (1:全部数据, 2:自定义部门, 3:本级部门, 4:本级及子部门, 5:仅本人数据)
	DataScopeType int `gorm:"column:data_scope_type;default:1" json:"data_scope_type"`
	// DataScopeDeptIDs 自定义数据权限部门主键列表 (逗号分隔，当 DataScopeType=2 时生效)
	DataScopeDeptIDs string `gorm:"column:data_scope_dept_ids;type:varchar(1000);default:''" json:"data_scope_dept_ids"`
	// Status 角色业务状态（1:正常，2:停用）。
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:0" json:"sort"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定角色数据表名。
func (Role) TableName() string {
	return "blade_role"
}

// RoleMenu 角色与菜单权限关联实体，映射数据库表 `blade_role_menu`。
type RoleMenu struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// RoleID 角色主键 ID
	RoleID snowflake.ID `gorm:"column:role_id;not null;index" json:"role_id"`
	// MenuID 菜单或按钮主键 ID
	MenuID snowflake.ID `gorm:"column:menu_id;not null;index" json:"menu_id"`
}

// TableName 指定角色菜单关联数据表名。
func (RoleMenu) TableName() string {
	return "blade_role_menu"
}

// Dept 系统部门实体，映射数据库表 `blade_dept`。
type Dept struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000'" json:"tenant_id"`
	// ParentID 父部门主键 ID (顶级为 0)
	ParentID snowflake.ID `gorm:"column:parent_id;default:0;index" json:"parent_id"`
	// DeptName 部门简称
	DeptName string `gorm:"column:dept_name;type:varchar(45);not null" json:"dept_name"`
	// FullName 部门全称
	FullName string `gorm:"column:full_name;type:varchar(45)" json:"full_name"`
	// Status 部门业务状态（1:正常，2:停用）。
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:0" json:"sort"`
	// Remark 备注
	Remark string `gorm:"column:remark;type:varchar(255)" json:"remark"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定部门数据表名。
func (Dept) TableName() string {
	return "blade_dept"
}

// Dict 系统字典实体，映射数据库表 `blade_dict`。
type Dict struct {
	// ID 雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// ParentID 父字典主键 ID (顶级分类为 0)
	ParentID snowflake.ID `gorm:"column:parent_id;default:0;index" json:"parent_id"`
	// Code 字典编码
	Code string `gorm:"column:code;type:varchar(255);not null;index" json:"code"`
	// DictKey 字典键值 (顶级分类一般为 "-1")
	DictKey string `gorm:"column:dict_key;type:varchar(255)" json:"dict_key"`
	// DictValue 字典名称/显示值
	DictValue string `gorm:"column:dict_value;type:varchar(255);not null" json:"dict_value"`
	// DictValueEn 字典英文显示值。
	DictValueEn string `gorm:"column:dict_value_en;type:varchar(255);not null;default:''" json:"dict_value_en"`
	// Status 字典业务状态（1:正常，2:停用）。
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// CreateDept 创建时部门 ID，0 表示无部门。
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:0" json:"sort"`
	// Remark 备注
	Remark string `gorm:"column:remark;type:varchar(255)" json:"remark"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定字典数据表名。
func (Dict) TableName() string {
	return "blade_dict"
}

// AuditLog API 操作审计日志持久化实体，映射数据库表 `blade_log_api`。
type AuditLog struct {
	// ID 审计日志雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index:idx_log_api_tenant_created" json:"tenant_id"`
	// ServiceName 产生审计日志的服务名称
	ServiceName string `gorm:"column:service_name;type:varchar(64);not null;default:''" json:"service_name"`
	// UserID 操作用户主键 ID
	UserID snowflake.ID `gorm:"column:user_id;default:0;index:idx_log_api_user_id" json:"user_id"`
	// Account 操作人登录账号
	Account string `gorm:"column:account;type:varchar(254);default:''" json:"account"`
	// Method HTTP 请求方法 (POST/PUT/DELETE/PATCH)
	Method string `gorm:"column:method;type:varchar(16);not null;default:''" json:"method"`
	// Path HTTP 请求路径
	Path string `gorm:"column:path;type:varchar(255);not null;default:''" json:"path"`
	// QueryParams URL 查询参数字符串
	QueryParams string `gorm:"column:query_params;type:varchar(1024);default:''" json:"query_params"`
	// RequestBody 敏感字段掩码脱敏后的请求体摘要
	RequestBody string `gorm:"column:request_body;type:text" json:"request_body"`
	// StatusCode HTTP 响应状态码
	StatusCode int `gorm:"column:status_code;default:200" json:"status_code"`
	// DurationMs 请求处理耗时 (毫秒)
	DurationMs int64 `gorm:"column:duration_ms;default:0" json:"duration_ms"`
	// ClientIP 客户端真实 IP 地址
	ClientIP string `gorm:"column:client_ip;type:varchar(64);default:''" json:"client_ip"`
	// TraceID 分布式链路追踪 TraceID
	TraceID string `gorm:"column:trace_id;type:varchar(64);default:'';index:idx_log_api_trace_id" json:"trace_id"`
	// CreatedAt 审计记录生成时间
	CreatedAt time.Time `gorm:"column:created_at;autoCreateTime;index:idx_log_api_tenant_created" json:"created_at"`
}

// TableName 指定 API 操作审计日志数据表名。
func (AuditLog) TableName() string {
	return "blade_log_api"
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
	// Remark 参数备注
	Remark string `gorm:"column:remark;type:varchar(255);default:''" json:"remark"`
	// LockVersion 受管配置乐观并发版本号
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null;default:0" json:"lock_version"`
	// Status 状态 (1: 正常, 2: 停用)
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0: 正常, 1: 已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定系统动态参数数据表名。
func (Param) TableName() string {
	return "blade_param"
}

// ErrorLog 系统全局异常日志持久化实体，映射数据库表 `blade_log_error`。
type ErrorLog struct {
	// ID 异常日志雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index:idx_log_error_tenant_created" json:"tenant_id"`
	// ServiceName 产生异常的服务名称
	ServiceName string `gorm:"column:service_name;type:varchar(64);not null;default:''" json:"service_name"`
	// UserID 当前操作用户主键 ID
	UserID snowflake.ID `gorm:"column:user_id;default:0" json:"user_id"`
	// Account 当前操作人账号
	Account string `gorm:"column:account;type:varchar(254);default:''" json:"account"`
	// Method HTTP 请求方法
	Method string `gorm:"column:method;type:varchar(16);not null;default:''" json:"method"`
	// Path HTTP 请求路径
	Path string `gorm:"column:path;type:varchar(255);not null;default:''" json:"path"`
	// QueryParams URL 查询参数
	QueryParams string `gorm:"column:query_params;type:varchar(1024);default:''" json:"query_params"`
	// RequestBody 敏感脱敏后的请求体
	RequestBody string `gorm:"column:request_body;type:text" json:"request_body"`
	// StatusCode HTTP 或业务错误状态码
	StatusCode int `gorm:"column:status_code;default:500" json:"status_code"`
	// ErrorType 异常类别
	ErrorType string `gorm:"column:error_type;type:varchar(64);default:''" json:"error_type"`
	// ErrorMsg 原始内部错误原因
	ErrorMsg string `gorm:"column:error_msg;type:text" json:"error_msg"`
	// StackTrace 异常调用栈
	StackTrace string `gorm:"column:stack_trace;type:text" json:"stack_trace"`
	// ClientIP 客户端真实 IP
	ClientIP string `gorm:"column:client_ip;type:varchar(64);default:''" json:"client_ip"`
	// TraceID 链路追踪 TraceID
	TraceID string `gorm:"column:trace_id;type:varchar(64);default:'';index:idx_log_error_trace_id" json:"trace_id"`
	// CreatedAt 异常发生时间
	CreatedAt time.Time `gorm:"column:created_at;autoCreateTime;index:idx_log_error_tenant_created" json:"created_at"`
}

// TableName 指定系统全局异常日志数据表名。
func (ErrorLog) TableName() string {
	return "blade_log_error"
}

// Post 系统岗位实体，映射数据库表 `blade_post`。
type Post struct {
	// ID 岗位雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index:idx_post_tenant_code" json:"tenant_id"`
	// Category 岗位类型 (1:高层, 2:中层, 3:基层, 4:其他)
	Category int `gorm:"column:category;type:int;default:1" json:"category"`
	// PostCode 岗位编码 (如 CEO, CTO, DEV)
	PostCode string `gorm:"column:post_code;type:varchar(64);not null;index:idx_post_tenant_code" json:"post_code"`
	// PostName 岗位名称
	PostName string `gorm:"column:post_name;type:varchar(64);not null" json:"post_name"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:0" json:"sort"`
	// Remark 备注
	Remark string `gorm:"column:remark;type:varchar(255);default:''" json:"remark"`
	// Status 状态 (1:正常, 2:停用)
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0:正常, 1:已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定系统岗位数据表名。
func (Post) TableName() string {
	return "blade_post"
}

// Region 国家/省/市/区县多级行政区划实体，映射全局字典表 `blade_region`。
type Region struct {
	// Code 区划编码（主键，如 "00", "310000"）
	Code string `gorm:"primaryKey;column:code;type:varchar(12);not null" json:"code"`
	// ParentCode 父级区划编码
	ParentCode string `gorm:"column:parent_code;type:varchar(12);not null;default:'00';index" json:"parent_code"`
	// Ancestors 祖先区划路径（逗号分隔）
	Ancestors string `gorm:"column:ancestors;type:varchar(255);default:''" json:"ancestors"`
	// Name 区划名称
	Name string `gorm:"column:name;type:varchar(64);not null" json:"name"`
	// ProvinceCode 省级区划编码
	ProvinceCode string `gorm:"column:province_code;type:varchar(12);default:''" json:"province_code"`
	// ProvinceName 省级名称
	ProvinceName string `gorm:"column:province_name;type:varchar(64);default:''" json:"province_name"`
	// CityCode 市级区划编码
	CityCode string `gorm:"column:city_code;type:varchar(12);default:''" json:"city_code"`
	// CityName 市级名称
	CityName string `gorm:"column:city_name;type:varchar(64);default:''" json:"city_name"`
	// DistrictCode 区县级编码
	DistrictCode string `gorm:"column:district_code;type:varchar(12);default:''" json:"district_code"`
	// DistrictName 区县级名称
	DistrictName string `gorm:"column:district_name;type:varchar(64);default:''" json:"district_name"`
	// RegionLevel 行政区划级别 (0:国家, 1:省/直辖市, 2:地级市, 3:区县, 4:乡镇/街道)
	RegionLevel int `gorm:"column:region_level;type:int;default:1" json:"region_level"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:0" json:"sort"`
	// Remark 备注
	Remark string `gorm:"column:remark;type:varchar(255);default:''" json:"remark"`
	// IsDeleted 逻辑删除 (0:正常, 1:已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
}

// TableName 指定多级行政区划数据表名。
func (Region) TableName() string {
	return "blade_region"
}

// UsualLog 通用业务与前端运行日志持久化实体，映射数据库表 `blade_log_usual`。
type UsualLog struct {
	// ID 通用日志雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index:idx_log_usual_tenant_time" json:"tenant_id"`
	// ServiceID 服务标识
	ServiceID string `gorm:"column:service_id;type:varchar(64);not null;default:'';index:idx_log_usual_service" json:"service_id"`
	// ServerHost 服务主机或前端域名
	ServerHost string `gorm:"column:server_host;type:varchar(128);default:''" json:"server_host"`
	// ServerIP 服务 IP 或客户端 IP
	ServerIP string `gorm:"column:server_ip;type:varchar(64);default:''" json:"server_ip"`
	// Env 运行环境
	Env string `gorm:"column:env;type:varchar(32);default:''" json:"env"`
	// LogLevel 日志级别
	LogLevel string `gorm:"column:log_level;type:varchar(32);default:'INFO';index:idx_log_usual_level" json:"log_level"`
	// LogID 日志业务标识或 TraceID
	LogID string `gorm:"column:log_id;type:varchar(128);default:''" json:"log_id"`
	// LogData 日志摘要或发生时间描述
	LogData string `gorm:"column:log_data;type:text" json:"log_data"`
	// Method 请求方法
	Method string `gorm:"column:method;type:varchar(16);default:''" json:"method"`
	// RequestURI 请求接口或前端页面路径
	RequestURI string `gorm:"column:request_uri;type:varchar(500);default:''" json:"request_uri"`
	// UserAgent 客户端 User-Agent
	UserAgent string `gorm:"column:user_agent;type:varchar(500);default:''" json:"user_agent"`
	// Params 脱敏后的上下文参数或错误堆栈详情
	Params string `gorm:"column:params;type:text" json:"params"`
	// CreateUser 创建人/上报人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;default:0" json:"create_user"`
	// Account 操作人账号
	Account string `gorm:"column:account;type:varchar(254);default:''" json:"account"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime;index:idx_log_usual_tenant_time" json:"create_time"`
}

// TableName 指定通用业务日志数据表名。
func (UsualLog) TableName() string {
	return "blade_log_usual"
}

// TopMenu 顶部导航菜单分组实体，映射数据库表 `blade_top_menu`。
type TopMenu struct {
	// ID 顶部菜单雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index:idx_top_menu_tenant_code" json:"tenant_id"`
	// Code 顶部菜单分组编码
	Code string `gorm:"column:code;type:varchar(100);not null;index:idx_top_menu_tenant_code" json:"code"`
	// Name 顶部菜单分组名称
	Name string `gorm:"column:name;type:varchar(100);not null" json:"name"`
	// Source 顶部菜单图标
	Source string `gorm:"column:source;type:varchar(100);default:''" json:"source"`
	// Path 顶部菜单默认路由路径
	Path string `gorm:"column:path;type:varchar(255);default:''" json:"path"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;default:1" json:"sort"`
	// Status 状态 (1:正常, 2:停用)
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0:正常, 1:已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定顶部导航菜单分组数据表名。
func (TopMenu) TableName() string {
	return "blade_top_menu"
}

// TopMenuSetting 顶部菜单分组与菜单关联实体，映射数据库表 `blade_top_menu_setting`。
type TopMenuSetting struct {
	// ID 关联雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';index:idx_top_menu_setting_top_id" json:"tenant_id"`
	// TopMenuID 顶部菜单分组主键 ID
	TopMenuID snowflake.ID `gorm:"column:top_menu_id;not null;index:idx_top_menu_setting_top_id" json:"top_menu_id"`
	// MenuID 关联菜单主键 ID
	MenuID snowflake.ID `gorm:"column:menu_id;not null;index:idx_top_menu_setting_menu_id" json:"menu_id"`
}

// TableName 指定顶部菜单分组与菜单关联数据表名。
func (TopMenuSetting) TableName() string {
	return "blade_top_menu_setting"
}

// Attach 附件元数据只读映射实体，用于校验当前租户头像附件归属。
type Attach struct {
	// ID 附件雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000'" json:"tenant_id"`
	// Name 存储对象 Key
	Name string `gorm:"column:name;type:varchar(255);not null;default:''" json:"name"`
	// Status 状态 (1:正常, 2:停用)
	Status int `gorm:"column:status;type:smallint;default:1" json:"status"`
	// IsDeleted 逻辑删除 (0:正常, 1:已删除)
	IsDeleted int `gorm:"column:is_deleted;type:smallint;default:0" json:"is_deleted"`
}

// TableName 指定系统附件元数据表名。
func (Attach) TableName() string {
	return "blade_attach"
}

// TagCategory 标签分类实体，映射数据库表 `blade_tag_category`。
type TagCategory struct {
	// ID 标签分类雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';uniqueIndex:uk_blade_tag_category_tenant_code" json:"tenant_id"`
	// CategoryCode 分类稳定编码（小写 snake_case，逻辑删除后仍不可复用）
	CategoryCode string `gorm:"column:category_code;type:varchar(64);not null;uniqueIndex:uk_blade_tag_category_tenant_code" json:"category_code"`
	// CategoryName 分类名称
	CategoryName string `gorm:"column:category_name;type:varchar(100);not null" json:"category_name"`
	// SelectionMode 选择模式（1:单选, 2:多选）
	SelectionMode int `gorm:"column:selection_mode;type:smallint;not null;default:1" json:"selection_mode"`
	// MaxSelectCount 最大可选数量（单选固定 1，多选 1~100）
	MaxSelectCount int `gorm:"column:max_select_count;type:int;not null;default:1" json:"max_select_count"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;not null;default:0" json:"sort"`
	// Remark 分类说明
	Remark string `gorm:"column:remark;type:varchar(500);default:''" json:"remark"`
	// LockVersion 乐观并发控制版本号
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null;default:0" json:"lock_version"`
	// Status 状态（0:停用, 1:启用）
	Status int `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除（0:正常, 1:已删除）
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0;index" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定标签分类数据表名。
func (TagCategory) TableName() string {
	return "blade_tag_category"
}

// Tag 层级标签实体，映射数据库表 `blade_tag`。
type Tag struct {
	// ID 标签雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000';uniqueIndex:uk_blade_tag_tenant_category_code;index:idx_blade_tag_tree" json:"tenant_id"`
	// CategoryID 所属标签分类主键 ID
	CategoryID snowflake.ID `gorm:"column:category_id;type:bigint;not null;uniqueIndex:uk_blade_tag_tenant_category_code;index:idx_blade_tag_tree" json:"category_id"`
	// ParentID 父标签主键 ID（顶级为 0）
	ParentID snowflake.ID `gorm:"column:parent_id;type:bigint;not null;default:0;index:idx_blade_tag_parent" json:"parent_id"`
	// Ancestors 祖先标签 ID 路径（逗号分隔，顶级为 "0"）
	Ancestors string `gorm:"column:ancestors;type:varchar(512);not null;default:'0'" json:"ancestors"`
	// Depth 层级深度（1~8）
	Depth int `gorm:"column:depth;type:smallint;not null;default:1" json:"depth"`
	// TagCode 标签稳定编码（同租户同分类内唯一，逻辑删除后仍不可复用）
	TagCode string `gorm:"column:tag_code;type:varchar(64);not null;uniqueIndex:uk_blade_tag_tenant_category_code" json:"tag_code"`
	// TagName 标签名称
	TagName string `gorm:"column:tag_name;type:varchar(100);not null" json:"tag_name"`
	// Sort 排序权重
	Sort int `gorm:"column:sort;type:int;not null;default:0" json:"sort"`
	// Remark 标签说明
	Remark string `gorm:"column:remark;type:varchar(500);default:''" json:"remark"`
	// LockVersion 乐观并发控制版本号
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null;default:0" json:"lock_version"`
	// Status 状态（0:停用, 1:启用）
	Status int `gorm:"column:status;type:smallint;not null;default:1" json:"status"`
	// IsDeleted 逻辑删除（0:正常, 1:已删除）
	IsDeleted int `gorm:"column:is_deleted;type:smallint;not null;default:0;index:idx_blade_tag_tree;index:idx_blade_tag_parent" json:"is_deleted"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `gorm:"column:create_user;type:bigint;not null;default:0" json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `gorm:"column:create_dept;type:bigint;not null;default:0" json:"create_dept"`
	// UpdateUser 更新人 ID
	UpdateUser snowflake.ID `gorm:"column:update_user;type:bigint;not null;default:0" json:"update_user"`
	// CreateTime 创建时间
	CreateTime time.Time `gorm:"column:create_time;autoCreateTime" json:"create_time"`
	// UpdateTime 更新时间
	UpdateTime time.Time `gorm:"column:update_time;autoUpdateTime" json:"update_time"`
}

// TableName 指定层级标签数据表名。
func (Tag) TableName() string {
	return "blade_tag"
}

// SettingAudit 运行时受管配置变更审计实体，映射数据库表 `blade_setting_audit`。
type SettingAudit struct {
	// ID 审计雪花主键 ID
	ID snowflake.ID `gorm:"primaryKey;column:id" json:"id"`
	// SettingKey 业务配置键
	SettingKey string `gorm:"column:setting_key;type:varchar(100);not null" json:"setting_key"`
	// StorageKey 底层参数表保留键名
	StorageKey string `gorm:"column:storage_key;type:varchar(100);not null" json:"storage_key"`
	// ParamID 关联 blade_param 主键 ID
	ParamID snowflake.ID `gorm:"column:param_id;not null;default:0" json:"param_id"`
	// BeforeSource 变更前值来源（default 或 explicit）
	BeforeSource string `gorm:"column:before_source;type:varchar(16);not null" json:"before_source"`
	// BeforeValue 变更前生效值字符串
	BeforeValue string `gorm:"column:before_value;type:varchar(500);not null;default:''" json:"before_value"`
	// AfterSource 变更后值来源（explicit）
	AfterSource string `gorm:"column:after_source;type:varchar(16);not null" json:"after_source"`
	// AfterValue 变更后生效值字符串
	AfterValue string `gorm:"column:after_value;type:varchar(500);not null;default:''" json:"after_value"`
	// BeforeVersion 变更前版本号
	BeforeVersion int64 `gorm:"column:before_version;not null;default:0" json:"before_version"`
	// AfterVersion 变更后版本号
	AfterVersion int64 `gorm:"column:after_version;not null" json:"after_version"`
	// OperatorUserID 操作者用户 ID
	OperatorUserID snowflake.ID `gorm:"column:operator_user_id;not null;default:0" json:"operator_user_id"`
	// OperatorDeptID 操作者部门 ID
	OperatorDeptID snowflake.ID `gorm:"column:operator_dept_id;not null;default:0" json:"operator_dept_id"`
	// OperatorAccount 操作者账号
	OperatorAccount string `gorm:"column:operator_account;type:varchar(254);not null;default:''" json:"operator_account"`
	// TraceID 分布式链路追踪标识
	TraceID string `gorm:"column:trace_id;type:varchar(64);not null;default:''" json:"trace_id"`
	// TenantID 所属租户编号
	TenantID string `gorm:"column:tenant_id;type:varchar(12);not null;default:'000000'" json:"tenant_id"`
	// CreateTime 变更提交时间
	CreateTime time.Time `gorm:"column:create_time;not null" json:"create_time"`
}

// TableName 指定受管配置变更审计数据表名。
func (SettingAudit) TableName() string {
	return "blade_setting_audit"
}

// SystemSettingDoc 租户结构化运行时设置文档实体，映射数据库表 `blade_system_setting_doc`。
type SystemSettingDoc struct {
	database.TenantEntity
	// GroupKey 设置文档组键（general / legal / auth_security）。
	GroupKey string `gorm:"column:group_key;type:varchar(64);not null;index:idx_system_setting_doc_tenant_group" json:"group_key"`
	// PayloadJSON 强类型 JSON 文档载荷（PostgreSQL 列类型为 jsonb）。
	PayloadJSON string `gorm:"column:payload_json;type:text;not null" json:"payload_json"`
	// LockVersion 乐观并发控制版本号（首次显式保存从 1 起递增）。
	LockVersion int64 `gorm:"column:lock_version;type:bigint;not null;default:1" json:"lock_version"`
}

// TableName 指定租户结构化设置文档数据表名。
func (SystemSettingDoc) TableName() string {
	return "blade_system_setting_doc"
}
