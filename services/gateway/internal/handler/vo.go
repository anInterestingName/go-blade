// Package handler 定义网关对外输出的标准视图对象 (VO)。
package handler

import (
	"encoding/json"

	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/translation"
)

type browserSessionLoginVO struct {
	// TenantID 租户编号。
	TenantID string `json:"tenantId"`
	// Account 登录账号。
	Account string `json:"account"`
	// Password 本次完整认证密码，仅在请求内使用。
	Password string `json:"password"`
	// CaptchaKey 图形码事务。
	CaptchaKey string `json:"captchaKey"`
	// CaptchaCode 图形验证码。
	CaptchaCode string `json:"captchaCode"`
	// Transaction 严格邮箱认证事务。
	Transaction string `json:"transaction"`
	// EmailCode 单次邮箱码。
	EmailCode string `json:"emailCode"`
	// RememberLogin 是否请求固定30天会话。
	RememberLogin bool `json:"rememberLogin"`
}

type browserSessionConfigVO struct {
	// Enabled 是否开放浏览器会话。
	Enabled bool `json:"enabled"`
	// RememberedDays 固定保持天数。
	RememberedDays int64 `json:"rememberedDays"`
	// OrdinarySeconds 普通会话上限秒数。
	OrdinarySeconds int64 `json:"ordinarySeconds"`
	// AccessSeconds 访问令牌上限秒数。
	AccessSeconds int64 `json:"accessSeconds"`
}

// browserSessionVO 刻意不包含内部恢复凭据，禁止通过普通 JSON 返回长期凭据。
type browserSessionVO struct {
	// AccessToken 短期业务访问令牌。
	AccessToken string `json:"access_token"`
	// SessionID 非秘密的随机会话标识。
	SessionID string `json:"sessionId"`
	// TenantID 租户编号。
	TenantID string `json:"tenantId"`
	// Remembered 当前会话是否持久。
	Remembered bool `json:"remembered"`
	// AuthenticatedAt 首次完整认证时间。
	AuthenticatedAt int64 `json:"authenticatedAt"`
	// AbsoluteExpiresAt 不可顺延的绝对期限。
	AbsoluteExpiresAt int64 `json:"absoluteExpiresAt"`
	// ExpiresIn 访问令牌剩余秒数。
	ExpiresIn int64 `json:"expires_in"`
	// SessionVersion 当前轮换版本。
	SessionVersion int64 `json:"sessionVersion"`
}

// TenantInfoVO 定义网关输出的租户信息视图对象。
type TenantInfoVO struct {
	// ID 租户主键 ID
	ID snowflake.ID `json:"id,omitempty"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// TenantName 租户名称
	TenantName string `json:"tenant_name"`
	// Linkman 联系人
	Linkman string `json:"linkman"`
	// ContactNumber 联系电话
	ContactNumber string `json:"contact_number"`
	// Address 联系地址
	Address string `json:"address,omitempty"`
	// Status 租户状态
	Status int32 `json:"status"`
}

// UserInfoVO 定义网关输出的用户信息视图对象（雪花 ID 序列化为字符串，防止前端精度丢失）。
type UserInfoVO struct {
	// ID 用户主键 ID
	ID snowflake.ID `json:"id" excel:"column:用户ID;column_en:User ID;index:0" label:"用户ID" label_en:"User ID"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id" excel:"column:租户编号;column_en:Tenant ID;index:1" label:"租户编号" label_en:"Tenant ID"`
	// Account 登录账号
	Account string `json:"account" excel:"column:登录账号;column_en:Account;index:2" validate:"required" label:"登录账号" label_en:"Account"`
	// Name 用户昵称
	Name string `json:"name" excel:"column:用户姓名;column_en:User name;index:3" validate:"required" label:"用户姓名" label_en:"User name"`
	// RealName 真实姓名
	RealName string `json:"real_name" excel:"column:真实姓名;column_en:Full name;index:4" label:"真实姓名" label_en:"Full name"`
	// Email 电子邮箱
	Email string `json:"email" excel:"column:电子邮箱;column_en:Email;index:5" validate:"email" label:"电子邮箱" label_en:"Email"`
	// Phone 手机号码
	Phone string `json:"phone" excel:"column:手机号码;column_en:Phone number;index:6" validate:"phone" label:"手机号码" label_en:"Phone number"`
	// DeptID 所属部门主键 ID
	DeptID snowflake.ID `json:"dept_id" excel:"column:部门ID;column_en:Department ID;index:7" label:"部门ID" label_en:"Department ID"`
	// PostID 所属岗位主键列表
	PostID string `json:"post_id,omitempty" excel:"column:岗位ID;column_en:Position ID;index:8" label:"岗位ID" label_en:"Position ID"`
	// RoleID 所属角色主键列表
	RoleID string `json:"role_id" excel:"column:角色ID;column_en:Role ID;index:9" label:"角色ID" label_en:"Role ID"`
	// Status 用户状态
	Status int32 `json:"status" excel:"column:状态;column_en:Status;index:10" label:"状态" label_en:"Status"`
	// Avatar 用户头像 URL 或对象引用
	Avatar string `json:"avatar,omitempty"`
	// Translations 管理读接口按原字段键返回可见名称。
	Translations map[string]translation.Field `json:"translations,omitempty"`
}

// MenuInfoVO 定义网关输出的菜单与权限路由视图对象（雪花 ID 序列化为字符串）。
type MenuInfoVO struct {
	// ID 菜单主键 ID
	ID snowflake.ID `json:"id"`
	// ParentID 父级菜单主键 ID
	ParentID snowflake.ID `json:"parent_id"`
	// Code 菜单编码
	Code string `json:"code"`
	// Name 菜单名称
	Name string `json:"name"`
	// Path 路由路径
	Path string `json:"path"`
	// Component 前端组件路径
	Component string `json:"component"`
	// Icon 菜单图标
	Icon string `json:"icon"`
	// Sort 排序序号
	Sort int32 `json:"sort"`
	// Category 菜单分类 (1:菜单, 2:按钮)
	Category int32 `json:"category"`
	// Action 操作权限标识
	Action string `json:"action,omitempty"`
}

// TokenResultVO 定义网关输出的认证令牌视图对象。
type TokenResultVO struct {
	// AccessToken 访问令牌
	AccessToken string `json:"access_token"`
	// TokenType 令牌类型
	TokenType string `json:"token_type"`
	// RefreshToken 刷新令牌
	RefreshToken string `json:"refresh_token,omitempty"`
	// ExpiresIn 过期时间（秒）
	ExpiresIn int64 `json:"expires_in"`
	// License 授权声明信息
	License string `json:"license,omitempty"`
}

// DeptInfoVO 定义网关输出的部门树视图对象（雪花 ID 序列化为字符串）。
type DeptInfoVO struct {
	// ID 部门主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ParentID 父级部门主键 ID
	ParentID snowflake.ID `json:"parent_id"`
	// DeptName 部门简称
	DeptName string `json:"dept_name"`
	// FullName 部门全称
	FullName string `json:"full_name"`
	// Sort 排序号
	Sort int32 `json:"sort"`
	// Remark 备注
	Remark string `json:"remark,omitempty"`
	// Children 子部门列表
	Children []*DeptInfoVO `json:"children,omitempty"`
}

// RoleInfoVO 定义网关输出的角色视图对象（雪花 ID 序列化为字符串）。
type RoleInfoVO struct {
	// ID 角色主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ParentID 父级角色主键 ID
	ParentID snowflake.ID `json:"parent_id"`
	// RoleName 角色名称
	RoleName string `json:"role_name"`
	// RoleAlias 角色别名
	RoleAlias string `json:"role_alias"`
	// Sort 排序号
	Sort int32 `json:"sort"`
	// DataScopeType 数据权限类型 (1:全部, 2:自定义部门, 3:本级部门, 4:本级及子部门, 5:仅本人)
	DataScopeType int32 `json:"data_scope_type,omitempty"`
	// DataScopeDeptIDs 自定义数据权限部门 ID 列表字符串
	DataScopeDeptIDs string `json:"data_scope_dept_ids,omitempty"`
}

// RoleMenuKeysVO 定义网关输出的角色已授权菜单与按钮主键列表视图对象（雪花 ID 序列化为字符串数组）。
type RoleMenuKeysVO struct {
	// MenuIDs 已授权的菜单与按钮主键 ID 列表
	MenuIDs []snowflake.ID `json:"menu_ids"`
}

// ParamInfoVO 定义网关输出的系统动态参数视图对象（雪花 ID 序列化为字符串）。
type ParamInfoVO struct {
	// ID 参数主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ParamName 参数名称
	ParamName string `json:"param_name"`
	// ParamKey 参数键名
	ParamKey string `json:"param_key"`
	// ParamValue 参数键值
	ParamValue string `json:"param_value"`
	// Remark 备注
	Remark string `json:"remark,omitempty"`
}

// DictInfoVO 定义网关输出的字典视图对象（雪花 ID 序列化为字符串）。
type DictInfoVO struct {
	// ID 字典主键 ID
	ID snowflake.ID `json:"id"`
	// ParentID 父级字典主键 ID
	ParentID snowflake.ID `json:"parent_id"`
	// Code 字典编码
	Code string `json:"code"`
	// DictKey 字典键值
	DictKey string `json:"dict_key"`
	// DictValue 字典值
	DictValue string `json:"dict_value"`
	// DictValueEn 字典英文显示值。
	DictValueEn string `json:"dict_value_en"`
	// Sort 排序号
	Sort int32 `json:"sort"`
	// Remark 备注
	Remark string `json:"remark,omitempty"`
}

// NoticeInfoVO 定义网关输出的通知公告视图对象（雪花 ID 序列化为字符串）。
type NoticeInfoVO struct {
	// ID 公告主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// Title 公告标题
	Title string `json:"title"`
	// Category 公告分类
	Category int32 `json:"category"`
	// ReleaseTime 发布时间
	ReleaseTime string `json:"release_time"`
	// Content 公告正文
	Content string `json:"content"`
	// Status 状态
	Status int32 `json:"status"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `json:"create_dept"`
	// CreateTime 创建时间
	CreateTime string `json:"create_time"`
	// IsRead 当前用户是否已读（读扩散计算结果）
	IsRead bool `json:"is_read"`
}

// AuditLogInfoVO 定义网关输出的 API 操作审计日志视图对象（雪花 ID 序列化为字符串）。
type AuditLogInfoVO struct {
	// ID 审计记录主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ServiceName 服务名称
	ServiceName string `json:"service_name"`
	// UserID 操作用户 ID
	UserID snowflake.ID `json:"user_id"`
	// Account 操作人账号
	Account string `json:"account"`
	// Method HTTP 请求方法
	Method string `json:"method"`
	// Path HTTP 请求路径
	Path string `json:"path"`
	// QueryParams URL 查询参数
	QueryParams string `json:"query_params,omitempty"`
	// RequestBody 脱敏后的请求体摘要
	RequestBody string `json:"request_body,omitempty"`
	// StatusCode 响应状态码
	StatusCode int32 `json:"status_code"`
	// DurationMs 请求耗时 (毫秒)
	DurationMs int64 `json:"duration_ms"`
	// ClientIP 客户端 IP
	ClientIP string `json:"client_ip"`
	// TraceID 链路追踪 ID
	TraceID string `json:"trace_id"`
	// CreatedAt 创建时间
	CreatedAt string `json:"created_at"`
}

// ErrorLogInfoVO 定义网关输出的系统全局异常日志视图对象（雪花 ID 序列化为字符串）。
type ErrorLogInfoVO struct {
	// ID 异常记录主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ServiceName 服务名称
	ServiceName string `json:"service_name"`
	// UserID 操作用户 ID
	UserID snowflake.ID `json:"user_id"`
	// Account 操作人账号
	Account string `json:"account"`
	// Method HTTP 请求方法
	Method string `json:"method"`
	// Path HTTP 请求路径
	Path string `json:"path"`
	// QueryParams URL 查询参数
	QueryParams string `json:"query_params,omitempty"`
	// RequestBody 脱敏后的请求体摘要
	RequestBody string `json:"request_body,omitempty"`
	// StatusCode 状态码
	StatusCode int32 `json:"status_code"`
	// ErrorType 异常类别
	ErrorType string `json:"error_type"`
	// ErrorMsg 原始内部错误原因
	ErrorMsg string `json:"error_msg"`
	// StackTrace 异常调用栈
	StackTrace string `json:"stack_trace,omitempty"`
	// ClientIP 客户端 IP
	ClientIP string `json:"client_ip"`
	// TraceID 链路追踪 ID
	TraceID string `json:"trace_id"`
	// CreatedAt 创建时间
	CreatedAt string `json:"created_at"`
}

// AttachInfoVO 定义网关输出的附件元数据视图对象（雪花 ID 序列化为字符串，兼容 OssFile 字段）。
type AttachInfoVO struct {
	// StorageConfigID 上传时绑定的存储配置，0 表示默认或待核对。
	StorageConfigID snowflake.ID `json:"storage_config_id"`
	// StorageState 归属类型：config、default 或 unbound。
	StorageState string `json:"storage_state"`
	// ID 附件主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// Link 完整可访问链接 URL
	Link string `json:"link"`
	// Domain 存储服务域名或端点
	Domain string `json:"domain"`
	// Name 存储后的多租户隔离对象 Key
	Name string `json:"name"`
	// OriginalName 原始文件名
	OriginalName string `json:"original_name"`
	// Extension 文件扩展名
	Extension string `json:"extension"`
	// Size 文件字节大小（兼容 OssFile）
	Size int64 `json:"size"`
	// AttachSize 文件字节大小（对标 blade_attach）
	AttachSize int64 `json:"attach_size"`
	// ContentType 文件 MIME 类型
	ContentType string `json:"content_type"`
	// Remark 附件备注说明
	Remark string `json:"remark"`
	// Status 状态
	Status int32 `json:"status"`
	// CreateUser 上传人 ID
	CreateUser snowflake.ID `json:"create_user"`
	// CreateDept 创建部门 ID
	CreateDept snowflake.ID `json:"create_dept"`
	// CreateTime 创建时间
	CreateTime string `json:"create_time"`
	// UpdateTime 最近修改时间
	UpdateTime string `json:"update_time"`
}

// OssConfigInfoVO 定义网关输出的多租户 OSS 配置视图对象（SecretKey 标记 mask:"secret" 自动脱敏）。
type OssConfigInfoVO struct {
	// ID 主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// Category 存储驱动类型
	Category string `json:"category"`
	// OssCode 资源配置编码
	OssCode string `json:"oss_code"`
	// Endpoint 访问端点
	Endpoint string `json:"endpoint"`
	// PublicEndpoint 外部公开访问端点
	PublicEndpoint string `json:"public_endpoint"`
	// UsePathStyle URL 路径风格（1: Path-Style, 0: Virtual-Hosted-Style）
	UsePathStyle int32 `json:"use_path_style"`
	// MaxFileSize 租户级直传单文件上限字节数
	MaxFileSize int64 `json:"max_file_size"`
	// AccessKey 访问密钥 ID
	AccessKey string `json:"access_key"`
	// SecretKey 秘密访问密钥（输出自动脱敏为 ******）
	SecretKey string `json:"secret_key" mask:"secret"`
	// BucketName 存储桶名称
	BucketName string `json:"bucket_name"`
	// Region 区域
	Region string `json:"region"`
	// BaseDir 本地目录
	BaseDir string `json:"base_dir,omitempty"`
	// Remark 备注
	Remark string `json:"remark,omitempty"`
	// Status 状态 (1:待启用, 2:启用中)
	Status int32 `json:"status"`
	// CreateTime 创建时间
	CreateTime string `json:"create_time"`
}

// PresignedURLVO 定义网关输出的预签名上传或下载响应视图对象。
type PresignedURLVO struct {
	// ObjectKey 多租户隔离的对象存储 Key
	ObjectKey string `json:"object_key"`
	// URL 预签名上传或下载链接
	URL string `json:"url"`
	// Method 对应的 HTTP 方法 ("PUT" 或 "GET")
	Method string `json:"method"`
	// Expires 有效期秒数
	Expires int64 `json:"expires"`
	// Direct 是否为对象存储直连预签名 URL
	Direct bool `json:"direct"`
	// StorageDriver 实际使用的存储驱动标识
	StorageDriver string `json:"storage_driver"`
}

// PostInfoVO 定义网关输出的系统岗位视图对象（雪花 ID 序列化为字符串）。
type PostInfoVO struct {
	// ID 岗位主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// Category 岗位类型 (1:高层, 2:中层, 3:基层, 4:其他)
	Category int32 `json:"category"`
	// PostCode 岗位编码
	PostCode string `json:"post_code"`
	// PostName 岗位名称
	PostName string `json:"post_name"`
	// Sort 排序号
	Sort int32 `json:"sort"`
	// Remark 备注
	Remark string `json:"remark,omitempty"`
	// Status 状态
	Status int32 `json:"status"`
}

// RegionInfoVO 定义网关输出的国家/省/市/区县多级行政区划树视图对象。
type RegionInfoVO struct {
	// Code 区划编码
	Code string `json:"code"`
	// ParentCode 父级区划编码
	ParentCode string `json:"parent_code"`
	// Ancestors 祖先区划路径
	Ancestors string `json:"ancestors,omitempty"`
	// Name 区划名称
	Name string `json:"name"`
	// ProvinceCode 省级编码
	ProvinceCode string `json:"province_code,omitempty"`
	// ProvinceName 省级名称
	ProvinceName string `json:"province_name,omitempty"`
	// CityCode 市级编码
	CityCode string `json:"city_code,omitempty"`
	// CityName 市级名称
	CityName string `json:"city_name,omitempty"`
	// DistrictCode 区县级编码
	DistrictCode string `json:"district_code,omitempty"`
	// DistrictName 区县级名称
	DistrictName string `json:"district_name,omitempty"`
	// RegionLevel 行政区划级别
	RegionLevel int32 `json:"region_level"`
	// Sort 排序号
	Sort int32 `json:"sort"`
	// Remark 备注
	Remark string `json:"remark,omitempty"`
	// Children 子节点列表
	Children []*RegionInfoVO `json:"children,omitempty"`
}

// RegisterConfigVO 定义网关输出的受控自助注册配置视图对象。
type RegisterConfigVO struct {
	// Enabled 是否开启自助注册
	Enabled bool `json:"enabled"`
	// DefaultTenantID 默认租户编号
	DefaultTenantID string `json:"defaultTenantId"`
	// CaptchaEnabled 是否开启图形验证码
	CaptchaEnabled bool `json:"captchaEnabled"`
	// AccountMinLength 账号最小长度
	AccountMinLength int32 `json:"accountMinLength"`
	// AccountMaxLength 账号最大长度
	AccountMaxLength int32 `json:"accountMaxLength"`
	// PasswordMinLength 密码最小长度
	PasswordMinLength int32 `json:"passwordMinLength"`
	// PasswordMaxLength 密码最大长度
	PasswordMaxLength int32 `json:"passwordMaxLength"`
}

// RegisterResultVO 定义网关输出的受控自助注册结果视图对象。
type RegisterResultVO struct {
	// TenantID 租户编号
	TenantID string `json:"tenantId"`
	// Account 登录账号
	Account string `json:"account"`
	// NextAction 下一步动作（LOGIN）
	NextAction string `json:"nextAction"`
}

// UsualLogInfoVO 定义网关输出的通用业务日志视图对象（雪花 ID 序列化为字符串）。
type UsualLogInfoVO struct {
	// ID 通用日志主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ServiceID 服务标识
	ServiceID string `json:"service_id"`
	// ServerHost 服务 Host
	ServerHost string `json:"server_host"`
	// ServerIP 服务 IP
	ServerIP string `json:"server_ip"`
	// Env 软件环境
	Env string `json:"env"`
	// LogLevel 日志级别
	LogLevel string `json:"log_level"`
	// LogID 日志 ID
	LogID string `json:"log_id"`
	// LogData 日志时间或摘要
	LogData string `json:"log_data"`
	// Method 请求方法
	Method string `json:"method,omitempty"`
	// RequestURI 请求接口
	RequestURI string `json:"request_uri"`
	// UserAgent 客户端 User-Agent
	UserAgent string `json:"user_agent,omitempty"`
	// Params 请求数据或错误详情
	Params string `json:"params,omitempty"`
	// CreateUser 创建人 ID
	CreateUser snowflake.ID `json:"create_user"`
	// Account 操作人账号
	Account string `json:"account,omitempty"`
	// CreateTime 创建时间
	CreateTime string `json:"create_time"`
}

// TopMenuInfoVO 定义网关输出的顶部导航菜单分组视图对象（雪花 ID 序列化为字符串）。
type TopMenuInfoVO struct {
	// ID 顶部菜单主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// Code 菜单分组编码
	Code string `json:"code"`
	// Name 菜单分组名称
	Name string `json:"name"`
	// Source 菜单分组图标
	Source string `json:"source"`
	// Path 菜单分组路径
	Path string `json:"path"`
	// Sort 排序号
	Sort int32 `json:"sort"`
}

// TagCategoryVO 定义网关输出的标签分类视图对象（所有 64 位标识与 lockVersion 序列化为字符串）。
type TagCategoryVO struct {
	// ID 标签分类雪花主键 ID
	ID snowflake.ID `json:"id"`
	// CategoryCode 分类稳定编码
	CategoryCode string `json:"categoryCode"`
	// CategoryName 分类名称
	CategoryName string `json:"categoryName"`
	// SelectionMode 选择模式（1:单选, 2:多选）
	SelectionMode int32 `json:"selectionMode"`
	// SelectionModeName 选择模式中文名称
	SelectionModeName string `json:"selectionModeName,omitempty"`
	// MaxSelectCount 最大可选数量
	MaxSelectCount int32 `json:"maxSelectCount"`
	// Sort 排序号
	Sort int32 `json:"sort"`
	// Remark 分类说明
	Remark string `json:"remark,omitempty"`
	// Status 状态（0:停用, 1:启用）
	Status int32 `json:"status"`
	// StatusName 状态中文名称
	StatusName string `json:"statusName,omitempty"`
	// TagCount 未删除标签总数
	TagCount int64 `json:"tagCount"`
	// CreateTime 创建时间
	CreateTime string `json:"createTime,omitempty"`
	// UpdateTime 更新时间
	UpdateTime string `json:"updateTime,omitempty"`
	// LockVersion 乐观并发控制版本号（字符串形式）
	LockVersion string `json:"lockVersion"`
}

// TagMutationVO 定义网关输出的标签分类或标签写操作结果视图对象。
type TagMutationVO struct {
	// ID 资源主键 ID
	ID snowflake.ID `json:"id"`
	// Status 当前状态
	Status int32 `json:"status"`
	// LockVersion 最新乐观并发控制版本号
	LockVersion string `json:"lockVersion"`
}

// TagVO 定义网关输出的标签列表、详情与递归管理树节点视图对象。
type TagVO struct {
	// ID 标签雪花主键 ID
	ID snowflake.ID `json:"id"`
	// CategoryID 所属分类主键 ID
	CategoryID snowflake.ID `json:"categoryId"`
	// ParentID 父标签主键 ID（顶级为 "0"）
	ParentID string `json:"parentId"`
	// TagCode 标签稳定编码
	TagCode string `json:"tagCode"`
	// TagName 标签名称
	TagName string `json:"tagName"`
	// Ancestors 祖先路径（详情与树返回）
	Ancestors string `json:"ancestors,omitempty"`
	// Depth 层级深度（1~8）
	Depth int32 `json:"depth"`
	// Sort 排序号
	Sort int32 `json:"sort"`
	// Remark 标签说明
	Remark string `json:"remark,omitempty"`
	// Status 状态（0:停用, 1:启用）
	Status int32 `json:"status"`
	// StatusName 状态中文名称
	StatusName string `json:"statusName,omitempty"`
	// CreateTime 创建时间
	CreateTime string `json:"createTime,omitempty"`
	// UpdateTime 更新时间
	UpdateTime string `json:"updateTime,omitempty"`
	// LockVersion 乐观并发控制版本号
	LockVersion string `json:"lockVersion"`
	// Children 子标签列表
	Children []*TagVO `json:"children,omitempty"`
}

// TagOptionVO 定义网关输出的路径有效标签选项视图对象。
type TagOptionVO struct {
	// ID 标签主键 ID
	ID snowflake.ID `json:"id"`
	// TagCode 标签编码
	TagCode string `json:"tagCode"`
	// TagName 标签名称
	TagName string `json:"tagName"`
	// ParentID 父标签主键 ID（顶级为 "0"）
	ParentID string `json:"parentId"`
	// Depth 层级深度
	Depth int32 `json:"depth"`
	// Sort 排序号
	Sort int32 `json:"sort"`
}

// PromptActionStateVO 定义提示词可执行动作集合视图对象。
type PromptActionStateVO struct {
	// Editable 是否可编辑
	Editable bool `json:"editable"`
	// Removable 是否可删除
	Removable bool `json:"removable"`
	// Publishable 是否可手工发布
	Publishable bool `json:"publishable"`
	// Disableable 是否可停用
	Disableable bool `json:"disableable"`
	// Rollbackable 是否存在历史版本可回滚
	Rollbackable bool `json:"rollbackable"`
}

// PromptValidationIssueVO 定义提示词模板或变量校验问题视图对象。
type PromptValidationIssueVO struct {
	// Field 问题归属字段
	Field string `json:"field,omitempty"`
	// VariableName 问题关联变量名
	VariableName string `json:"variableName,omitempty"`
	// Message 具体提示信息
	Message string `json:"message"`
}

// PromptMessageVO 定义提示词渲染输出的单条角色消息视图对象。
type PromptMessageVO struct {
	// Role 消息角色（SYSTEM / USER）
	Role string `json:"role"`
	// Content 纯文本消息内容
	Content string `json:"content"`
}

// PromptListItemVO 定义网关输出的提示词分页列表摘要视图对象。
type PromptListItemVO struct {
	// ID 提示词主键 ID
	ID snowflake.ID `json:"id"`
	// PromptCode 稳定编码
	PromptCode string `json:"promptCode"`
	// PromptName 提示词名称
	PromptName string `json:"promptName"`
	// PromptType 业务类型（GENERAL / SYSTEM / TEXT / IMAGE）
	PromptType string `json:"promptType"`
	// PromptTypeName 业务类型中文名称
	PromptTypeName string `json:"promptTypeName,omitempty"`
	// PublishMode 发布方式（1:普通发布, 2:自动发布）
	PublishMode int32 `json:"publishMode"`
	// PublishModeName 发布方式中文名称
	PublishModeName string `json:"publishModeName,omitempty"`
	// Status 状态（0:草稿, 1:已发布, 2:已停用）
	Status int32 `json:"status"`
	// StatusName 状态中文名称
	StatusName string `json:"statusName,omitempty"`
	// CurrentVersionNo 当前生效版本号
	CurrentVersionNo int32 `json:"currentVersionNo"`
	// DraftDirty 是否存在待发布草稿
	DraftDirty bool `json:"draftDirty"`
	// LockVersion 乐观并发控制版本号
	LockVersion string `json:"lockVersion"`
	// CreateUser 创建人 ID
	CreateUser string `json:"createUser,omitempty"`
	// UpdateUser 更新人 ID
	UpdateUser string `json:"updateUser,omitempty"`
	// CreateTime 创建时间
	CreateTime string `json:"createTime,omitempty"`
	// UpdateTime 更新时间
	UpdateTime string `json:"updateTime,omitempty"`
	// Actions 可执行操作状态
	Actions PromptActionStateVO `json:"actions"`
}

// PromptVersionVO 定义网关输出的提示词不可变发布版本视图对象。
type PromptVersionVO struct {
	// ID 版本主键 ID
	ID snowflake.ID `json:"id"`
	// PromptID 所属提示词主键 ID
	PromptID snowflake.ID `json:"promptId"`
	// VersionNo 版本号
	VersionNo int32 `json:"versionNo"`
	// PromptCode 编码快照
	PromptCode string `json:"promptCode"`
	// PromptName 名称快照
	PromptName string `json:"promptName"`
	// PromptType 类型快照
	PromptType string `json:"promptType"`
	// PromptTypeName 类型名称
	PromptTypeName string `json:"promptTypeName,omitempty"`
	// FixedInstruction 固定指令快照
	FixedInstruction string `json:"fixedInstruction"`
	// UserTemplate 用户模板快照
	UserTemplate string `json:"userTemplate"`
	// Variables 有序变量定义快照数组（原样透传 JSON 数组，不改写任意字段或默认值类型）
	Variables json.RawMessage `json:"variables"`
	// SourceType 来源类型（1:手工发布, 2:回滚发布, 3:自动发布）
	SourceType int32 `json:"sourceType"`
	// SourceTypeName 来源类型名称
	SourceTypeName string `json:"sourceTypeName,omitempty"`
	// SourceVersionID 回滚来源版本 ID
	SourceVersionID string `json:"sourceVersionId,omitempty"`
	// SourceDraftRevision 来源草稿修订号
	SourceDraftRevision string `json:"sourceDraftRevision"`
	// ContentHash SHA-256 快照哈希
	ContentHash string `json:"contentHash"`
	// ChangeNote 变更或回滚说明
	ChangeNote string `json:"changeNote"`
	// PublishUser 发布人 ID
	PublishUser string `json:"publishUser,omitempty"`
	// PublishTime 发布时间
	PublishTime string `json:"publishTime,omitempty"`
}

// PromptDetailVO 定义网关输出的提示词完整草稿与当前生效版本详情视图对象。
type PromptDetailVO struct {
	// ID 提示词主键 ID
	ID snowflake.ID `json:"id"`
	// PromptCode 稳定编码
	PromptCode string `json:"promptCode"`
	// PromptName 提示词名称
	PromptName string `json:"promptName"`
	// PromptType 业务类型
	PromptType string `json:"promptType"`
	// PromptTypeName 业务类型名称
	PromptTypeName string `json:"promptTypeName,omitempty"`
	// PublishMode 发布方式
	PublishMode int32 `json:"publishMode"`
	// PublishModeName 发布方式名称
	PublishModeName string `json:"publishModeName,omitempty"`
	// FixedInstruction 固定指令草稿
	FixedInstruction string `json:"fixedInstruction"`
	// UserTemplate 用户模板草稿
	UserTemplate string `json:"userTemplate"`
	// Variables 有序变量定义数组（原样透传 JSON 数组）
	Variables json.RawMessage `json:"variables"`
	// DraftRevision 草稿修订号
	DraftRevision string `json:"draftRevision"`
	// DraftDirty 是否存在待发布草稿
	DraftDirty bool `json:"draftDirty"`
	// Status 状态
	Status int32 `json:"status"`
	// StatusName 状态名称
	StatusName string `json:"statusName,omitempty"`
	// CurrentVersionID 当前生效版本 ID
	CurrentVersionID string `json:"currentVersionId,omitempty"`
	// CurrentVersionNo 当前生效版本号
	CurrentVersionNo int32 `json:"currentVersionNo"`
	// LockVersion 乐观并发控制版本号
	LockVersion string `json:"lockVersion"`
	// CreateTime 创建时间
	CreateTime string `json:"createTime,omitempty"`
	// UpdateTime 更新时间
	UpdateTime string `json:"updateTime,omitempty"`
	// CurrentVersion 当前生效发布版本快照
	CurrentVersion *PromptVersionVO `json:"currentVersion,omitempty"`
	// Actions 可执行操作状态
	Actions PromptActionStateVO `json:"actions"`
	// Warnings 草稿服务端校验警告
	Warnings []PromptValidationIssueVO `json:"warnings"`
}

// PromptMutationVO 定义网关输出的提示词写操作结果视图对象。
type PromptMutationVO struct {
	// ID 提示词主键 ID
	ID snowflake.ID `json:"id"`
	// PromptType 业务类型
	PromptType string `json:"promptType"`
	// PromptTypeName 业务类型名称
	PromptTypeName string `json:"promptTypeName,omitempty"`
	// PublishMode 发布方式
	PublishMode int32 `json:"publishMode"`
	// PublishModeName 发布方式名称
	PublishModeName string `json:"publishModeName,omitempty"`
	// Status 当前状态
	Status int32 `json:"status"`
	// LockVersion 最新乐观并发控制版本号
	LockVersion string `json:"lockVersion"`
	// DraftRevision 最新草稿修订号
	DraftRevision string `json:"draftRevision"`
	// VersionID 本次生成的发布版本 ID（如有）
	VersionID string `json:"versionId,omitempty"`
	// VersionNo 本次生成的发布版本号（如有）
	VersionNo int32 `json:"versionNo,omitempty"`
	// Warnings 校验警告列表
	Warnings []PromptValidationIssueVO `json:"warnings"`
}

// PromptRenderResultVO 定义网关输出的提示词无状态预览或渲染结果视图对象。
type PromptRenderResultVO struct {
	// Valid 模板与变量校验是否通过
	Valid bool `json:"valid"`
	// PromptCode 稳定编码
	PromptCode string `json:"promptCode,omitempty"`
	// PromptType 业务类型
	PromptType string `json:"promptType,omitempty"`
	// PromptTypeName 业务类型名称
	PromptTypeName string `json:"promptTypeName,omitempty"`
	// VersionID 版本 ID
	VersionID string `json:"versionId,omitempty"`
	// VersionNo 版本号
	VersionNo int32 `json:"versionNo,omitempty"`
	// FixedInstruction 渲染后固定指令
	FixedInstruction string `json:"fixedInstruction,omitempty"`
	// UserMessage 渲染后用户消息
	UserMessage string `json:"userMessage,omitempty"`
	// Messages 按顺序排列的最终消息数组
	Messages []PromptMessageVO `json:"messages"`
	// ReferencedVariables 模板中引用的变量列表
	ReferencedVariables []string `json:"referencedVariables"`
	// UnresolvedVariables 未解析或校验失败的变量名列表
	UnresolvedVariables []string `json:"unresolvedVariables"`
	// Errors 校验错误列表
	Errors []PromptValidationIssueVO `json:"errors"`
	// Warnings 校验警告列表
	Warnings []PromptValidationIssueVO `json:"warnings"`
}

// AttachDeleteVO 返回逐项删除结果，不能仅根据 affected 判断对象状态。
type AttachDeleteVO struct {
	// Affected 本次新完成的删除数量。
	Affected int64 `json:"affected"`
	// Results 全部附件处理结果。
	Results []AttachDeleteItemVO `json:"results"`
}

// AttachDeleteItemVO 表示一个附件的处理状态及安全提示。
type AttachDeleteItemVO struct {
	// ID 附件主键。
	ID snowflake.ID `json:"id"`
	// State deleted、already_deleted、not_found、object_failed、metadata_failed 或 storage_unavailable。
	State string `json:"state"`
	// Message 可展示给用户的处理说明。
	Message string `json:"message"`
}
