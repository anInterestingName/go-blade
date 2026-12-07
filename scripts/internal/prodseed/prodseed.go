// Package prodseed 提供生产环境首启所需的最小管理员与根部门幂等初始化能力（与开发种子彻底隔离）。
package prodseed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/mail"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

const (
	// DefaultTenantID 为平台默认管理组租户编号。
	DefaultTenantID = "000000"
	// SuperAdminRoleID 为参考种子预置的超级管理员角色主键。
	SuperAdminRoleID int64 = 1123598816738675201
	// RootDeptID 为首启默认创建的根部门主键。
	RootDeptID int64 = 1123598813738675201
	// AdminUserID 为首启默认创建的超级管理员用户主键。
	AdminUserID int64 = 1123598821738675201
	// InitPasswordParamID 为新增用户初始密码参数行主键。
	InitPasswordParamID int64 = 1123598819738675201

	defaultAdminName    = "管理员"
	defaultRootDeptName = "总部"
	initPasswordKey     = "account.initPassword"
)

// Config 定义生产首启种子初始化参数，全部敏感凭据仅从部署期临时环境变量读取。
type Config struct {
	AdminEmail       string
	AdminPassword    string
	AdminName        string
	RootDeptName     string
	RootDeptFullName string
	InitPassword     string
}

// Result 记录生产首启种子的脱敏执行结果（不含任何明文密码或哈希）。
type Result struct {
	TenantID         string
	RootDeptID       int64
	RootDeptCreated  bool
	AdminUserID      int64
	AdminEmail       string
	AdminUserCreated bool
	InitParamCreated bool
}

// Store 抽象生产首启种子所需的最小数据库事务仓储操作，便于单元测试与真实 PostgreSQL 解耦。
type Store interface {
	VerifyReferenceSeed(ctx context.Context) error
	FindRootDeptID(ctx context.Context) (int64, bool, error)
	CreateRootDept(ctx context.Context, dept RootDeptRecord) error
	FindExistingAdminOrAccount(ctx context.Context, email string) (int64, bool, error)
	AdminUserIDExists(ctx context.Context, id int64) (bool, error)
	CreateAdminUser(ctx context.Context, user AdminUserRecord) error
	InitPasswordParamExists(ctx context.Context) (bool, error)
	CreateInitPasswordParam(ctx context.Context, param InitParamRecord) error
}

// RootDeptRecord 描述待写入的根部门最小字段。
type RootDeptRecord struct {
	ID       int64
	TenantID string
	DeptName string
	FullName string
	NowUTC   time.Time
}

// AdminUserRecord 描述待写入的超级管理员最小字段。
type AdminUserRecord struct {
	ID           int64
	TenantID     string
	Account      string
	Email        string
	PasswordHash string
	Name         string
	RealName     string
	DeptID       int64
	RoleID       string
	NowUTC       time.Time
}

// InitParamRecord 描述可选写入的初始密码参数记录。
type InitParamRecord struct {
	ID        int64
	TenantID  string
	ParamKey  string
	ParamVal  string
	ParamName string
	NowUTC    time.Time
}

// LoadConfigFromEnv 从环境变量加载并规范化生产首启种子配置。
func LoadConfigFromEnv() Config {
	cfg := Config{
		AdminEmail:       os.Getenv("BLADE_ADMIN_EMAIL"),
		AdminPassword:    os.Getenv("BLADE_ADMIN_PASSWORD"),
		AdminName:        os.Getenv("BLADE_ADMIN_NAME"),
		RootDeptName:     os.Getenv("BLADE_ROOT_DEPT_NAME"),
		RootDeptFullName: os.Getenv("BLADE_ROOT_DEPT_FULL_NAME"),
		InitPassword:     os.Getenv("BLADE_INIT_PASSWORD"),
	}
	return normalizeConfig(cfg)
}

func normalizeConfig(cfg Config) Config {
	cfg.AdminEmail = strings.ToLower(strings.TrimSpace(cfg.AdminEmail))
	cfg.AdminName = strings.TrimSpace(cfg.AdminName)
	if cfg.AdminName == "" {
		cfg.AdminName = defaultAdminName
	}
	cfg.RootDeptName = strings.TrimSpace(cfg.RootDeptName)
	if cfg.RootDeptName == "" {
		cfg.RootDeptName = defaultRootDeptName
	}
	cfg.RootDeptFullName = strings.TrimSpace(cfg.RootDeptFullName)
	if cfg.RootDeptFullName == "" {
		cfg.RootDeptFullName = cfg.RootDeptName
	}
	return cfg
}

// Validate 校验管理员邮箱、强密码及展示名称长度边界，错误消息不回显任何密码。
func (c Config) Validate() error {
	normalized := normalizeConfig(c)
	if normalized.AdminEmail == "" {
		return errors.New("BLADE_ADMIN_EMAIL is required for production seed")
	}
	if len(normalized.AdminEmail) > 254 || strings.ContainsAny(normalized.AdminEmail, " \t\r\n") {
		return errors.New("BLADE_ADMIN_EMAIL format is invalid")
	}
	addr, err := mail.ParseAddress(normalized.AdminEmail)
	if err != nil || !strings.EqualFold(addr.Address, normalized.AdminEmail) || !strings.Contains(normalized.AdminEmail, "@") {
		return errors.New("BLADE_ADMIN_EMAIL must be a valid single email address")
	}
	pwdBytes := len([]byte(c.AdminPassword))
	if pwdBytes < 12 || pwdBytes > 72 {
		return errors.New("BLADE_ADMIN_PASSWORD must be 12 to 72 bytes")
	}
	if utf8.RuneCountInString(normalized.AdminName) > 20 {
		return errors.New("BLADE_ADMIN_NAME must not exceed 20 characters")
	}
	if utf8.RuneCountInString(normalized.RootDeptName) > 45 || utf8.RuneCountInString(normalized.RootDeptFullName) > 45 {
		return errors.New("BLADE_ROOT_DEPT_NAME and BLADE_ROOT_DEPT_FULL_NAME must not exceed 45 characters")
	}
	if normalized.InitPassword != "" {
		initBytes := len([]byte(normalized.InitPassword))
		if initBytes < 8 || initBytes > 72 {
			return errors.New("BLADE_INIT_PASSWORD must be 8 to 72 bytes when set")
		}
	}
	return nil
}

// RunFromEnv 从环境变量加载配置并在真实 PostgreSQL 上执行幂等生产首启初始化。
func RunFromEnv(ctx context.Context, db *gorm.DB) (Result, error) {
	return Apply(ctx, db, LoadConfigFromEnv())
}

// Apply 在单个 PostgreSQL 事务内幂等初始化根部门、超级管理员及可选初始密码参数。
func Apply(ctx context.Context, db *gorm.DB, cfg Config) (Result, error) {
	if db == nil || db.Dialector == nil || db.Dialector.Name() != "postgres" {
		return Result{}, errors.New("PostgreSQL production seed requires a PostgreSQL connection")
	}
	normalized := normalizeConfig(cfg)
	if err := normalized.Validate(); err != nil {
		return Result{}, err
	}

	var out Result
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var applyErr error
		out, applyErr = applyWithStore(ctx, &gormStore{tx: tx}, normalized, time.Now().UTC().Truncate(time.Second))
		return applyErr
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Result{}, err
	}
	return out, nil
}

func applyWithStore(ctx context.Context, store Store, cfg Config, nowUTC time.Time) (Result, error) {
	if store == nil {
		return Result{}, errors.New("production seed store is required")
	}
	cfg = normalizeConfig(cfg)
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	if err := store.VerifyReferenceSeed(ctx); err != nil {
		return Result{}, err
	}

	res := Result{
		TenantID:   DefaultTenantID,
		AdminEmail: cfg.AdminEmail,
	}

	rootDeptID, deptExists, err := store.FindRootDeptID(ctx)
	if err != nil {
		return Result{}, err
	}
	if !deptExists {
		rootDeptID = RootDeptID
		if err := store.CreateRootDept(ctx, RootDeptRecord{
			ID:       rootDeptID,
			TenantID: DefaultTenantID,
			DeptName: cfg.RootDeptName,
			FullName: cfg.RootDeptFullName,
			NowUTC:   nowUTC,
		}); err != nil {
			return Result{}, err
		}
		res.RootDeptCreated = true
	}
	res.RootDeptID = rootDeptID

	existingUserID, userExists, err := store.FindExistingAdminOrAccount(ctx, cfg.AdminEmail)
	if err != nil {
		return Result{}, err
	}
	if userExists {
		res.AdminUserID = existingUserID
	} else {
		idBusy, err := store.AdminUserIDExists(ctx, AdminUserID)
		if err != nil {
			return Result{}, err
		}
		if idBusy {
			return Result{}, fmt.Errorf("default admin user id %d is already occupied; review blade_user before seeding", AdminUserID)
		}
		hash, err := bcrypt.GenerateFromPassword([]byte(cfg.AdminPassword), bcrypt.DefaultCost)
		if err != nil {
			return Result{}, errors.New("failed to hash BLADE_ADMIN_PASSWORD")
		}
		if err := store.CreateAdminUser(ctx, AdminUserRecord{
			ID:           AdminUserID,
			TenantID:     DefaultTenantID,
			Account:      cfg.AdminEmail,
			Email:        cfg.AdminEmail,
			PasswordHash: string(hash),
			Name:         cfg.AdminName,
			RealName:     cfg.AdminName,
			DeptID:       rootDeptID,
			RoleID:       strconv.FormatInt(SuperAdminRoleID, 10),
			NowUTC:       nowUTC,
		}); err != nil {
			return Result{}, err
		}
		res.AdminUserID = AdminUserID
		res.AdminUserCreated = true
	}

	if cfg.InitPassword != "" {
		exists, err := store.InitPasswordParamExists(ctx)
		if err != nil {
			return Result{}, err
		}
		if !exists {
			if err := store.CreateInitPasswordParam(ctx, InitParamRecord{
				ID:        InitPasswordParamID,
				TenantID:  DefaultTenantID,
				ParamName: "账号初始密码",
				ParamKey:  initPasswordKey,
				ParamVal:  cfg.InitPassword,
				NowUTC:    nowUTC,
			}); err != nil {
				return Result{}, err
			}
			res.InitParamCreated = true
		}
	}
	return res, nil
}

type gormStore struct {
	tx *gorm.DB
}

func (s *gormStore) VerifyReferenceSeed(ctx context.Context) error {
	var tenantCount int64
	if err := s.tx.WithContext(ctx).Raw(
		"SELECT COUNT(*) FROM blade_tenant WHERE tenant_id = ? AND is_deleted = 0",
		DefaultTenantID,
	).Scan(&tenantCount).Error; err != nil {
		return fmt.Errorf("failed to verify default tenant: %w", err)
	}
	if tenantCount == 0 {
		return errors.New("default tenant 000000 not found; run blade-migrate before -seed-prod")
	}

	var roleCount int64
	if err := s.tx.WithContext(ctx).Raw(
		"SELECT COUNT(*) FROM blade_role WHERE id = ? AND tenant_id = ? AND is_deleted = 0",
		SuperAdminRoleID, DefaultTenantID,
	).Scan(&roleCount).Error; err != nil {
		return fmt.Errorf("failed to verify super admin role: %w", err)
	}
	if roleCount == 0 {
		return errors.New("super admin role not found; run blade-migrate before -seed-prod")
	}
	return nil
}

func (s *gormStore) FindRootDeptID(ctx context.Context) (int64, bool, error) {
	var id sql.NullInt64
	if err := s.tx.WithContext(ctx).Raw(
		"SELECT MIN(id) FROM blade_dept WHERE tenant_id = ? AND parent_id = 0 AND is_deleted = 0",
		DefaultTenantID,
	).Scan(&id).Error; err != nil {
		return 0, false, fmt.Errorf("failed to query root department: %w", err)
	}
	if !id.Valid || id.Int64 <= 0 {
		return 0, false, nil
	}
	return id.Int64, true, nil
}

func (s *gormStore) CreateRootDept(ctx context.Context, dept RootDeptRecord) error {
	if err := s.tx.WithContext(ctx).Exec(`
INSERT INTO blade_dept (
	id, tenant_id, parent_id, dept_name, full_name, sort, remark,
	create_user, create_dept, create_time, update_user, update_time, status, is_deleted
) VALUES (?, ?, 0, ?, ?, 1, '生产初始化根部门', 0, 0, ?, 0, ?, 1, 0)`,
		dept.ID, dept.TenantID, dept.DeptName, dept.FullName, dept.NowUTC, dept.NowUTC,
	).Error; err != nil {
		return fmt.Errorf("failed to insert root department: %w", err)
	}
	return nil
}

func (s *gormStore) FindExistingAdminOrAccount(ctx context.Context, email string) (int64, bool, error) {
	rolePattern := "%," + strconv.FormatInt(SuperAdminRoleID, 10) + ",%"
	var id sql.NullInt64
	if err := s.tx.WithContext(ctx).Raw(`
SELECT id
FROM blade_user
WHERE is_deleted = 0
  AND (
    (tenant_id = ? AND (',' || COALESCE(role_id, '') || ',') LIKE ?)
    OR LOWER(TRIM(account)) = ?
    OR LOWER(TRIM(email)) = ?
  )
ORDER BY id ASC
LIMIT 1`,
		DefaultTenantID, rolePattern, email, email,
	).Scan(&id).Error; err != nil {
		return 0, false, fmt.Errorf("failed to query existing admin user: %w", err)
	}
	if !id.Valid || id.Int64 <= 0 {
		return 0, false, nil
	}
	return id.Int64, true, nil
}

func (s *gormStore) AdminUserIDExists(ctx context.Context, id int64) (bool, error) {
	var count int64
	if err := s.tx.WithContext(ctx).Raw("SELECT COUNT(*) FROM blade_user WHERE id = ?", id).Scan(&count).Error; err != nil {
		return false, fmt.Errorf("failed to check admin user id availability: %w", err)
	}
	return count > 0, nil
}

func (s *gormStore) CreateAdminUser(ctx context.Context, user AdminUserRecord) error {
	if err := s.tx.WithContext(ctx).Exec(`
INSERT INTO blade_user (
	id, tenant_id, account, password, name, real_name, avatar, email, phone,
	dept_id, post_id, role_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted
) VALUES (?, ?, ?, ?, ?, ?, '', ?, '', ?, '', ?, 0, 0, ?, 0, ?, 1, 0)`,
		user.ID, user.TenantID, user.Account, user.PasswordHash, user.Name, user.RealName,
		user.Email, user.DeptID, user.RoleID, user.NowUTC, user.NowUTC,
	).Error; err != nil {
		return fmt.Errorf("failed to insert super admin user: %w", err)
	}
	return nil
}

func (s *gormStore) InitPasswordParamExists(ctx context.Context) (bool, error) {
	var count int64
	if err := s.tx.WithContext(ctx).Raw(
		"SELECT COUNT(*) FROM blade_param WHERE tenant_id = ? AND param_key = ? AND is_deleted = 0",
		DefaultTenantID, initPasswordKey,
	).Scan(&count).Error; err != nil {
		return false, fmt.Errorf("failed to query init password param: %w", err)
	}
	return count > 0, nil
}

func (s *gormStore) CreateInitPasswordParam(ctx context.Context, param InitParamRecord) error {
	if err := s.tx.WithContext(ctx).Exec(`
INSERT INTO blade_param (
	id, tenant_id, param_name, param_key, param_value, remark,
	create_user, create_dept, create_time, update_user, update_time, status, is_deleted
) VALUES (?, ?, ?, ?, ?, '新增用户未指定密码时的初始密码', 0, 0, ?, 0, ?, 1, 0)`,
		param.ID, param.TenantID, param.ParamName, param.ParamKey, param.ParamVal, param.NowUTC, param.NowUTC,
	).Error; err != nil {
		return fmt.Errorf("failed to insert init password param: %w", err)
	}
	return nil
}
