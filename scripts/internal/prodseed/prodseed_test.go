package prodseed

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"
)

type fakeDialector struct {
	gorm.Dialector
	name string
}

func (f fakeDialector) Name() string { return f.name }

type memoryStore struct {
	refReady       bool
	rootDept       *RootDeptRecord
	users          []AdminUserRecord
	occupiedIDs    map[int64]bool
	initParam      *InitParamRecord
	createUserHits int
	createDeptHits int
}

func (m *memoryStore) VerifyReferenceSeed(context.Context) error {
	if !m.refReady {
		return errors.New("default tenant 000000 not found; run blade-migrate before -seed-prod")
	}
	return nil
}

func (m *memoryStore) FindRootDeptID(context.Context) (int64, bool, error) {
	if m.rootDept == nil {
		return 0, false, nil
	}
	return m.rootDept.ID, true, nil
}

func (m *memoryStore) CreateRootDept(_ context.Context, dept RootDeptRecord) error {
	m.createDeptHits++
	cp := dept
	m.rootDept = &cp
	return nil
}

func (m *memoryStore) FindExistingAdminOrAccount(_ context.Context, email string) (int64, bool, error) {
	for _, u := range m.users {
		if strings.Contains(","+u.RoleID+",", ",1123598816738675201,") ||
			strings.EqualFold(u.Account, email) ||
			strings.EqualFold(u.Email, email) {
			return u.ID, true, nil
		}
	}
	return 0, false, nil
}

func (m *memoryStore) AdminUserIDExists(_ context.Context, id int64) (bool, error) {
	return m.occupiedIDs[id], nil
}

func (m *memoryStore) CreateAdminUser(_ context.Context, user AdminUserRecord) error {
	m.createUserHits++
	m.users = append(m.users, user)
	return nil
}

func (m *memoryStore) InitPasswordParamExists(context.Context) (bool, error) {
	return m.initParam != nil, nil
}

func (m *memoryStore) CreateInitPasswordParam(_ context.Context, param InitParamRecord) error {
	cp := param
	m.initParam = &cp
	return nil
}

func TestConfigValidate(t *testing.T) {
	valid := Config{
		AdminEmail:    "OpsAdmin@Example.COM ",
		AdminPassword: "StrongProdPassword!2026",
	}
	require.NoError(t, valid.Validate())

	badCases := []struct {
		name string
		cfg  Config
	}{
		{name: "missing_email", cfg: Config{AdminPassword: "StrongProdPassword!2026"}},
		{name: "bad_email", cfg: Config{AdminEmail: "not-an-email", AdminPassword: "StrongProdPassword!2026"}},
		{name: "display_name_email", cfg: Config{AdminEmail: "Admin <admin@example.com>", AdminPassword: "StrongProdPassword!2026"}},
		{name: "short_password", cfg: Config{AdminEmail: "admin@example.com", AdminPassword: "short"}},
		{name: "too_long_password", cfg: Config{AdminEmail: "admin@example.com", AdminPassword: strings.Repeat("a", 73)}},
		{name: "long_admin_name", cfg: Config{AdminEmail: "admin@example.com", AdminPassword: "StrongProdPassword!2026", AdminName: strings.Repeat("字", 21)}},
		{name: "long_dept_name", cfg: Config{AdminEmail: "admin@example.com", AdminPassword: "StrongProdPassword!2026", RootDeptName: strings.Repeat("部", 46)}},
		{name: "short_init_password", cfg: Config{AdminEmail: "admin@example.com", AdminPassword: "StrongProdPassword!2026", InitPassword: "123"}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			require.Error(t, err)
			if tc.cfg.AdminPassword != "" {
				require.NotContains(t, err.Error(), tc.cfg.AdminPassword)
			}
			if tc.cfg.InitPassword != "" {
				require.NotContains(t, err.Error(), tc.cfg.InitPassword)
			}
		})
	}
}

func TestApplyRequiresPostgreSQL(t *testing.T) {
	_, err := Apply(t.Context(), &gorm.DB{Config: &gorm.Config{Dialector: fakeDialector{name: "sqlite"}}}, Config{
		AdminEmail:    "admin@example.com",
		AdminPassword: "StrongProdPassword!2026",
	})
	require.ErrorContains(t, err, "PostgreSQL")
}

func TestApplyWithStore_LifecycleAndIdempotency(t *testing.T) {
	now := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)
	store := &memoryStore{refReady: false}
	cfg := Config{
		AdminEmail:    "Admin@Example.com",
		AdminPassword: "ProdSuperSecret#2026",
		InitPassword:  "InitPass#2026",
	}

	// 1. 缺少前置参考种子时 Fail-Fast
	_, err := applyWithStore(t.Context(), store, cfg, now)
	require.ErrorContains(t, err, "blade-migrate")

	// 2. 首次执行：创建根部门、超管与可选初始密码参数
	store.refReady = true
	res, err := applyWithStore(t.Context(), store, cfg, now)
	require.NoError(t, err)
	require.True(t, res.RootDeptCreated)
	require.True(t, res.AdminUserCreated)
	require.True(t, res.InitParamCreated)
	require.Equal(t, RootDeptID, res.RootDeptID)
	require.Equal(t, AdminUserID, res.AdminUserID)
	require.Equal(t, "admin@example.com", res.AdminEmail)
	require.Len(t, store.users, 1)
	require.Equal(t, "admin@example.com", store.users[0].Account)
	require.Equal(t, "1123598816738675201", store.users[0].RoleID)
	require.NoError(t, bcrypt.CompareHashAndPassword([]byte(store.users[0].PasswordHash), []byte("ProdSuperSecret#2026")))
	require.NotNil(t, store.initParam)
	require.Equal(t, "InitPass#2026", store.initParam.ParamVal)

	// 3. 幂等重跑（即使传入新密码，也绝不覆盖已有管理员密码）
	originalHash := store.users[0].PasswordHash
	cfg.AdminPassword = "AnotherPassword#9999"
	res2, err := applyWithStore(t.Context(), store, cfg, now.Add(time.Minute))
	require.NoError(t, err)
	require.False(t, res2.RootDeptCreated)
	require.False(t, res2.AdminUserCreated)
	require.False(t, res2.InitParamCreated)
	require.Equal(t, 1, store.createDeptHits)
	require.Equal(t, 1, store.createUserHits)
	require.Equal(t, originalHash, store.users[0].PasswordHash)
}

func TestApplyWithStore_OccupiedAdminIDAndExistingRootDept(t *testing.T) {
	now := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)
	store := &memoryStore{
		refReady:    true,
		rootDept:    &RootDeptRecord{ID: 9001, TenantID: DefaultTenantID, DeptName: "平台部"},
		occupiedIDs: map[int64]bool{AdminUserID: true},
	}
	_, err := applyWithStore(t.Context(), store, Config{
		AdminEmail:    "admin@example.com",
		AdminPassword: "ProdSuperSecret#2026",
	}, now)
	require.ErrorContains(t, err, "occupied")
}
