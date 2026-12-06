// Package test 提供系统管理微服务与 PostgreSQL 部署脚本（Schema 与 Seed Data）的自动化校验测试。
package test

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

// TestDeploySQL_SchemaAndSeedValidation 校验 PostgreSQL 权威迁移脚本与开发种子的表结构、种子数据完整性及 admin 账号 bcrypt 密码哈希。
func TestDeploySQL_SchemaAndSeedValidation(t *testing.T) {
	migDir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	refSeedPath := filepath.Join(migDir, "000002_reference_seed.up.sql")
	devSeedPath := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "seed", "development.sql")

	entries, err := os.ReadDir(migDir)
	require.NoError(t, err, "读取 PostgreSQL 迁移目录失败")
	var migFiles []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".up.sql") {
			migFiles = append(migFiles, entry.Name())
		}
	}
	sort.Strings(migFiles)
	require.NotEmpty(t, migFiles, "PostgreSQL 迁移目录为空")

	var allMigrations strings.Builder
	for _, name := range migFiles {
		raw, readErr := os.ReadFile(filepath.Join(migDir, name))
		require.NoError(t, readErr, "读取迁移脚本失败: %s", name)
		allMigrations.Write(raw)
		allMigrations.WriteByte('\n')
	}
	schemaSQL := allMigrations.String()

	refSeedBytes, err := os.ReadFile(refSeedPath)
	require.NoError(t, err, "读取 000002_reference_seed.up.sql 失败")
	refSeedSQL := string(refSeedBytes)

	devSeedBytes, err := os.ReadFile(devSeedPath)
	require.NoError(t, err, "读取 development.sql 失败")
	devSeedSQL := string(devSeedBytes)

	// 1. 校验 PostgreSQL 权威迁移中核心表的建表语句及关键列定义
	expectedTablesAndColumns := map[string][]string{
		"blade_tenant": {
			"id", "tenant_id", "tenant_name", "linkman", "contact_number", "address",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_user": {
			"id", "tenant_id", "account", "password", "name", "real_name", "avatar", "email", "phone",
			"dept_id", "role_id", "create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_dept": {
			"id", "tenant_id", "parent_id", "dept_name", "full_name", "sort", "remark",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_role": {
			"id", "tenant_id", "parent_id", "role_name", "role_alias", "data_scope_type", "data_scope_dept_ids", "sort",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_menu": {
			"id", "parent_id", "code", "name", "alias", "path", "component", "icon", "sort", "category", "action",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_role_menu": {
			"id", "role_id", "menu_id",
		},
		"blade_dict": {
			"id", "parent_id", "code", "dict_key", "dict_value", "sort", "remark",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_notice": {
			"id", "tenant_id", "title", "category", "release_time", "content",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_log_api": {
			"id", "tenant_id", "service_name", "user_id", "account", "method", "path",
			"query_params", "request_body", "status_code", "duration_ms", "client_ip", "trace_id", "created_at",
		},
		"blade_mq_outbox": {
			"id", "tenant_id", "topic", "message_key", "payload", "headers", "trace_id",
			"status", "retry_count", "max_retries", "next_retry_at", "error_msg", "created_at", "updated_at",
		},
		"blade_param": {
			"id", "tenant_id", "param_name", "param_key", "param_value", "remark", "lock_version",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_setting_audit": {
			"id", "setting_key", "storage_key", "param_id", "before_source", "before_value",
			"after_source", "after_value", "before_version", "after_version",
			"operator_user_id", "operator_dept_id", "operator_account", "trace_id", "tenant_id", "create_time",
		},
		"blade_log_error": {
			"id", "tenant_id", "service_name", "user_id", "account", "method", "path",
			"query_params", "request_body", "status_code", "error_type", "error_msg", "stack_trace", "client_ip", "trace_id", "created_at",
		},
		"blade_attach": {
			"id", "tenant_id", "link", "domain", "name", "original_name", "extension", "attach_size", "content_type",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_oss": {
			"id", "tenant_id", "category", "oss_code", "endpoint", "access_key", "secret_key", "bucket_name", "region",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_post": {
			"id", "tenant_id", "category", "post_code", "post_name", "sort", "remark",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_region": {
			"code", "parent_code", "ancestors", "name", "province_code", "province_name",
			"city_code", "city_name", "district_code", "district_name", "region_level", "sort", "remark", "is_deleted",
		},
		"blade_log_usual": {
			"id", "tenant_id", "service_id", "server_host", "server_ip", "env", "log_level",
			"log_id", "log_data", "method", "request_uri", "user_agent", "params", "create_user", "account", "create_time",
		},
		"blade_top_menu": {
			"id", "tenant_id", "code", "name", "source", "path", "sort",
			"create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_top_menu_setting": {
			"id", "tenant_id", "top_menu_id", "menu_id",
		},
		"blade_tag_category": {
			"id", "tenant_id", "category_code", "category_name", "selection_mode", "max_select_count",
			"sort", "remark", "lock_version", "create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_tag": {
			"id", "tenant_id", "category_id", "parent_id", "ancestors", "depth", "tag_code", "tag_name",
			"sort", "remark", "lock_version", "create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_ai_prompt": {
			"id", "tenant_id", "prompt_code", "prompt_name", "prompt_type", "publish_mode",
			"fixed_instruction", "user_template", "variable_schema", "draft_revision", "draft_dirty",
			"current_version_id", "current_version_no", "lock_version", "create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
		"blade_ai_prompt_version": {
			"id", "tenant_id", "prompt_id", "version_no", "prompt_code", "prompt_name", "prompt_type",
			"fixed_instruction", "user_template", "variable_schema", "source_type", "source_version_id", "source_draft_revision",
			"content_hash", "change_note", "publish_user", "publish_time", "create_user", "create_dept", "create_time", "update_user", "update_time", "status", "is_deleted",
		},
	}

	for table, cols := range expectedTablesAndColumns {
		block := extractPGTableBlock(schemaSQL, table)
		require.NotEmpty(t, block, "PostgreSQL 迁移缺少表定义: %s", table)
		for _, col := range cols {
			colPattern := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(col) + `\s+`)
			assert.True(t, colPattern.MatchString(block), "表 %s 缺少列定义: %s", table, col)
		}
	}

	// 2. 校验参考种子（000002）与开发种子（development.sql）的核心业务表 INSERT 语句完整性
	refSeedTables := []string{
		"blade_tenant",
		"blade_role",
		"blade_menu",
		"blade_role_menu",
		"blade_dict",
		"blade_param",
		"blade_region",
	}
	for _, table := range refSeedTables {
		assert.Contains(t, refSeedSQL, "INSERT INTO "+table+" ", "000002_reference_seed.up.sql 缺少表 %s 的种子数据 INSERT 语句", table)
	}

	devSeedTables := []string{
		"blade_dept",
		"blade_user",
		"blade_post",
		"blade_notice",
		"blade_param",
	}
	for _, table := range devSeedTables {
		assert.Contains(t, devSeedSQL, "INSERT INTO "+table+" ", "development.sql 缺少表 %s 的开发种子 INSERT 语句", table)
	}

	// 3. 校验网关 requireWritePerm 所需的权限码及规范权限码在 PostgreSQL 迁移种子中均已覆盖
	requiredActions := []string{
		"user:add", "user:delete", "user:reset",
		"dept:add", "dept:delete",
		"role:add", "role:delete", "role:grant",
		"menu:add", "menu:delete",
		"dict:add", "dict:delete",
		"tenant:add", "tenant:delete",
		"param:add", "param:delete",
		"post:add", "post:delete",
		"region:add", "region:delete",
		"attach:delete", "oss:add", "oss:delete",
		"notice:add", "notice:delete",
		"log:usual:list",
		"topmenu:list", "topmenu:add", "topmenu:edit", "topmenu:delete", "topmenu:setting",
		"system:tag-category:view", "system:tag-category:create", "system:tag-category:edit", "system:tag-category:status", "system:tag-category:delete",
		"system:tag:view", "system:tag:create", "system:tag:edit", "system:tag:status", "system:tag:delete",
		"ai:prompt:view", "ai:prompt:create", "ai:prompt:edit", "ai:prompt:copy", "ai:prompt:delete",
		"ai:prompt:preview", "ai:prompt:publish", "ai:prompt:disable", "ai:prompt:rollback", "ai:prompt:system-manage",
		"system:user:add", "system:user:edit", "system:user:remove", "system:role:grant",
		"desk:notice:view",
		"vpn:settings:view", "vpn:settings:edit",
	}
	for _, act := range requiredActions {
		assert.Contains(t, schemaSQL, "'"+act+"'", "PostgreSQL 迁移缺少按钮权限码: %s", act)
	}

	// 4. 提取 development.sql 中 admin 用户的 bcrypt 哈希字符串，校验明文 "admin123"
	reBcrypt := regexp.MustCompile(`\$2[aby]\$\d{2}\$[./A-Za-z0-9]{53}`)
	matches := reBcrypt.FindAllString(devSeedSQL, -1)
	require.NotEmpty(t, matches, "未能在 development.sql 中提取到合法的 bcrypt 哈希字符串")

	adminHash := strings.TrimSpace(matches[0])
	err = bcrypt.CompareHashAndPassword([]byte(adminHash), []byte("admin123"))
	if err != nil {
		genHash, _ := bcrypt.GenerateFromPassword([]byte("admin123"), bcrypt.DefaultCost)
		t.Fatalf("development.sql 中 admin 密码哈希 (%s) 与 'admin123' 不匹配: %v (可用哈希示例: %s)", adminHash, err, string(genHash))
	}
}

// extractPGTableBlock 从合并后的 PostgreSQL DDL 中提取指定表的 CREATE TABLE (...) 主体，确保列校验精确落在对应表内。
func extractPGTableBlock(sqlText, table string) string {
	marker := "CREATE TABLE " + table + " ("
	start := strings.Index(sqlText, marker)
	if start < 0 {
		return ""
	}
	rest := sqlText[start:]
	end := strings.Index(rest, "\n);")
	if end < 0 {
		return rest
	}
	return rest[:end+3]
}
