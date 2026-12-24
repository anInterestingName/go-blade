package checkarch

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScanRealRepo(t *testing.T) {
	repoRoot := filepath.Join("..", "..", "..")
	report, err := Scan(repoRoot)
	require.NoError(t, err)
	require.Empty(t, report.Violations, "当前仓库不应存在架构或部署红线违规: %v", report.Violations)
	require.Equal(t, []string{"ai", "auth", "commerce", "desk", "gateway", "resource", "system", "vpn"}, report.Services)
	require.Greater(t, report.ScannedFiles, 50)
}

func TestRunCLIOutput(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := Run([]string{"-root", filepath.Join("..", "..", "..")}, &stdout, &stderr)
	require.NoError(t, err)
	require.Contains(t, stdout.String(), "架构与部署静态门禁校验通过")
	require.Empty(t, stderr.String())
}

func TestMinimalCompliantFixture(t *testing.T) {
	root := createMinimalCompliantRepo(t)
	report, err := Scan(root)
	require.NoError(t, err)
	require.Empty(t, report.Violations)
	require.Equal(t, []string{"alpha", "beta"}, report.Services)
}

func TestDepDirectionRule(t *testing.T) {
	t.Run("pkg与api禁止依赖services且services禁止跨服务直引", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "pkg/bad/bad.go", "package bad\nimport _ \"github.com/go-blade/services/alpha/internal/svc\"\n")
		writeFixtureFile(t, root, "api/bad/bad.go", "package bad\nimport _ \"github.com/go-blade/services/beta\"\n")
		writeFixtureFile(t, root, "services/alpha/internal/svc/cross.go", "package svc\nimport _ \"github.com/go-blade/services/beta/internal/model\"\n")

		report, err := Scan(root)
		require.NoError(t, err)
		require.Len(t, countRule(report, ruleDepDirection), 3)
	})

	t.Run("test与testkit文件豁免跨服务引用", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "services/alpha/internal/svc/cross_test.go", "package svc\nimport _ \"github.com/go-blade/services/beta/testkit\"\n")
		writeFixtureFile(t, root, "services/alpha/testkit/helper.go", "package testkit\nimport _ \"github.com/go-blade/services/beta/internal/model\"\n")

		report, err := Scan(root)
		require.NoError(t, err)
		require.Empty(t, countRule(report, ruleDepDirection))
	})
}

func TestNoRuntimeAutoMigrateRule(t *testing.T) {
	t.Run("拦截运行期AutoMigrate调用", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "services/alpha/internal/svc/init.go", "package svc\ntype db interface{ AutoMigrate(...any) error }\nfunc bad(d db) { _ = d.AutoMigrate(nil) }\n")

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleNoRuntimeAutoMigrate)
		require.Len(t, v, 1)
		require.Equal(t, 3, v[0].Line)
	})

	t.Run("不误报AutoMigrateModels并豁免testkit与migration记录表", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "services/alpha/internal/model/models.go", "package model\nfunc AutoMigrateModels() []any { return nil }\nfunc use() { _ = AutoMigrateModels() }\n")
		writeFixtureFile(t, root, "services/alpha/testkit/seed.go", "package testkit\ntype db interface{ AutoMigrate(...any) error }\nfunc ok(d db) { _ = d.AutoMigrate(nil) }\n")
		writeFixtureFile(t, root, "pkg/migration/migration.go", "package migration\ntype db interface{ AutoMigrate(...any) error }\nfunc ensureTable(d db) { _ = d.AutoMigrate(nil) }\n")

		report, err := Scan(root)
		require.NoError(t, err)
		require.Empty(t, countRule(report, ruleNoRuntimeAutoMigrate))
	})
}

func TestServiceRegistrySyncRule(t *testing.T) {
	t.Run("新增服务未同步到注册表与Nacos模板时报错", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "services/gamma/go.mod", "module github.com/go-blade/services/gamma\ngo 1.26.0\n")

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleServiceRegistrySync)
		require.GreaterOrEqual(t, len(v), 7)
	})

	t.Run("禁止旧deploy/nacos平行目录回流", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "deploy/nacos/prod/alpha-api-prod.yaml", "Name: alpha-api\n")

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleServiceRegistrySync)
		require.NotEmpty(t, v)
		require.Contains(t, v[0].File, "deploy/nacos/prod")
	})

	t.Run("拦截孤儿overlay模板", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "deploy/nacos/overlays/prod/unknown-api.yaml", "Name: unknown-api\n")

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleServiceRegistrySync)
		require.NotEmpty(t, v)
		var found bool
		for _, item := range v {
			if strings.Contains(item.Message, "孤儿配置") {
				found = true
				break
			}
		}
		require.True(t, found, "应报告孤儿 overlay 违规: %v", v)
	})

	t.Run("拦截缺失base服务模板", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		require.NoError(t, os.Remove(filepath.Join(root, "deploy", "nacos", "base", "beta-api.yaml")))

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleServiceRegistrySync)
		require.NotEmpty(t, v)
		var found bool
		for _, item := range v {
			if item.File == "deploy/nacos/base/beta-api.yaml" {
				found = true
				break
			}
		}
		require.True(t, found, "应报告缺失 base/beta-api.yaml: %v", v)
	})
}

func TestNacosZeroSecretRule(t *testing.T) {
	t.Run("拦截base与overlays中的非空敏感键且不泄露密钥值", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		const (
			secretDSN     = "postgres://admin:super-secret-dsn-999@db:5432/blade"
			secretJWT     = "super-secret-jwt-value-888"
			secretCard    = "super-secret-card-key-777"
			secretKeyring = `{"active":"v1","keys":{"v1":"super-secret-panel-666"}}`
		)
		writeFixtureFile(t, root, "deploy/nacos/base/alpha-api.yaml", "Name: alpha-api\nDB:\n  DSN: "+secretDSN+"\nCardKeys:\n  v1: "+secretCard+"\n")
		writeFixtureFile(t, root, "deploy/nacos/overlays/prod/beta-api.yaml", "Auth:\n  AccessSecret: "+secretJWT+"\nPanelStore:\n  KeyringJSON: '"+secretKeyring+"'\n")

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleNacosZeroSecret)
		require.NotEmpty(t, v)

		var joined strings.Builder
		for _, item := range v {
			joined.WriteString(item.String())
			joined.WriteByte('\n')
		}
		output := joined.String()
		require.Contains(t, output, "DB.DSN")
		require.Contains(t, output, "CardKeys")
		require.Contains(t, output, "Auth.AccessSecret")
		require.Contains(t, output, "PanelStore.KeyringJSON")
		for _, leaked := range []string{secretDSN, secretJWT, secretCard, "super-secret-panel-666"} {
			require.NotContains(t, output, leaked, "零密钥门禁报错绝不能泄露敏感值")
		}
	})

	t.Run("目录stat与WalkDir及文件读取异常时必须上报违规而非静默跳过", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		baseDir := filepath.Join(root, "deploy", "nacos", "base")

		// 1. os.Stat 返回非 IsNotExist 错误（如权限不足）
		var statReport Report
		scanNacosTemplateDir(root, "base", baseDir, &statReport,
			func(string) (os.FileInfo, error) { return nil, os.ErrPermission },
			filepath.WalkDir,
			os.ReadFile,
		)
		statViolations := countRule(statReport, ruleNacosZeroSecret)
		require.Len(t, statViolations, 1)
		require.Equal(t, "deploy/nacos/base", statViolations[0].File)
		require.Contains(t, statViolations[0].Message, "无法访问")

		// 2. WalkDir 回调收到 walkErr 且 d 为 nil 时记录违规并继续扫描后续敏感文件
		var walkErrReport Report
		badPath := filepath.Join(baseDir, "unreadable-dir")
		secretFile := filepath.Join(baseDir, "alpha-api.yaml")
		writeFixtureFile(t, root, "deploy/nacos/base/alpha-api.yaml", "DB:\n  DSN: postgres://u:super-secret@db/x\n")
		scanNacosTemplateDir(root, "base", baseDir, &walkErrReport,
			os.Stat,
			func(dir string, fn fs.WalkDirFunc) error {
				if err := fn(badPath, nil, os.ErrPermission); err != nil {
					return err
				}
				return filepath.WalkDir(dir, func(p string, d fs.DirEntry, e error) error {
					if p != secretFile {
						return nil
					}
					return fn(p, d, e)
				})
			},
			os.ReadFile,
		)
		walkViolations := countRule(walkErrReport, ruleNacosZeroSecret)
		require.Len(t, walkViolations, 2, "violations: %v", walkViolations)
		require.Equal(t, "deploy/nacos/base/unreadable-dir", walkViolations[0].File)
		require.Equal(t, "deploy/nacos/base/alpha-api.yaml", walkViolations[1].File)
		require.NotContains(t, walkViolations[1].String(), "super-secret")

		// 3. WalkDir 返回整体错误时必须上报违规
		var walkRetReport Report
		scanNacosTemplateDir(root, "overlays", filepath.Join(root, "deploy", "nacos", "overlays"), &walkRetReport,
			os.Stat,
			func(string, fs.WalkDirFunc) error { return errors.New("walk boom") },
			os.ReadFile,
		)
		walkRetViolations := countRule(walkRetReport, ruleNacosZeroSecret)
		require.Len(t, walkRetViolations, 1)
		require.Equal(t, "deploy/nacos/overlays", walkRetViolations[0].File)
		require.Contains(t, walkRetViolations[0].Message, "异常终止")

		// 4. ReadFile 失败时上报违规，且 filepath.Rel 失败时回退为路径而非跳过
		var readErrReport Report
		scanNacosTemplateDir(root, "base", baseDir, &readErrReport,
			os.Stat,
			filepath.WalkDir,
			func(string) ([]byte, error) { return nil, os.ErrPermission },
		)
		readViolations := countRule(readErrReport, ruleNacosZeroSecret)
		require.NotEmpty(t, readViolations)
		for _, v := range readViolations {
			require.Contains(t, v.Message, "读取 Nacos 配置模板失败")
		}
		absOther := filepath.Join(t.TempDir(), "alpha-api.yaml")
		require.Equal(t, filepath.ToSlash(absOther), nacosDisplayPath("relative/root", absOther))
	})
}

func TestSQLMigrationRedlineRule(t *testing.T) {
	t.Run("校验000024起禁止外键约束触发器生成列与非blade_表名", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		// 连续补齐 000002..000024，确保 000024 触发内容红线扫描
		for ver := 2; ver <= 23; ver++ {
			name := filepath.Join("deploy", "sql", "postgresql", "migrations", strings.ReplaceAll("000000_stub.up.sql", "000000", pad6(ver)))
			writeFixtureFile(t, root, name, "SELECT 1;\n")
		}
		writeFixtureFile(t, root, "deploy/sql/postgresql/migrations/000024_bad.up.sql", `
CREATE TABLE evil_order (
	id BIGINT PRIMARY KEY,
	tenant_id VARCHAR(12) NOT NULL REFERENCES blade_tenant(id),
	CONSTRAINT fk_test FOREIGN KEY (tenant_id) REFERENCES blade_tenant(id),
	amount INT CHECK (amount > 0),
	total INT GENERATED ALWAYS AS (amount * 2) STORED
);
CREATE OR REPLACE TRIGGER trg_evil BEFORE INSERT ON evil_order EXECUTE FUNCTION noop();
`)

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleSQLMigrationRedline)
		require.GreaterOrEqual(t, len(v), 6)
	})

	t.Run("忽略SQL注释与字符串字面量且放行000023及以前历史脚本", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "deploy/sql/postgresql/migrations/000001_init.up.sql", `
CREATE TABLE legacy_tbl (
	id BIGINT PRIMARY KEY REFERENCES other(id),
	CHECK (id > 0)
);
`)
		for ver := 2; ver <= 24; ver++ {
			name := filepath.Join("deploy", "sql", "postgresql", "migrations", pad6(ver)+"_ok.up.sql")
			content := "SELECT 1;\n"
			if ver == 24 {
				content = `
-- 注释里的 FOREIGN KEY (x) REFERENCES y(z) 和 CHECK (1=1) 和 CREATE TRIGGER 和 CREATE TABLE bad
/* 块注释：
   GENERATED ALWAYS AS (1) STORED
   REFERENCES foo(bar)
*/
CREATE TABLE IF NOT EXISTS public.blade_demo (
	id BIGINT PRIMARY KEY,
	note TEXT NOT NULL DEFAULT 'CREATE TABLE foo CHECK (1) FOREIGN KEY REFERENCES x(y)'
);
`
			}
			writeFixtureFile(t, root, name, content)
		}

		report, err := Scan(root)
		require.NoError(t, err)
		require.Empty(t, countRule(report, ruleSQLMigrationRedline))
	})

	t.Run("版本号断档时报错", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "deploy/sql/postgresql/migrations/000003_gap.up.sql", "SELECT 1;\n")

		report, err := Scan(root)
		require.NoError(t, err)
		require.Len(t, countRule(report, ruleSQLMigrationRedline), 1)
	})
}

func TestProdComposeRedlineRule(t *testing.T) {
	t.Run("放行环境变量注入的业务密钥并支持YAML锚点合并", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.app.yml", `
x-backend-env: &backend-env
  APP_ENV: prod
  NACOS_PASSWORD: ${NACOS_PASSWORD:?required}
  REDIS_PASS: ${REDIS_PASS:-}

x-db-env: &db-env
  BLADE_DB_DSN: ${BLADE_DB_DSN:?required}

services:
  service-alpha:
    image: ghcr.io/org/alpha:1.0.0
    environment:
      <<: [*backend-env, *db-env]
      JWT_ACCESS_SECRET: ${JWT_ACCESS_SECRET:?required}
      BLADE_CSRF_SECRET: ${BLADE_CSRF_SECRET:?required}
      AUTH_CLIENT_SECRET_KEY: ${AUTH_CLIENT_SECRET_KEY:?required}
      BLADE_CRYPTO_MASTER_KEY: ${BLADE_CRYPTO_MASTER_KEY:?required}
      EMAIL_HMAC_SECRET: ${EMAIL_HMAC_SECRET:-}
      SMTP_PASSWORD: ${SMTP_PASSWORD:-}
      REPORT_PASSWORD: ${REPORT_PASSWORD:-}
  ingress:
    image: caddy:2.9.1-alpine
    ports:
      - "80:80"
      - "443:443"
`)

		report, err := Scan(root)
		require.NoError(t, err)
		require.Empty(t, countRule(report, ruleProdComposeRedline))
	})

	t.Run("拦截latest镜像、非回环端口、拓扑开关双写及锚点合并中的硬编码密钥且不泄露值", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		const (
			plainPG     = "plain-password-123"
			plainDSN    = "postgres://u:secret-dsn-pass@postgres:5432/db"
			plainJWT    = "plain-jwt-secret-xyz"
			plainNacos  = "hardcoded-nacos-pw"
			plainSMTP   = "hardcoded-smtp-pw"
			plainReport = "hardcoded-report-pw"
		)
		writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.infra.yml", `
services:
  postgres:
    image: postgres:latest
    ports:
      - "5432:5432"
    environment:
      POSTGRES_PASSWORD: `+plainPG+`
`)
		writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.app.yml", `
x-backend-env: &backend-env
  JWT_ACCESS_SECRET: `+plainJWT+`
  REDIS_ENABLED: "true"

x-db-env: &db-env
  BLADE_DB_DSN: "`+plainDSN+`"

services:
  service-alpha:
    image: ghcr.io/org/alpha
    environment:
      <<: [*backend-env, *db-env]
      NACOS_PASSWORD: `+plainNacos+`
      SMTP_PASSWORD: `+plainSMTP+`
      REPORT_PASSWORD: `+plainReport+`
`)

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleProdComposeRedline)
		// postgres: latest + port + POSTGRES_PASSWORD (3)
		// service-alpha: image + JWT_ACCESS_SECRET + REDIS_ENABLED + BLADE_DB_DSN + NACOS_PASSWORD + SMTP_PASSWORD + REPORT_PASSWORD (7)
		require.Len(t, v, 10, "violations: %v", v)

		var joined strings.Builder
		for _, item := range v {
			joined.WriteString(item.String())
			joined.WriteByte('\n')
		}
		output := joined.String()
		for _, leaked := range []string{plainPG, plainDSN, plainJWT, plainNacos, plainSMTP, plainReport} {
			require.NotContains(t, output, leaked, "Compose 门禁报错绝不能泄露敏感值")
		}
		require.Contains(t, output, "REDIS_ENABLED")
		require.Contains(t, output, "BLADE_DB_DSN")
		require.Contains(t, output, "JWT_ACCESS_SECRET")
	})

	t.Run("禁止业务服务注入一次性超管凭据且seed-prod禁止硬编码超管密码", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		const plainAdminPass = "plain-admin-pass-secret-999"

		// 正向：seed-prod 使用环境变量注入合法放行
		writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.app.yml", `
x-base-env: &base-env
  APP_ENV: prod
  NACOS_PASSWORD: ${NACOS_PASSWORD:?required}

services:
  seed-prod:
    image: ghcr.io/org/migrate:1.0.0
    profiles: ["ops"]
    environment:
      BLADE_ADMIN_EMAIL: ${BLADE_ADMIN_EMAIL:?required}
      BLADE_ADMIN_PASSWORD: ${BLADE_ADMIN_PASSWORD:?required}
  service-system:
    image: ghcr.io/org/system:1.0.0
    environment:
      <<: *base-env
`)
		report, err := Scan(root)
		require.NoError(t, err)
		require.Empty(t, countRule(report, ruleProdComposeRedline))

		// 负向：service-system 注入超管凭据被拦截，且 seed-prod 硬编码明文密码被拦截不泄露值
		writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.app.yml", `
x-base-env: &base-env
  APP_ENV: prod
  NACOS_PASSWORD: ${NACOS_PASSWORD:?required}

services:
  seed-prod:
    image: ghcr.io/org/migrate:1.0.0
    profiles: ["ops"]
    environment:
      BLADE_ADMIN_EMAIL: admin@example.com
      BLADE_ADMIN_PASSWORD: `+plainAdminPass+`
  service-system:
    image: ghcr.io/org/system:1.0.0
    environment:
      <<: *base-env
      BLADE_ADMIN_EMAIL: ${BLADE_ADMIN_EMAIL:?required}
      BLADE_ADMIN_PASSWORD: ${BLADE_ADMIN_PASSWORD:?required}
`)
		report, err = Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleProdComposeRedline)
		// seed-prod: BLADE_ADMIN_PASSWORD 明文 (1)
		// service-system: BLADE_ADMIN_EMAIL + BLADE_ADMIN_PASSWORD 禁止注入 (2)
		require.Len(t, v, 3, "violations: %v", v)

		var joined strings.Builder
		for _, item := range v {
			joined.WriteString(item.String())
			joined.WriteByte('\n')
		}
		output := joined.String()
		require.Contains(t, output, "BLADE_ADMIN_EMAIL")
		require.Contains(t, output, "BLADE_ADMIN_PASSWORD")
		require.Contains(t, output, "seed-prod")
		require.Contains(t, output, "service-system")
		require.NotContains(t, output, plainAdminPass, "Compose 门禁报错绝不能泄露超管密码")
	})
}

func createMinimalCompliantRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()

	writeFixtureFile(t, root, "deploy/nacos/base/blade-common.yaml", "RPCSecurityGroup: BLADE_RPC\n")
	writeFixtureFile(t, root, "deploy/nacos/overlays/dev/blade-common.yaml", "Mode: dev\n")
	writeFixtureFile(t, root, "deploy/nacos/overlays/compose/blade-common.yaml", "Mode: dev\n")
	writeFixtureFile(t, root, "deploy/nacos/overlays/prod/blade-common.yaml", "Mode: pro\n")
	for _, svc := range []string{"alpha", "beta"} {
		writeFixtureFile(t, root, "services/"+svc+"/go.mod", "module github.com/go-blade/services/"+svc+"\ngo 1.26.0\n")
		writeFixtureFile(t, root, "services/"+svc+"/cmd/api/main.go", "package main\nfunc main() {}\n")
		writeFixtureFile(t, root, "deploy/nacos/base/"+svc+"-api.yaml", "Name: "+svc+"-api\n")
	}
	writeFixtureFile(t, root, "pkg/demo/demo.go", "package demo\n")
	writeFixtureFile(t, root, "api/demo/demo.go", "package demo\n")

	writeFixtureFile(t, root, "go.work", "go 1.26.0\nuse (\n\t./api\n\t./pkg\n\t./services/alpha\n\t./services/beta\n)\n")
	writeFixtureFile(t, root, "docker-bake.hcl", `
group "all" {
  targets = ["alpha", "beta"]
}
target "alpha" {}
target "beta" {}
`)
	writeFixtureFile(t, root, "scripts/check.ps1", `
$AllModules = @(
  @{ Name = "alpha"; Path = "services/alpha" },
  @{ Name = "beta"; Path = "services/beta" }
)
`)
	writeFixtureFile(t, root, "scripts/check.sh", `
case "$TARGET" in
  all|alpha|beta|services/alpha|services/beta) ;;
esac
for pair in "alpha:services/alpha" "beta:services/beta"; do :; done
run_module "alpha" "services/alpha" "1"
run_module "beta" "services/beta" "1"
`)
	writeFixtureFile(t, root, ".github/workflows/ci.yml", `
jobs:
  test:
    steps:
      - uses: actions/setup-go@v5
        with:
          cache-dependency-path: |
            services/alpha/go.sum
            services/beta/go.sum
      - run: |
          for mod in api pkg services/alpha services/beta; do echo "$mod"; done
`)
	writeFixtureFile(t, root, "deploy/sql/postgresql/migrations/000001_init.up.sql", "CREATE TABLE blade_init (id BIGINT PRIMARY KEY);\n")
	writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.infra.yml", `
services:
  postgres:
    image: postgres:16.4-alpine
    ports:
      - "127.0.0.1:5432:5432"
    environment:
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?required}
`)
	writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.app.yml", `
x-base-env: &base-env
  APP_ENV: prod
  NACOS_PASSWORD: ${NACOS_PASSWORD:?required}

services:
  service-alpha:
    image: ghcr.io/org/alpha:1.0.0
    environment:
      <<: *base-env
  ingress:
    image: caddy:2.9.1-alpine
    ports:
      - "80:80"
      - "443:443"
`)
	return root
}

func writeFixtureFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, []byte(content), 0o600))
}

func countRule(report Report, rule string) []Violation {
	var out []Violation
	for _, v := range report.Violations {
		if v.Rule == rule {
			out = append(out, v)
		}
	}
	return out
}

func pad6(n int) string {
	s := make([]byte, 6)
	for i := 5; i >= 0; i-- {
		s[i] = byte('0' + n%10)
		n /= 10
	}
	return string(s)
}
