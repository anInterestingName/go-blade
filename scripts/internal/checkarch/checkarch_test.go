package checkarch

import (
	"bytes"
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
	t.Run("拦截latest镜像、非回环端口、锚点合并中的选项A违规及硬编码密码", func(t *testing.T) {
		root := createMinimalCompliantRepo(t)
		writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.infra.yml", `
services:
  postgres:
    image: postgres:latest
    ports:
      - "5432:5432"
    environment:
      POSTGRES_PASSWORD: plain-password-123
`)
		writeFixtureFile(t, root, "deploy/docker-compose/prod/docker-compose.app.yml", `
x-bad-env: &bad-env
  BLADE_DB_DSN: "postgres://u:p@postgres:5432/db"

services:
  service-alpha:
    image: ghcr.io/org/alpha
    environment:
      <<: *bad-env
      NACOS_PASSWORD: hardcoded
`)

		report, err := Scan(root)
		require.NoError(t, err)
		v := countRule(report, ruleProdComposeRedline)
		require.Len(t, v, 6)
	})
}

func createMinimalCompliantRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()

	for _, svc := range []string{"alpha", "beta"} {
		writeFixtureFile(t, root, "services/"+svc+"/go.mod", "module github.com/go-blade/services/"+svc+"\ngo 1.26.0\n")
		writeFixtureFile(t, root, "services/"+svc+"/cmd/api/main.go", "package main\nfunc main() {}\n")
		writeFixtureFile(t, root, "deploy/nacos/prod/"+svc+"-api-prod.yaml", "Name: "+svc+"-api\n")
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
