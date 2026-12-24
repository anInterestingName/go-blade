// Package checkarch 提供微服务依赖方向、运行时禁用 AutoMigrate、服务注册一致性、
// PostgreSQL 增量迁移红线及生产 Compose 安全基线的静态门禁检查。
package checkarch

import (
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	pkgconfig "github.com/go-blade/pkg/config"
	"gopkg.in/yaml.v3"
)

// Violation 表示一条静态架构门禁违规记录。
type Violation struct {
	Rule    string
	File    string
	Line    int
	Message string
}

// String 返回便于终端检索的标准化违规输出。
func (v Violation) String() string {
	if v.Line > 0 {
		return fmt.Sprintf("[%s] %s:%d: %s", v.Rule, v.File, v.Line, v.Message)
	}
	return fmt.Sprintf("[%s] %s: %s", v.Rule, v.File, v.Message)
}

// Report 汇总架构门禁的扫描计数与违规列表。
type Report struct {
	Services     []string
	ScannedFiles int
	Violations   []Violation
}

const (
	ruleDepDirection         = "dep-direction"
	ruleNoRuntimeAutoMigrate = "no-runtime-automigrate"
	ruleServiceRegistrySync  = "service-registry-sync"
	ruleNacosZeroSecret      = "nacos-zero-secret"
	ruleSQLMigrationRedline  = "sql-migration-redline"
	ruleProdComposeRedline   = "prod-compose-redline"

	serviceImportPrefix = "github.com/go-blade/services/"
	minEnforcedSQLVer   = 24
)

var (
	// nonSecretTopologyForbiddenEnvVars 仅保留非敏感 Nacos 拓扑开关，防止在 Compose 双写。
	nonSecretTopologyForbiddenEnvVars = map[string]struct{}{
		"REDIS_ENABLED": {},
		"REDIS_HOST":    {},
	}

	// oneTimeBootstrapForbiddenEnvVars 定义仅允许一次性 ops 容器使用的超管初始化凭据，禁止注入常驻业务服务。
	oneTimeBootstrapForbiddenEnvVars = map[string]struct{}{
		"BLADE_ADMIN_EMAIL":    {},
		"BLADE_ADMIN_PASSWORD": {},
	}

	sensitiveEnvVars = map[string]struct{}{
		"POSTGRES_PASSWORD":        {},
		"PGPASSWORD":               {},
		"BLADE_DB_DSN":             {},
		"BLADE_DB_PASSWORD":        {},
		"JWT_ACCESS_SECRET":        {},
		"REDIS_PASS":               {},
		"BLADE_CSRF_SECRET":        {},
		"AUTH_CLIENT_SECRET_KEY":   {},
		"BLADE_CRYPTO_MASTER_KEY":  {},
		"EMAIL_HMAC_SECRET":        {},
		"SMTP_PASSWORD":            {},
		"REPORT_PASSWORD":          {},
		"NACOS_PASSWORD":           {},
		"SECRETS_SYSTEM":           {},
		"BLADE_MIGRATION_DSN":      {},
		"BLADE_RPC_BOOTSTRAP_SEED": {},
		"BLADE_ADMIN_PASSWORD":     {},
		"REDISCLI_AUTH":            {},
		"DSN":                      {},
	}

	sqlFilenamePattern    = regexp.MustCompile(`^(\d{6})_[a-z0-9_]+\.up\.sql$`)
	sqlCreateTablePattern = regexp.MustCompile(`(?i)\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-zA-Z0-9_."]+)`)
	sqlForbiddenPatterns  = []struct {
		name    string
		pattern *regexp.Regexp
	}{
		{name: "FOREIGN KEY 约束", pattern: regexp.MustCompile(`(?i)\bFOREIGN\s+KEY\b`)},
		{name: "REFERENCES 外键引用", pattern: regexp.MustCompile(`(?i)\bREFERENCES\s+[a-zA-Z_"` + "`" + `]`)},
		{name: "CREATE TRIGGER 触发器", pattern: regexp.MustCompile(`(?i)\bCREATE\s+(?:OR\s+REPLACE\s+)?TRIGGER\b`)},
		{name: "GENERATED ALWAYS 衍生生成列", pattern: regexp.MustCompile(`(?i)\bGENERATED\s+ALWAYS\b`)},
		{name: "CHECK 约束", pattern: regexp.MustCompile(`(?i)\bCHECK\s*\(`)},
	}

	bakeTargetPattern    = regexp.MustCompile(`(?m)^\s*target\s+"([a-z0-9-]+)"\s*\{`)
	bakeGroupAllPattern  = regexp.MustCompile(`(?s)group\s+"all"\s*\{.*?targets\s*=\s*\[(.*?)\]`)
	quotedIdentPattern   = regexp.MustCompile(`"([a-z0-9-]+)"`)
	goWorkUseLinePattern = regexp.MustCompile(`(?m)^\s*(?:use\s+)?(\./services/[a-z0-9-]+)\s*$`)
)

// Main 作为 CLI 入口执行扫描并在发现违规时以非零退出码结束。
func Main() {
	if err := Run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Run 解析命令行参数并执行全仓架构红线扫描。
func Run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("check-arch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	root := "."
	fs.StringVar(&root, "root", ".", "仓库根目录路径")
	if err := fs.Parse(args); err != nil {
		return err
	}

	report, err := Scan(root)
	if err != nil {
		return err
	}
	if len(report.Violations) > 0 {
		for _, v := range report.Violations {
			fmt.Fprintln(stderr, v.String())
		}
		return fmt.Errorf("架构与部署静态门禁失败：发现 %d 处违规（共扫描 %d 个文件）", len(report.Violations), report.ScannedFiles)
	}
	fmt.Fprintf(stdout, "架构与部署静态门禁校验通过（%d 个微服务，共扫描 %d 个文件，0 处违规）\n", len(report.Services), report.ScannedFiles)
	return nil
}

// Scan 扫描指定仓库根目录并执行全部 6 项架构与部署静态规则检查。
func Scan(root string) (Report, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return Report{}, fmt.Errorf("解析根目录失败: %w", err)
	}

	var report Report

	if err := checkGoRules(absRoot, &report); err != nil {
		return Report{}, err
	}
	if err := checkServiceRegistrySync(absRoot, &report); err != nil {
		return Report{}, err
	}
	if err := checkSQLMigrations(absRoot, &report); err != nil {
		return Report{}, err
	}
	if err := checkProdCompose(absRoot, &report); err != nil {
		return Report{}, err
	}

	slices.SortFunc(report.Violations, func(a, b Violation) int {
		if a.Rule != b.Rule {
			return strings.Compare(a.Rule, b.Rule)
		}
		if a.File != b.File {
			return strings.Compare(a.File, b.File)
		}
		if a.Line != b.Line {
			return a.Line - b.Line
		}
		return strings.Compare(a.Message, b.Message)
	})
	return report, nil
}

func checkGoRules(root string, report *Report) error {
	fset := token.NewFileSet()
	scanDirs := []string{"api", "pkg", "services"}
	for _, top := range scanDirs {
		topDir := filepath.Join(root, top)
		if _, err := os.Stat(topDir); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return err
		}

		err := filepath.WalkDir(topDir, func(path string, d os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			relPath, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			slashRel := filepath.ToSlash(relPath)

			if d.IsDir() {
				base := d.Name()
				if base == ".git" || base == "vendor" || base == "node_modules" || base == "testdata" {
					return filepath.SkipDir
				}
				if top == "services" && isServiceTestHelperPath(slashRel) {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}

			report.ScannedFiles++
			mode := parser.ImportsOnly
			checkAutoMigrate := top == "pkg" || top == "services"
			if checkAutoMigrate {
				mode = 0
			}
			fileAST, err := parser.ParseFile(fset, path, nil, mode)
			if err != nil {
				return fmt.Errorf("解析 Go 文件 %s 失败: %w", slashRel, err)
			}

			inspectImportDirection(fset, fileAST, slashRel, top, report)
			if checkAutoMigrate && slashRel != "pkg/migration/migration.go" {
				inspectRuntimeAutoMigrate(fset, fileAST, slashRel, report)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func isServiceTestHelperPath(slashRel string) bool {
	parts := strings.Split(slashRel, "/")
	if len(parts) < 3 {
		return false
	}
	for _, seg := range parts[2:] {
		if seg == "testkit" || seg == "test" {
			return true
		}
	}
	return false
}

func inspectImportDirection(fset *token.FileSet, fileAST *ast.File, slashRel, top string, report *Report) {
	currentSvc := ""
	if top == "services" {
		parts := strings.Split(slashRel, "/")
		if len(parts) >= 2 {
			currentSvc = parts[1]
		}
	}

	for _, imp := range fileAST.Imports {
		importPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		line := fset.Position(imp.Pos()).Line

		switch top {
		case "pkg", "api":
			if importPath == "github.com/go-blade/services" || strings.HasPrefix(importPath, serviceImportPrefix) {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleDepDirection,
					File:    slashRel,
					Line:    line,
					Message: fmt.Sprintf("%s 层禁止依赖业务服务包 %q", top, importPath),
				})
			}
		case "services":
			if strings.HasPrefix(importPath, serviceImportPrefix) {
				rest := strings.TrimPrefix(importPath, serviceImportPrefix)
				targetSvc := strings.SplitN(rest, "/", 2)[0]
				if targetSvc != "" && targetSvc != currentSvc {
					report.Violations = append(report.Violations, Violation{
						Rule:    ruleDepDirection,
						File:    slashRel,
						Line:    line,
						Message: fmt.Sprintf("服务 %s 禁止跨服务直引 %q（必须经 api 契约层 RPC 通信）", currentSvc, importPath),
					})
				}
			}
		}
	}
}

func inspectRuntimeAutoMigrate(fset *token.FileSet, fileAST *ast.File, slashRel string, report *Report) {
	ast.Inspect(fileAST, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if sel.Sel != nil && sel.Sel.Name == "AutoMigrate" {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleNoRuntimeAutoMigrate,
				File:    slashRel,
				Line:    fset.Position(sel.Sel.Pos()).Line,
				Message: "运行期代码中禁止调用 GORM AutoMigrate（Schema 变更必须收敛于增量 SQL 迁移脚本）",
			})
		}
		return true
	})
}

func checkServiceRegistrySync(root string, report *Report) error {
	servicesDir := filepath.Join(root, "services")
	entries, err := os.ReadDir(servicesDir)
	if err != nil {
		return fmt.Errorf("读取 services 目录失败: %w", err)
	}

	var services []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		svc := entry.Name()
		goModPath := filepath.Join(servicesDir, svc, "go.mod")
		if _, err := os.Stat(goModPath); err == nil {
			services = append(services, svc)
			entryMain := filepath.Join(servicesDir, svc, "cmd", "api", "main.go")
			if _, err := os.Stat(entryMain); err != nil {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleServiceRegistrySync,
					File:    filepath.ToSlash(filepath.Join("services", svc)),
					Message: "微服务目录缺少标准入口文件 cmd/api/main.go",
				})
			}
		}
	}
	slices.Sort(services)
	report.Services = services

	if err := checkGoWorkSync(root, services, report); err != nil {
		return err
	}
	if err := checkDockerBakeSync(root, services, report); err != nil {
		return err
	}
	if err := checkPowershellCheckSync(root, services, report); err != nil {
		return err
	}
	if err := checkShellCheckSync(root, services, report); err != nil {
		return err
	}
	if err := checkCIWorkflowSync(root, services, report); err != nil {
		return err
	}
	checkNacosTemplateStructure(root, services, report)
	return nil
}

func checkGoWorkSync(root string, services []string, report *Report) error {
	const rel = "go.work"
	data, err := readTrackedFile(root, rel, report)
	if err != nil {
		return err
	}
	present := make(map[string]struct{})
	for _, m := range goWorkUseLinePattern.FindAllStringSubmatch(data, -1) {
		svc := strings.TrimPrefix(m[1], "./services/")
		present[svc] = struct{}{}
	}
	svcSet := toSet(services)
	for _, svc := range services {
		if _, ok := present[svc]; !ok {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("go.work 缺少模块 ./services/%s", svc),
			})
		}
	}
	for svc := range present {
		if _, ok := svcSet[svc]; !ok {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("go.work 注册了不存在的微服务模块 ./services/%s", svc),
			})
		}
	}
	return nil
}

func checkDockerBakeSync(root string, services []string, report *Report) error {
	const rel = "docker-bake.hcl"
	data, err := readTrackedFile(root, rel, report)
	if err != nil {
		return err
	}
	targets := make(map[string]struct{})
	for _, m := range bakeTargetPattern.FindAllStringSubmatch(data, -1) {
		targets[m[1]] = struct{}{}
	}
	groupTargets := make(map[string]struct{})
	if gm := bakeGroupAllPattern.FindStringSubmatch(data); len(gm) == 2 {
		for _, qm := range quotedIdentPattern.FindAllStringSubmatch(gm[1], -1) {
			groupTargets[qm[1]] = struct{}{}
		}
	} else {
		report.Violations = append(report.Violations, Violation{
			Rule:    ruleServiceRegistrySync,
			File:    rel,
			Message: `未找到 group "all" targets 列表`,
		})
	}

	for _, svc := range services {
		if _, ok := targets[svc]; !ok {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf(`docker-bake.hcl 缺少 target %q 构建定义`, svc),
			})
		}
		if _, ok := groupTargets[svc]; !ok {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf(`docker-bake.hcl 的 group "all" 缺少目标 %q`, svc),
			})
		}
	}
	return nil
}

func checkPowershellCheckSync(root string, services []string, report *Report) error {
	const rel = "scripts/check.ps1"
	data, err := readTrackedFile(root, rel, report)
	if err != nil {
		return err
	}
	for _, svc := range services {
		modPath := fmt.Sprintf(`"services/%s"`, svc)
		if !strings.Contains(data, modPath) {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("scripts/check.ps1 的 $AllModules 缺少服务路径 %s", modPath),
			})
		}
	}
	return nil
}

func checkShellCheckSync(root string, services []string, report *Report) error {
	const rel = "scripts/check.sh"
	data, err := readTrackedFile(root, rel, report)
	if err != nil {
		return err
	}
	for _, svc := range services {
		pairToken := fmt.Sprintf(`"%s:services/%s"`, svc, svc)
		runToken := fmt.Sprintf(`run_module "%s" "services/%s"`, svc, svc)
		targetToken := fmt.Sprintf("|services/%s", svc)
		if !strings.Contains(data, pairToken) {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("scripts/check.sh 的 GOFMT_PATHS 缺少条目 %s", pairToken),
			})
		}
		if !strings.Contains(data, runToken) {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("scripts/check.sh 缺少测试调用 %s", runToken),
			})
		}
		if !strings.Contains(data, targetToken) {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("scripts/check.sh 的 TARGET 白名单缺少 services/%s", svc),
			})
		}
	}
	return nil
}

func checkCIWorkflowSync(root string, services []string, report *Report) error {
	const rel = ".github/workflows/ci.yml"
	data, err := readTrackedFile(root, rel, report)
	if err != nil {
		return err
	}
	for _, svc := range services {
		goSumPath := fmt.Sprintf("services/%s/go.sum", svc)
		loopEntry := fmt.Sprintf("services/%s", svc)
		if !strings.Contains(data, goSumPath) {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("ci.yml cache-dependency-path 缺少 %s", goSumPath),
			})
		}
		if !strings.Contains(data, loopEntry+" ") && !strings.Contains(data, loopEntry+";") {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("ci.yml verify standalone module integrity 循环缺少 %s", loopEntry),
			})
		}
	}
	return nil
}

func checkNacosTemplateStructure(root string, services []string, report *Report) {
	nacosRoot := filepath.Join(root, "deploy", "nacos")

	// 1. 禁止旧平行环境目录回流。
	for _, legacyEnv := range []string{"dev", "compose", "prod"} {
		rel := "deploy/nacos/" + legacyEnv
		if _, err := os.Stat(filepath.Join(nacosRoot, legacyEnv)); err == nil {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("禁止旧 Nacos 平行环境目录 %s 回流（必须统一收敛至 base/ + overlays/ 结构）", rel),
			})
		}
	}

	// 2. 基线模板齐全校验：base/blade-common.yaml 与每个 go.work 服务对应的 base/<svc>-api.yaml。
	baseCommonRel := "deploy/nacos/base/blade-common.yaml"
	if info, err := os.Stat(filepath.Join(root, filepath.FromSlash(baseCommonRel))); err != nil || info.IsDir() {
		report.Violations = append(report.Violations, Violation{
			Rule:    ruleServiceRegistrySync,
			File:    baseCommonRel,
			Message: "缺少必需的 Nacos 基线公共配置模板 " + baseCommonRel,
		})
	}
	for _, svc := range services {
		rel := fmt.Sprintf("deploy/nacos/base/%s-api.yaml", svc)
		full := filepath.Join(root, filepath.FromSlash(rel))
		if info, err := os.Stat(full); err != nil || info.IsDir() {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    rel,
				Message: fmt.Sprintf("微服务 %s 缺少 Nacos 基线配置模板 %s", svc, rel),
			})
		}
	}

	// 3. 扫描 base/ 与 overlays/ 全部源 YAML（累计 ScannedFiles 并执行零密钥检查）。
	for _, sub := range []string{"base", "overlays"} {
		subDir := filepath.Join(nacosRoot, sub)
		scanNacosTemplateDir(root, sub, subDir, report, os.Stat, filepath.WalkDir, os.ReadFile)
	}

	// 4. 三环境合成校验并对全部合成结果执行零密钥检查。
	for _, target := range []struct {
		env     string
		profile string
	}{
		{env: "dev", profile: "dev"},
		{env: "compose", profile: "dev"},
		{env: "prod", profile: "prod"},
	} {
		rendered, err := pkgconfig.RenderNacosTemplates(nacosRoot, target.env, target.profile)
		if err != nil {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleServiceRegistrySync,
				File:    "deploy/nacos/overlays/" + target.env,
				Message: fmt.Sprintf("Nacos %s/%s 模板合成校验失败: %v", target.env, target.profile, err),
			})
			continue
		}
		for _, item := range rendered {
			secretKeys, scanErr := pkgconfig.FindForbiddenNacosSecretKeys(item.Content)
			renderedRel := fmt.Sprintf("deploy/nacos/rendered/%s/%s", target.env, item.DataID)
			if scanErr != nil {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleNacosZeroSecret,
					File:    renderedRel,
					Message: fmt.Sprintf("合成配置 DataID %s 零密钥检查解析失败: %v", item.DataID, scanErr),
				})
				continue
			}
			if len(secretKeys) > 0 {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleNacosZeroSecret,
					File:    renderedRel,
					Message: fmt.Sprintf("合成配置 DataID %s 命中零密钥红线，禁止包含非空敏感键: %s", item.DataID, strings.Join(secretKeys, ", ")),
				})
			}
		}
	}
}

func nacosDisplayPath(root, path string) string {
	if relPath, err := filepath.Rel(root, path); err == nil {
		return filepath.ToSlash(relPath)
	}
	return filepath.ToSlash(path)
}

func scanNacosTemplateDir(
	root, sub, subDir string,
	report *Report,
	statFn func(string) (os.FileInfo, error),
	walkFn func(string, fs.WalkDirFunc) error,
	readFileFn func(string) ([]byte, error),
) {
	subRel := "deploy/nacos/" + sub
	if _, err := statFn(subDir); err != nil {
		if os.IsNotExist(err) {
			return
		}
		report.Violations = append(report.Violations, Violation{
			Rule:    ruleNacosZeroSecret,
			File:    subRel,
			Message: fmt.Sprintf("无法访问 Nacos 配置模板目录 %s，无法执行零密钥检查: %v", subRel, err),
		})
		return
	}
	if err := walkFn(subDir, func(path string, d os.DirEntry, walkErr error) error {
		slashRel := nacosDisplayPath(root, path)
		if walkErr != nil {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleNacosZeroSecret,
				File:    slashRel,
				Message: fmt.Sprintf("遍历 Nacos 配置模板路径失败，无法执行零密钥检查: %v", walkErr),
			})
			return nil
		}
		if d.IsDir() {
			return nil
		}
		ext := strings.ToLower(filepath.Ext(d.Name()))
		if ext != ".yaml" && ext != ".yml" {
			return nil
		}
		report.ScannedFiles++
		raw, err := readFileFn(path)
		if err != nil {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleNacosZeroSecret,
				File:    slashRel,
				Message: "读取 Nacos 配置模板失败，无法执行零密钥检查",
			})
			return nil
		}
		secretKeys, err := pkgconfig.FindForbiddenNacosSecretKeys(string(raw))
		if err != nil {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleNacosZeroSecret,
				File:    slashRel,
				Message: fmt.Sprintf("Nacos 模板零密钥检查解析失败: %v", err),
			})
			return nil
		}
		if len(secretKeys) > 0 {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleNacosZeroSecret,
				File:    slashRel,
				Message: fmt.Sprintf("Nacos 源模板命中零密钥红线，禁止包含非空敏感键: %s", strings.Join(secretKeys, ", ")),
			})
		}
		return nil
	}); err != nil {
		report.Violations = append(report.Violations, Violation{
			Rule:    ruleNacosZeroSecret,
			File:    subRel,
			Message: fmt.Sprintf("遍历 Nacos 配置模板目录 %s 异常终止，无法完成零密钥检查: %v", subRel, err),
		})
	}
}

func readTrackedFile(root, rel string, report *Report) (string, error) {
	full := filepath.Join(root, filepath.FromSlash(rel))
	raw, err := os.ReadFile(full)
	if err != nil {
		return "", fmt.Errorf("读取 %s 失败: %w", rel, err)
	}
	report.ScannedFiles++
	return string(raw), nil
}

func checkSQLMigrations(root string, report *Report) error {
	migDir := filepath.Join(root, "deploy", "sql", "postgresql", "migrations")
	entries, err := os.ReadDir(migDir)
	if err != nil {
		return fmt.Errorf("读取迁移目录 deploy/sql/postgresql/migrations 失败: %w", err)
	}

	type migFile struct {
		version int
		name    string
		full    string
		rel     string
	}

	var upFiles []migFile
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".up.sql") {
			continue
		}
		rel := "deploy/sql/postgresql/migrations/" + name
		m := sqlFilenamePattern.FindStringSubmatch(name)
		if len(m) != 2 {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleSQLMigrationRedline,
				File:    rel,
				Message: "增量迁移文件名必须匹配 ^(\\d{6})_[a-z0-9_]+\\.up\\.sql$",
			})
			continue
		}
		ver, err := strconv.Atoi(m[1])
		if err != nil {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleSQLMigrationRedline,
				File:    rel,
				Message: fmt.Sprintf("无效的迁移版本号 %q", m[1]),
			})
			continue
		}
		upFiles = append(upFiles, migFile{
			version: ver,
			name:    name,
			full:    filepath.Join(migDir, name),
			rel:     rel,
		})
	}

	slices.SortFunc(upFiles, func(a, b migFile) int {
		if a.version != b.version {
			return a.version - b.version
		}
		return strings.Compare(a.name, b.name)
	})

	expectedVer := 1
	seenVersions := make(map[int]string)
	for _, mf := range upFiles {
		report.ScannedFiles++
		if prev, exists := seenVersions[mf.version]; exists {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleSQLMigrationRedline,
				File:    mf.rel,
				Message: fmt.Sprintf("迁移版本号 %06d 与 %s 重复", mf.version, prev),
			})
		} else {
			seenVersions[mf.version] = mf.name
			if mf.version != expectedVer {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleSQLMigrationRedline,
					File:    mf.rel,
					Message: fmt.Sprintf("迁移版本号不连续：期望 %06d，实际为 %06d", expectedVer, mf.version),
				})
				expectedVer = mf.version
			}
			expectedVer++
		}

		if mf.version < minEnforcedSQLVer {
			continue
		}
		raw, err := os.ReadFile(mf.full)
		if err != nil {
			return fmt.Errorf("读取 %s 失败: %w", mf.rel, err)
		}
		cleaned := stripSQLCommentsAndStrings(string(raw))
		inspectSQLContent(cleaned, mf.rel, report)
	}
	return nil
}

func inspectSQLContent(cleanedSQL, rel string, report *Report) {
	lines := strings.Split(cleanedSQL, "\n")
	for idx, line := range lines {
		lineNo := idx + 1
		for _, forbidden := range sqlForbiddenPatterns {
			if forbidden.pattern.MatchString(line) {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleSQLMigrationRedline,
					File:    rel,
					Line:    lineNo,
					Message: fmt.Sprintf("SQL 架构红线禁止新增 %s", forbidden.name),
				})
			}
		}
		for _, m := range sqlCreateTablePattern.FindAllStringSubmatch(line, -1) {
			rawIdent := m[1]
			schemaName, tableName := splitSQLTableIdentifier(rawIdent)
			if schemaName != "" && schemaName != "public" {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleSQLMigrationRedline,
					File:    rel,
					Line:    lineNo,
					Message: fmt.Sprintf("业务迁移表 %q 仅允许位于 public schema（River 队列由独立迁移管理）", rawIdent),
				})
				continue
			}
			if !strings.HasPrefix(tableName, "blade_") {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleSQLMigrationRedline,
					File:    rel,
					Line:    lineNo,
					Message: fmt.Sprintf("新建数据表 %q 必须使用 blade_ 前缀", tableName),
				})
			}
		}
	}
}

func splitSQLTableIdentifier(raw string) (string, string) {
	clean := strings.ReplaceAll(raw, `"`, "")
	clean = strings.ToLower(strings.TrimSpace(clean))
	if idx := strings.LastIndex(clean, "."); idx >= 0 {
		return clean[:idx], clean[idx+1:]
	}
	return "", clean
}

// stripSQLCommentsAndStrings 剔除 SQL 中的单行注释、块注释与单引号字面量，
// 同时保留换行符以保持行号定位准确。
func stripSQLCommentsAndStrings(src string) string {
	var b strings.Builder
	b.Grow(len(src))
	n := len(src)
	i := 0
	for i < n {
		// 单行注释 -- ...
		if i+1 < n && src[i] == '-' && src[i+1] == '-' {
			i += 2
			for i < n && src[i] != '\n' {
				i++
			}
			continue
		}
		// 块注释 /* ... */
		if i+1 < n && src[i] == '/' && src[i+1] == '*' {
			i += 2
			for i < n {
				if i+1 < n && src[i] == '*' && src[i+1] == '/' {
					i += 2
					break
				}
				if src[i] == '\n' {
					b.WriteByte('\n')
				}
				i++
			}
			continue
		}
		// 单引号字符串 '...'（支持 '' 转义）
		if src[i] == '\'' {
			b.WriteByte(' ')
			i++
			for i < n {
				if src[i] == '\'' {
					if i+1 < n && src[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				if src[i] == '\n' {
					b.WriteByte('\n')
				}
				i++
			}
			continue
		}
		b.WriteByte(src[i])
		i++
	}
	return b.String()
}

func checkProdCompose(root string, report *Report) error {
	composeFiles := []struct {
		rel   string
		isApp bool
	}{
		{rel: "deploy/docker-compose/prod/docker-compose.infra.yml", isApp: false},
		{rel: "deploy/docker-compose/prod/docker-compose.app.yml", isApp: true},
	}

	for _, cf := range composeFiles {
		raw, err := readTrackedFile(root, cf.rel, report)
		if err != nil {
			return err
		}
		var doc yaml.Node
		if err := yaml.Unmarshal([]byte(raw), &doc); err != nil {
			return fmt.Errorf("解析 %s 失败: %w", cf.rel, err)
		}
		if len(doc.Content) == 0 {
			continue
		}
		rootMap := doc.Content[0]
		if err := resolveYAMLMerges(rootMap, 0); err != nil {
			return fmt.Errorf("展开 %s YAML 锚点合并失败: %w", cf.rel, err)
		}

		servicesNode := findMappingValue(rootMap, "services")
		if servicesNode == nil || servicesNode.Kind != yaml.MappingNode {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleProdComposeRedline,
				File:    cf.rel,
				Message: "Compose 文件缺少 services 映射节点",
			})
			continue
		}

		for i := 0; i+1 < len(servicesNode.Content); i += 2 {
			svcName := servicesNode.Content[i].Value
			svcNode := servicesNode.Content[i+1]
			if svcNode.Kind != yaml.MappingNode {
				continue
			}
			checkComposeService(cf.rel, cf.isApp, svcName, svcNode, report)
		}
	}
	return nil
}

func checkComposeService(rel string, isApp bool, svcName string, svcNode *yaml.Node, report *Report) {
	if imageNode := findMappingValue(svcNode, "image"); imageNode != nil && imageNode.Kind == yaml.ScalarNode {
		img := strings.TrimSpace(imageNode.Value)
		if !hasPinnedImageTag(img) {
			report.Violations = append(report.Violations, Violation{
				Rule:    ruleProdComposeRedline,
				File:    rel,
				Line:    imageNode.Line,
				Message: fmt.Sprintf("服务 %s 镜像 %q 必须固定明确版本标签，禁止使用 :latest 或省略标签", svcName, img),
			})
		}
	}

	if portsNode := findMappingValue(svcNode, "ports"); portsNode != nil && portsNode.Kind == yaml.SequenceNode && svcName != "ingress" {
		for _, pNode := range portsNode.Content {
			spec := extractPortSpec(pNode)
			if spec == "" {
				continue
			}
			if !isLoopbackPublishedPort(spec) {
				report.Violations = append(report.Violations, Violation{
					Rule:    ruleProdComposeRedline,
					File:    rel,
					Line:    pNode.Line,
					Message: fmt.Sprintf("非 ingress 服务 %s 暴露端口 %q 必须显式绑定回环地址（127.0.0.1: 或 [::1]:）", svcName, spec),
				})
			}
		}
	}

	if envNode := findMappingValue(svcNode, "environment"); envNode != nil {
		for _, kv := range extractEnvEntries(envNode) {
			if isApp && strings.HasPrefix(svcName, "service-") {
				if _, forbidden := nonSecretTopologyForbiddenEnvVars[kv.key]; forbidden {
					report.Violations = append(report.Violations, Violation{
						Rule:    ruleProdComposeRedline,
						File:    rel,
						Line:    kv.line,
						Message: fmt.Sprintf("服务 %s 禁止注入非敏感 Nacos 拓扑开关环境变量 %s（应统一由 Nacos 托管）", svcName, kv.key),
					})
				}
				if _, forbidden := oneTimeBootstrapForbiddenEnvVars[kv.key]; forbidden {
					report.Violations = append(report.Violations, Violation{
						Rule:    ruleProdComposeRedline,
						File:    rel,
						Line:    kv.line,
						Message: fmt.Sprintf("业务服务 %s 禁止注入一次性超管初始化凭据 %s（仅允许一次性 ops 容器 seed-prod 通过环境变量注入）", svcName, kv.key),
					})
				}
			}
			if _, sensitive := sensitiveEnvVars[kv.key]; sensitive && kv.hasValue {
				if isHardcodedSensitiveValue(kv.val) {
					report.Violations = append(report.Violations, Violation{
						Rule:    ruleProdComposeRedline,
						File:    rel,
						Line:    kv.line,
						Message: fmt.Sprintf("服务 %s 敏感环境变量 %s 禁止写死明文字面量，必须使用 ${VAR:?...} / ${VAR:-...} 环境变量注入", svcName, kv.key),
					})
				}
			}
		}
	}
}

func hasPinnedImageTag(img string) bool {
	if img == "" {
		return false
	}
	if strings.Contains(img, "@sha256:") {
		return true
	}
	lastSlash := strings.LastIndex(img, "/")
	tail := img
	if lastSlash >= 0 {
		tail = img[lastSlash+1:]
	}
	colonIdx := strings.LastIndex(tail, ":")
	if colonIdx < 0 {
		return false
	}
	tag := strings.TrimSpace(tail[colonIdx+1:])
	if tag == "" || strings.EqualFold(tag, "latest") {
		return false
	}
	return true
}

func extractPortSpec(node *yaml.Node) string {
	switch node.Kind {
	case yaml.ScalarNode:
		return strings.TrimSpace(node.Value)
	case yaml.MappingNode:
		hostIP := ""
		if n := findMappingValue(node, "host_ip"); n != nil {
			hostIP = strings.TrimSpace(n.Value)
		}
		published := ""
		if n := findMappingValue(node, "published"); n != nil {
			published = strings.TrimSpace(n.Value)
		}
		target := ""
		if n := findMappingValue(node, "target"); n != nil {
			target = strings.TrimSpace(n.Value)
		}
		if hostIP != "" {
			return hostIP + ":" + published + ":" + target
		}
		if published != "" {
			return published + ":" + target
		}
		return target
	default:
		return ""
	}
}

func isLoopbackPublishedPort(spec string) bool {
	return strings.HasPrefix(spec, "127.0.0.1:") || strings.HasPrefix(spec, "[::1]:")
}

type envEntry struct {
	key      string
	val      string
	hasValue bool
	line     int
}

func extractEnvEntries(node *yaml.Node) []envEntry {
	var out []envEntry
	switch node.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			k := strings.TrimSpace(node.Content[i].Value)
			vNode := node.Content[i+1]
			hasVal := vNode.Tag != "!!null"
			out = append(out, envEntry{
				key:      k,
				val:      strings.TrimSpace(vNode.Value),
				hasValue: hasVal,
				line:     node.Content[i].Line,
			})
		}
	case yaml.SequenceNode:
		for _, item := range node.Content {
			if item.Kind != yaml.ScalarNode {
				continue
			}
			raw := strings.TrimSpace(item.Value)
			if k, v, found := strings.Cut(raw, "="); found {
				out = append(out, envEntry{
					key:      strings.TrimSpace(k),
					val:      strings.TrimSpace(v),
					hasValue: true,
					line:     item.Line,
				})
			} else if raw != "" {
				out = append(out, envEntry{
					key:      raw,
					hasValue: false,
					line:     item.Line,
				})
			}
		}
	}
	return out
}

func isHardcodedSensitiveValue(val string) bool {
	if val == "" {
		return false
	}
	return !strings.Contains(val, "${")
}

func findMappingValue(mapping *yaml.Node, key string) *yaml.Node {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}

// resolveYAMLMerges 递归解析 AliasNode 与 `<<` 锚点合并键（显式字段优先覆盖锚点字段）。
func resolveYAMLMerges(node *yaml.Node, depth int) error {
	if node == nil {
		return nil
	}
	if depth > 32 {
		return fmt.Errorf("YAML 锚点递归深度超限")
	}

	for idx, child := range node.Content {
		if child.Kind == yaml.AliasNode && child.Alias != nil {
			cloned := cloneYAMLNode(child.Alias)
			node.Content[idx] = cloned
		}
		if err := resolveYAMLMerges(node.Content[idx], depth+1); err != nil {
			return err
		}
	}

	if node.Kind != yaml.MappingNode {
		return nil
	}

	var explicitKeys = make(map[string]struct{})
	var mergedPairs []*yaml.Node
	var normalPairs []*yaml.Node

	for i := 0; i+1 < len(node.Content); i += 2 {
		kNode := node.Content[i]
		vNode := node.Content[i+1]
		if kNode.Value != "<<" {
			explicitKeys[kNode.Value] = struct{}{}
			normalPairs = append(normalPairs, kNode, vNode)
		}
	}

	for i := 0; i+1 < len(node.Content); i += 2 {
		kNode := node.Content[i]
		vNode := node.Content[i+1]
		if kNode.Value != "<<" {
			continue
		}
		var sources []*yaml.Node
		switch vNode.Kind {
		case yaml.MappingNode:
			sources = append(sources, vNode)
		case yaml.SequenceNode:
			for _, item := range vNode.Content {
				if item.Kind == yaml.MappingNode {
					sources = append(sources, item)
				}
			}
		}
		for _, src := range sources {
			for j := 0; j+1 < len(src.Content); j += 2 {
				mk := src.Content[j]
				mv := src.Content[j+1]
				if _, exists := explicitKeys[mk.Value]; exists {
					continue
				}
				explicitKeys[mk.Value] = struct{}{}
				mergedPairs = append(mergedPairs, cloneYAMLNode(mk), cloneYAMLNode(mv))
			}
		}
	}

	if len(mergedPairs) > 0 || len(normalPairs) != len(node.Content) {
		node.Content = append(mergedPairs, normalPairs...)
	}
	return nil
}

func cloneYAMLNode(src *yaml.Node) *yaml.Node {
	if src == nil {
		return nil
	}
	dup := *src
	if src.Alias != nil {
		dup.Alias = src.Alias
	}
	if len(src.Content) > 0 {
		dup.Content = make([]*yaml.Node, len(src.Content))
		for i, c := range src.Content {
			dup.Content[i] = cloneYAMLNode(c)
		}
	}
	return &dup
}

func toSet(items []string) map[string]struct{} {
	s := make(map[string]struct{}, len(items))
	for _, it := range items {
		s[it] = struct{}{}
	}
	return s
}
