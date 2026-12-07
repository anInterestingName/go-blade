// Package checklogging 提供基于 Go AST 的全仓日志规范防回流静态门禁扫描器。
// 用于阻断非豁免生产代码直接导入或调用 go-zero/core/logx，以及在底座与服务业务代码中调用标准库 log.Print*/Fatal*/Panic* 或 fmt.Print*。
package checklogging

import (
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	// RuleNoLogx 表示禁止在非豁免生产代码中导入或调用 github.com/zeromicro/go-zero/core/logx。
	RuleNoLogx = "no-logx"
	// RuleNoStdlibLog 表示禁止在底座与服务业务代码中调用标准库 log.Print*/Fatal*/Panic*。
	RuleNoStdlibLog = "no-stdlib-log"
	// RuleNoFmtPrint 表示禁止在底座与服务业务代码中调用 fmt.Print/Printf/Println 或向 stdout/stderr 的 fmt.Fprint*。
	RuleNoFmtPrint = "no-fmt-print"

	logxImportPath = "github.com/zeromicro/go-zero/core/logx"
)

var (
	forbiddenStdlibLogFuncs = map[string]struct{}{
		"Print":   {},
		"Printf":  {},
		"Println": {},
		"Fatal":   {},
		"Fatalf":  {},
		"Fatalln": {},
		"Panic":   {},
		"Panicf":  {},
		"Panicln": {},
	}

	forbiddenFmtPrintFuncs = map[string]struct{}{
		"Print":   {},
		"Printf":  {},
		"Println": {},
	}

	fmtFprintFuncs = map[string]struct{}{
		"Fprint":   {},
		"Fprintf":  {},
		"Fprintln": {},
	}

	// offlineCLIDirs 明确登记允许使用标准库 log/fmt 输出终端提示的离线 CLI 目录（相对仓库根目录）。
	offlineCLIDirs = []string{
		"services/auth/cmd/email-recovery",
		"services/commerce/cmd/vpn-renewal-audit",
		"services/vpn/cmd/renewal-audit",
	}
)

// Violation 描述一条日志防回流静态门禁违规记录。
type Violation struct {
	// File 相对仓库根目录的正斜杠文件路径。
	File string
	// Line 违规代码所在行号（从 1 开始）。
	Line int
	// Rule 触发的规则标识。
	Rule string
	// Message 面向开发者的中文修复提示。
	Message string
}

// String 返回标准 `文件:行号: [规则] 说明` 格式的违规输出。
func (v Violation) String() string {
	return fmt.Sprintf("%s:%d: [%s] %s", v.File, v.Line, v.Rule, v.Message)
}

// Report 汇总单次日志规范门禁扫描的统计信息与全部违规列表。
type Report struct {
	// ScannedFiles 本次解析扫描的非测试 Go 源文件总数。
	ScannedFiles int
	// Violations 按文件、行号、规则稳定排序的违规列表。
	Violations []Violation
}

// Main 是日志规范防回流静态门禁 CLI 的主入口。
func Main() {
	if err := Run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Run 解析命令行参数、执行仓库扫描并将汇总或违规详情输出至对应流。
func Run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("check-logging", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	root := "."
	fs.StringVar(&root, "root", ".", "仓库根目录路径")
	if err := fs.Parse(args); err != nil {
		return err
	}

	report, err := CheckRepo(root)
	if err != nil {
		return err
	}
	if len(report.Violations) > 0 {
		for _, v := range report.Violations {
			fmt.Fprintln(stderr, v.String())
		}
		return fmt.Errorf("日志规范防回流门禁失败：发现 %d 处违规（共扫描 %d 个 Go 源文件）", len(report.Violations), report.ScannedFiles)
	}
	fmt.Fprintf(stdout, "日志规范防回流门禁校验通过（已扫描 %d 个 Go 源文件，0 处违规）\n", report.ScannedFiles)
	return nil
}

// CheckRepo 对指定仓库根目录下的 pkg/ 与 services/ 非测试 Go 源文件执行 AST 静态扫描。
func CheckRepo(root string) (Report, error) {
	if strings.TrimSpace(root) == "" {
		return Report{}, errors.New("仓库根目录不能为空")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return Report{}, fmt.Errorf("解析仓库根目录失败: %w", err)
	}

	var report Report
	scanRoots := []string{"pkg", "services"}
	for _, sub := range scanRoots {
		dirPath := filepath.Join(absRoot, sub)
		info, statErr := os.Stat(dirPath)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return Report{}, fmt.Errorf("访问扫描目录 %s 失败: %w", sub, statErr)
		}
		if !info.IsDir() {
			continue
		}

		walkErr := filepath.WalkDir(dirPath, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				name := d.Name()
				if name == ".git" || name == "vendor" || name == "node_modules" || name == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			name := d.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}

			relOS, relErr := filepath.Rel(absRoot, path)
			if relErr != nil {
				return relErr
			}
			rel := filepath.ToSlash(relOS)

			checkNoLogx := shouldCheckNoLogx(rel)
			checkBizPrint := shouldCheckBusinessPrint(rel)
			if !checkNoLogx && !checkBizPrint {
				return nil
			}

			report.ScannedFiles++
			violations, parseErr := inspectFile(path, rel, checkNoLogx, checkBizPrint)
			if parseErr != nil {
				return parseErr
			}
			report.Violations = append(report.Violations, violations...)
			return nil
		})
		if walkErr != nil {
			return Report{}, walkErr
		}
	}

	slices.SortFunc(report.Violations, func(a, b Violation) int {
		if a.File != b.File {
			return strings.Compare(a.File, b.File)
		}
		if a.Line != b.Line {
			return a.Line - b.Line
		}
		if a.Rule != b.Rule {
			return strings.Compare(a.Rule, b.Rule)
		}
		return strings.Compare(a.Message, b.Message)
	})
	return report, nil
}

func shouldCheckNoLogx(rel string) bool {
	if strings.HasPrefix(rel, "pkg/") {
		return !strings.HasPrefix(rel, "pkg/logger/")
	}
	return strings.HasPrefix(rel, "services/")
}

func shouldCheckBusinessPrint(rel string) bool {
	if strings.HasPrefix(rel, "pkg/") {
		return true
	}
	if !strings.HasPrefix(rel, "services/") {
		return false
	}
	if isOfflineCLI(rel) {
		return false
	}
	parts := strings.Split(rel, "/")
	if len(parts) < 3 {
		return false
	}
	// services/<svc>/internal/...
	if parts[2] == "internal" {
		return true
	}
	// services/<svc>/cmd/api/...
	if len(parts) >= 4 && parts[2] == "cmd" && parts[3] == "api" {
		return true
	}
	return false
}

func isOfflineCLI(rel string) bool {
	for _, dir := range offlineCLIDirs {
		if rel == dir || strings.HasPrefix(rel, dir+"/") {
			return true
		}
	}
	return false
}

func inspectFile(absPath, rel string, checkNoLogx, checkBizPrint bool) ([]Violation, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, absPath, nil, 0)
	if err != nil {
		return nil, fmt.Errorf("解析 Go 文件 %s 失败: %w", rel, err)
	}

	var violations []Violation

	logxAliases := make(map[string]struct{})
	logAliases := make(map[string]struct{})
	logDotImported := false
	fmtAliases := make(map[string]struct{})
	fmtDotImported := false
	osAliases := make(map[string]struct{})
	osDotImported := false

	for _, imp := range file.Imports {
		importPath, unquoteErr := strconv.Unquote(imp.Path.Value)
		if unquoteErr != nil {
			continue
		}
		localName := defaultImportName(importPath)
		if imp.Name != nil {
			localName = imp.Name.Name
		}

		switch importPath {
		case logxImportPath:
			if checkNoLogx {
				violations = append(violations, Violation{
					File:    rel,
					Line:    fset.Position(imp.Pos()).Line,
					Rule:    RuleNoLogx,
					Message: "禁止直接导入 github.com/zeromicro/go-zero/core/logx，请统一使用 pkg/logger",
				})
				if localName != "_" && localName != "." {
					logxAliases[localName] = struct{}{}
				}
			}
		case "log":
			if localName == "." {
				logDotImported = true
			} else if localName != "_" {
				logAliases[localName] = struct{}{}
			}
		case "fmt":
			if localName == "." {
				fmtDotImported = true
			} else if localName != "_" {
				fmtAliases[localName] = struct{}{}
			}
		case "os":
			if localName == "." {
				osDotImported = true
			} else if localName != "_" {
				osAliases[localName] = struct{}{}
			}
		}
	}

	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.SelectorExpr:
			if !checkNoLogx {
				return true
			}
			ident, ok := node.X.(*ast.Ident)
			if !ok {
				return true
			}
			if _, isAlias := logxAliases[ident.Name]; isAlias || (ident.Name == "logx" && ident.Obj == nil) {
				violations = append(violations, Violation{
					File:    rel,
					Line:    fset.Position(node.Pos()).Line,
					Rule:    RuleNoLogx,
					Message: fmt.Sprintf("禁止直接调用 %s.%s，请统一使用 pkg/logger", ident.Name, node.Sel.Name),
				})
			}
		case *ast.CallExpr:
			if !checkBizPrint {
				return true
			}
			checkCallForStdlibPrint(fset, rel, node, logAliases, logDotImported, fmtAliases, fmtDotImported, osAliases, osDotImported, &violations)
		}
		return true
	})

	return violations, nil
}

func checkCallForStdlibPrint(
	fset *token.FileSet,
	rel string,
	call *ast.CallExpr,
	logAliases map[string]struct{},
	logDotImported bool,
	fmtAliases map[string]struct{},
	fmtDotImported bool,
	osAliases map[string]struct{},
	osDotImported bool,
	violations *[]Violation,
) {
	switch fn := call.Fun.(type) {
	case *ast.SelectorExpr:
		pkgIdent, ok := fn.X.(*ast.Ident)
		if !ok {
			return
		}
		selName := fn.Sel.Name
		if _, isLog := logAliases[pkgIdent.Name]; isLog {
			if _, forbidden := forbiddenStdlibLogFuncs[selName]; forbidden {
				*violations = append(*violations, Violation{
					File:    rel,
					Line:    fset.Position(call.Pos()).Line,
					Rule:    RuleNoStdlibLog,
					Message: fmt.Sprintf("禁止在底座或服务端业务代码中调用标准库 %s.%s，请统一使用 pkg/logger", pkgIdent.Name, selName),
				})
			}
			return
		}
		if _, isFmt := fmtAliases[pkgIdent.Name]; isFmt {
			if _, forbidden := forbiddenFmtPrintFuncs[selName]; forbidden {
				*violations = append(*violations, Violation{
					File:    rel,
					Line:    fset.Position(call.Pos()).Line,
					Rule:    RuleNoFmtPrint,
					Message: fmt.Sprintf("禁止在底座或服务端业务代码中调用 %s.%s 输出控制台日志，请统一使用 pkg/logger", pkgIdent.Name, selName),
				})
				return
			}
			if _, isFprint := fmtFprintFuncs[selName]; isFprint && len(call.Args) > 0 && isStdStreamExpr(call.Args[0], osAliases, osDotImported) {
				*violations = append(*violations, Violation{
					File:    rel,
					Line:    fset.Position(call.Pos()).Line,
					Rule:    RuleNoFmtPrint,
					Message: fmt.Sprintf("禁止在底座或服务端业务代码中通过 %s.%s 向标准输出/错误流打印日志，请统一使用 pkg/logger", pkgIdent.Name, selName),
				})
			}
		}
	case *ast.Ident:
		if logDotImported {
			if _, forbidden := forbiddenStdlibLogFuncs[fn.Name]; forbidden {
				*violations = append(*violations, Violation{
					File:    rel,
					Line:    fset.Position(call.Pos()).Line,
					Rule:    RuleNoStdlibLog,
					Message: fmt.Sprintf("禁止在底座或服务端业务代码中调用标准库 log.%s，请统一使用 pkg/logger", fn.Name),
				})
				return
			}
		}
		if fmtDotImported {
			if _, forbidden := forbiddenFmtPrintFuncs[fn.Name]; forbidden {
				*violations = append(*violations, Violation{
					File:    rel,
					Line:    fset.Position(call.Pos()).Line,
					Rule:    RuleNoFmtPrint,
					Message: fmt.Sprintf("禁止在底座或服务端业务代码中调用 fmt.%s 输出控制台日志，请统一使用 pkg/logger", fn.Name),
				})
				return
			}
			if _, isFprint := fmtFprintFuncs[fn.Name]; isFprint && len(call.Args) > 0 && isStdStreamExpr(call.Args[0], osAliases, osDotImported) {
				*violations = append(*violations, Violation{
					File:    rel,
					Line:    fset.Position(call.Pos()).Line,
					Rule:    RuleNoFmtPrint,
					Message: fmt.Sprintf("禁止在底座或服务端业务代码中通过 fmt.%s 向标准输出/错误流打印日志，请统一使用 pkg/logger", fn.Name),
				})
			}
		}
	}
}

func isStdStreamExpr(expr ast.Expr, osAliases map[string]struct{}, osDotImported bool) bool {
	switch e := expr.(type) {
	case *ast.SelectorExpr:
		ident, ok := e.X.(*ast.Ident)
		if !ok {
			return false
		}
		if _, isOS := osAliases[ident.Name]; !isOS {
			return false
		}
		return e.Sel.Name == "Stdout" || e.Sel.Name == "Stderr"
	case *ast.Ident:
		if !osDotImported {
			return false
		}
		return e.Name == "Stdout" || e.Name == "Stderr"
	default:
		return false
	}
}

func defaultImportName(importPath string) string {
	idx := strings.LastIndex(importPath, "/")
	if idx < 0 {
		return importPath
	}
	return importPath[idx+1:]
}
