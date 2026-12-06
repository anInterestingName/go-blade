//go:build ignore

// Package main 合并跨模块覆盖率，以语句并集生成可审阅的覆盖率文件与报告。
package main

import "github.com/go-blade/scripts/internal/coverage"

func main() {
	coverage.Main()
}
