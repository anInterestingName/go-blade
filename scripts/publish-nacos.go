//go:build ignore

// Package main 将仓库中的服务配置补发到引导文件指定的 Nacos 命名空间。
package main

import "github.com/go-blade/scripts/internal/publishnacos"

func main() {
	publishnacos.Main()
}
