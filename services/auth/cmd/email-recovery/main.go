// Package main 提供部署负责人线下核验后执行的限时邮箱恢复工具。
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/svc"
)

func main() {
	file := flag.String("f", "etc/auth.yaml", "服务端配置文件，凭据从安全环境注入")
	mode := flag.String("config-mode", "local", "配置来源：nacos 或 local")
	tenantID := flag.String("tenant", "", "已人工核验的租户编号")
	userID := flag.Int64("user", 0, "已人工核验的用户标识")
	reference := flag.String("reference", "", "身份核验工单号，不填写秘密或个人证件内容")
	flag.Parse()
	if *tenantID == "" || len(*tenantID) > 12 || *userID <= 0 || *reference == "" {
		fmt.Fprintln(os.Stderr, "必须提供 tenant、user、reference")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(tenant.WithTenant(context.Background(), *tenantID), 30*time.Second)
	defer cancel()
	var c config.Config
	if pkgconfig.LoadServiceFromFile(ctx, *file, *mode, "auth", &c) != nil {
		fmt.Fprintln(os.Stderr, "读取服务端配置失败")
		os.Exit(1)
	}
	db, err := database.InitGorm(c.DB)
	if err != nil {
		fmt.Fprintln(os.Stderr, "恢复数据源不可用")
		os.Exit(1)
	}
	sql, err := db.DB()
	if err != nil {
		os.Exit(1)
	}
	defer sql.Close()
	if _, err := snowflake.InitAutoNode(ctx, "auth-email-recovery"); err != nil {
		fmt.Fprintln(os.Stderr, "恢复主键初始化失败")
		os.Exit(1)
	}
	expires, err := logic.NewEmailLogic(&svc.ServiceContext{Config: c, DB: db}).RecoverEmailOffline(ctx, *userID, *reference)
	if err != nil {
		fmt.Fprintln(os.Stderr, "恢复授权失败，请检查用户状态及迁移")
		os.Exit(1)
	}
	fmt.Printf("已记录恢复审计；用户须在 %s 前以当前密码和图形验证码完成首次邮箱绑定。\n", time.Unix(expires, 0).UTC().Format(time.RFC3339))
}
