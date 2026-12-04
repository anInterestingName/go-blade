// Package main 导出指定买家的已结算 VPN 成交记录。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"strings"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
)

func main() {
	tid := flag.String("tenant", "", "经营租户")
	buyer := flag.String("buyer", "", "买家雪花 ID")
	wake := flag.String("wake", "", "提前回查指定履约 ID")
	flag.Parse()
	buyerID := fulfillment.ParseID(*buyer)
	dsn := os.Getenv("BLADE_COMMERCE_RENEWAL_DSN")
	if dsn == "" || strings.TrimSpace(*tid) != *tid || len(*tid) == 0 || len(*tid) > 12 || buyerID == 0 {
		log.Fatal("需要指定 BLADE_COMMERCE_RENEWAL_DSN、-tenant 和 -buyer")
	}
	disabled := false
	db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn,
		EnableTenant: &disabled, EnableAudit: &disabled, LogLevel: "silent"})
	if err != nil {
		log.Fatal("商城数据库连接失败")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if *wake != "" {
		id := fulfillment.ParseID(*wake)
		if id == 0 || servicefulfillment.WakeVPNPurchasePoll(ctx, db, *tid, buyerID, id) != nil {
			log.Fatal("无法提前回查履约任务")
		}
		return
	}
	rows, err := servicefulfillment.SettledVPNPurchases(ctx, db, *tid, buyerID)
	if err != nil || json.NewEncoder(os.Stdout).Encode(rows) != nil {
		log.Fatal("无法导出商城成交凭据")
	}
}
