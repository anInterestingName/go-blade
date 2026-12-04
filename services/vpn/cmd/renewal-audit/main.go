// Package main 试跑或排入 VPN 存量预约转换。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/server"
)

func main() {
	tid := flag.String("tenant", "", "归属租户")
	buyer := flag.String("buyer", "", "买家雪花 ID")
	evidence := flag.String("evidence", "", "商城核对命令导出的 JSON 文件")
	apply := flag.Bool("apply", false, "补齐核验过的商品归属并排入首笔可转换预约")
	flag.Parse()
	buyerID := fulfillment.ParseID(*buyer)
	dsn := os.Getenv("BLADE_VPN_RENEWAL_DSN")
	if dsn == "" || strings.TrimSpace(*tid) != *tid || len(*tid) == 0 || len(*tid) > 12 || buyerID == 0 || *evidence == "" {
		log.Fatal("需要指定 BLADE_VPN_RENEWAL_DSN、-tenant、-buyer 和 -evidence")
	}
	file, err := os.Open(*evidence)
	if err != nil {
		log.Fatal("无法打开商城成交凭据")
	}
	defer file.Close()
	var proofs []fulfillment.SettledPurchase
	decoder := json.NewDecoder(io.LimitReader(file, 16<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&proofs); err != nil {
		log.Fatal("商城成交凭据无效")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		log.Fatal("商城成交凭据包含额外内容")
	}
	disabled := false
	db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn,
		EnableTenant: &disabled, EnableAudit: &disabled, LogLevel: "silent"})
	if err != nil {
		log.Fatal("VPN 数据库连接失败")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	report, err := server.AuditLegacyRenewal(tenant.WithTenant(ctx, *tid), db, snowflake.ID(buyerID), proofs, *apply)
	if err != nil || json.NewEncoder(os.Stdout).Encode(report) != nil {
		log.Fatal("VPN 存量预约核对失败")
	}
}
