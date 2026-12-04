// Package main 提供 go-blade PostgreSQL 全库部署迁移命令。
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/services/commerce/internal/schema"
)

func main() {
	dir := flag.String("dir", "deploy/sql/postgresql/migrations", "只读 PostgreSQL 迁移目录")
	flag.Parse()
	dsn := os.Getenv("BLADE_MIGRATION_DSN")
	if dsn == "" {
		log.Fatal("BLADE_MIGRATION_DSN is required")
	}
	disabled := false
	cfg := database.Config{DSN: dsn, EnableAudit: &disabled, EnableTenant: &disabled, LogLevel: "silent"}
	db, err := database.InitGorm(cfg)
	if err != nil {
		log.Fatal("migration database connection failed")
	}
	pool, err := db.DB()
	if err != nil {
		log.Fatal("migration database pool unavailable")
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := schema.ApplyPostgreSQL(ctx, db, *dir); err != nil {
		log.Fatal(err)
	}
	log.Print("Blade schema and migration checksums verified")
}
