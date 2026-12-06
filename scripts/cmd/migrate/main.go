// Package main 提供 go-blade PostgreSQL 全库部署迁移命令。
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/scripts/internal/migrateverify"
)

func main() {
	dir := flag.String("dir", "deploy/sql/postgresql/migrations", "只读 PostgreSQL 迁移目录")
	skipRiver := flag.Bool("skip-river", false, "跳过 River 独立 Schema 迁移与校验（仅用于隔离测试）")
	flag.Parse()

	dsn := os.Getenv("BLADE_MIGRATION_DSN")
	if dsn == "" {
		log.Fatal("BLADE_MIGRATION_DSN is required")
	}
	disabled := false
	cfg := database.Config{
		Driver:       database.DriverPostgres,
		DSN:          dsn,
		EnableAudit:  &disabled,
		EnableTenant: &disabled,
		LogLevel:     "silent",
	}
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
	if err := migrateverify.ApplyAndVerifyPostgreSQL(ctx, db, *dir); err != nil {
		log.Fatal(err)
	}

	if !*skipRiver {
		pgxPool, err := database.OpenPGXPool(ctx, cfg)
		if err != nil {
			log.Fatal("river migration pgx pool connection failed")
		}
		defer pgxPool.Close()

		if err := migrateverify.ApplyAndVerifyRiverSchemas(ctx, db, pgxPool, job.DefaultRiverSchemas...); err != nil {
			log.Fatal(err)
		}
		log.Printf("River schemas migrated and verified: %v", job.DefaultRiverSchemas)
	} else {
		if err := migrateverify.VerifyPublicArchitectureRedlines(ctx, db); err != nil {
			log.Fatal(err)
		}
	}

	log.Print("Blade schema and migration checksums verified")
}
