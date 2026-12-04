//go:build integration

// Package testkit 提供从版本化脚本初始化的真实隔离测试库。
package testkit

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/migration"
	"gorm.io/gorm"
)

// PostgreSQLDatabase 从 BLADE_TEST_POSTGRES_DSN 创建独立库并执行指定迁移目录。
func PostgreSQLDatabase(t testing.TB, dir string) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN")
	}
	target, err := url.Parse(dsn)
	if err != nil || (target.Scheme != "postgres" && target.Scheme != "postgresql") {
		t.Fatal("PostgreSQL 集成测试需要有效 URI")
	}
	admin := openTestDatabase(t, database.Config{Driver: database.DriverPostgres, DSN: dsn, LogLevel: "silent"})
	name := "blade_pg_integration_" + strings.ToLower(rand.Text())
	if err := admin.Exec("CREATE DATABASE " + name + " TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := admin.WithContext(ctx).Exec("DROP DATABASE " + name).Error; err != nil {
			t.Error(err)
		}
	})
	target.Path, target.RawPath = "/"+name, ""
	options := target.Query()
	options.Del("dbname")
	options.Del("database")
	options.Set("TimeZone", "UTC")
	target.RawQuery = options.Encode()
	db := openTestDatabase(t, database.Config{Driver: database.DriverPostgres, DSN: target.String(), LogLevel: "silent"})
	var actual string
	if err := db.Raw(`SELECT current_database()`).Row().Scan(&actual); err != nil || actual != name {
		t.Fatal("PostgreSQL 连接未指向本测试创建的数据库")
	}
	if _, err := migration.NewRunner(db, os.DirFS(dir)).Up(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db
}

func openTestDatabase(t testing.TB, cfg database.Config) *gorm.DB {
	t.Helper()
	db, err := database.InitGorm(cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return db
}
