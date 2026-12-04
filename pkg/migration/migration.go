// Package migration 提供零外部二进制依赖的版本化增量 SQL 数据库迁移底座。
// 支持从任意 io/fs.FS（如 embed.FS 或 os.DirFS）按版本号字典序扫描 `NNNNNN_<description>.up.sql`，
// 在 `blade_schema_migrations` 元数据表中记录版本、描述、SHA-256 校验和与执行时间，
// 实现幂等跳过已执行迁移与历史迁移脚本防篡改校验和拦截。
package migration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"
	"time"

	"gorm.io/gorm"
)

const (
	// SchemaMigrationsTable 记录数据库已应用迁移版本与校验和的元数据表名。
	SchemaMigrationsTable = "blade_schema_migrations"
	// UpMigrationSuffix 正向增量迁移 SQL 文件的标准后缀。
	UpMigrationSuffix = ".up.sql"
)

var (
	// ErrNilDB 表示传入的 GORM 数据库实例为空。
	ErrNilDB = errors.New("migration gorm db cannot be nil")
	// ErrNilFS 表示传入的迁移文件系统为空。
	ErrNilFS = errors.New("migration filesystem cannot be nil")
	// ErrChecksumMismatch 表示已应用的迁移文件与数据库历史记录的 SHA-256 校验和不一致（历史脚本被篡改）。
	ErrChecksumMismatch = errors.New("migration checksum mismatch on already applied version")
)

// Record 对应 `blade_schema_migrations` 版本追踪表的一条已应用迁移记录。
type Record struct {
	// Version 迁移版本号前缀（如 "000001"）
	Version string `gorm:"primaryKey;column:version;size:64" json:"version"`
	// Description 迁移脚本描述名（如 "init_core_schema"）
	Description string `gorm:"column:description;size:255;not null" json:"description"`
	// Checksum 脚本原始字节流的 SHA-256 十六进制摘要
	Checksum string `gorm:"column:checksum;size:64;not null" json:"checksum"`
	// AppliedAt 迁移成功应用的时间戳
	AppliedAt time.Time `gorm:"column:applied_at;not null" json:"applied_at"`
}

// TableName 指定迁移版本记录表名。
func (Record) TableName() string {
	return SchemaMigrationsTable
}

// MigrationFile 表示解析后的单个待执行增量 SQL 迁移文件。
type MigrationFile struct {
	// Version 版本号（如 "000001"）
	Version string
	// Description 描述（如 "init_core_schema"）
	Description string
	// FileName 文件名
	FileName string
	// SQL 脚本全文
	SQL string
	// Checksum SHA-256 摘要
	Checksum string
}

// Runner 负责在给定 GORM 数据库上按序幂等执行版本化增量 SQL 迁移。
type Runner struct {
	db      *gorm.DB
	fsys    fs.FS
	rootDir string
}

// NewRunner 构造一个数据库增量迁移执行器。
// rootDir 为 fsys 内存放 `*.up.sql` 的子目录路径（根目录传 `"."` 或 `""`）。
func NewRunner(db *gorm.DB, fsys fs.FS, rootDir ...string) *Runner {
	dir := "."
	if len(rootDir) > 0 && strings.TrimSpace(rootDir[0]) != "" {
		dir = strings.TrimSpace(rootDir[0])
	}
	return &Runner{
		db:      db,
		fsys:    fsys,
		rootDir: dir,
	}
}

// Discover 扫描文件系统中全部符合 `<version>_<description>.up.sql` 规范的迁移脚本并按版本号升序排列。
func (r *Runner) Discover() ([]MigrationFile, error) {
	if r == nil || r.fsys == nil {
		return nil, ErrNilFS
	}
	entries, err := fs.ReadDir(r.fsys, r.rootDir)
	if err != nil {
		return nil, fmt.Errorf("read migration dir %q failed: %w", r.rootDir, err)
	}

	var files []MigrationFile
	seenVersions := make(map[string]string)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(strings.ToLower(name), UpMigrationSuffix) {
			continue
		}
		base := name[:len(name)-len(UpMigrationSuffix)]
		version, desc, ok := strings.Cut(base, "_")
		version = strings.TrimSpace(version)
		desc = strings.TrimSpace(desc)
		if !ok || version == "" || desc == "" {
			return nil, fmt.Errorf("invalid migration filename %q: expected <version>_<description>.up.sql", name)
		}
		if prev, dup := seenVersions[version]; dup {
			return nil, fmt.Errorf("duplicate migration version %q between %q and %q", version, prev, name)
		}
		seenVersions[version] = name

		fullPath := name
		if r.rootDir != "." && r.rootDir != "" {
			fullPath = path.Join(r.rootDir, name)
		}
		rawBytes, readErr := fs.ReadFile(r.fsys, fullPath)
		if readErr != nil {
			return nil, fmt.Errorf("read migration file %q failed: %w", fullPath, readErr)
		}
		sum := sha256.Sum256(rawBytes)
		files = append(files, MigrationFile{
			Version:     version,
			Description: desc,
			FileName:    name,
			SQL:         string(rawBytes),
			Checksum:    hex.EncodeToString(sum[:]),
		})
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].Version < files[j].Version
	})
	return files, nil
}

// Up 执行所有尚未应用的增量 SQL 迁移，返回本次新应用的迁移版本号列表。
// 对已应用的版本校验 SHA-256 Checksum：一致则幂等跳过，不一致则返回 ErrChecksumMismatch 阻断启动。
func (r *Runner) Up(ctx context.Context) ([]string, error) {
	if r == nil || r.db == nil {
		return nil, ErrNilDB
	}
	if r.fsys == nil {
		return nil, ErrNilFS
	}
	if ctx == nil {
		ctx = context.Background()
	}
	switch r.db.Dialector.Name() {
	case "postgres":
		return r.upPostgreSQL(ctx)
	case "sqlite":
		// SQLite 仅用于隔离测试夹具。
	default:
		return nil, errors.New("migration requires a PostgreSQL connection")
	}

	// 使用独立无插件干扰的表会话维护 blade_schema_migrations
	if err := r.db.WithContext(ctx).AutoMigrate(&Record{}); err != nil {
		return nil, fmt.Errorf("auto migrate %s failed: %w", SchemaMigrationsTable, err)
	}

	files, err := r.Discover()
	if err != nil {
		return nil, err
	}

	var existing []Record
	if err := r.db.WithContext(ctx).Table(SchemaMigrationsTable).Order("version asc").Find(&existing).Error; err != nil {
		return nil, fmt.Errorf("query applied migrations failed: %w", err)
	}
	appliedMap := make(map[string]Record, len(existing))
	for _, rec := range existing {
		appliedMap[rec.Version] = rec
	}

	var newlyApplied []string
	for _, mf := range files {
		if prev, already := appliedMap[mf.Version]; already {
			if prev.Checksum != mf.Checksum {
				return newlyApplied, fmt.Errorf("%w: version %s (%s) expected %s, got %s",
					ErrChecksumMismatch, mf.Version, mf.FileName, prev.Checksum, mf.Checksum)
			}
			continue
		}

		statements := splitSQLStatements(mf.SQL)
		txErr := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for _, stmt := range statements {
				if err := tx.Exec(stmt).Error; err != nil {
					return fmt.Errorf("execute statement in %s failed: %w", mf.FileName, err)
				}
			}
			rec := Record{
				Version:     mf.Version,
				Description: mf.Description,
				Checksum:    mf.Checksum,
				AppliedAt:   time.Now().UTC(),
			}
			return tx.Table(SchemaMigrationsTable).Create(&rec).Error
		})
		if txErr != nil {
			return newlyApplied, txErr
		}
		newlyApplied = append(newlyApplied, mf.Version)
	}

	return newlyApplied, nil
}

// Applied 返回当前数据库中已应用的所有迁移记录列表（按版本号升序）。
func (r *Runner) Applied(ctx context.Context) ([]Record, error) {
	if r == nil || r.db == nil {
		return nil, ErrNilDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	switch r.db.Dialector.Name() {
	case "postgres":
		return postgreSQLRecords(r.db.WithContext(ctx))
	case "sqlite":
		// SQLite 仅用于隔离测试夹具。
	default:
		return nil, errors.New("migration requires a PostgreSQL connection")
	}
	if !r.db.WithContext(ctx).Migrator().HasTable(&Record{}) {
		return nil, nil
	}
	var records []Record
	if err := r.db.WithContext(ctx).Table(SchemaMigrationsTable).Order("version asc").Find(&records).Error; err != nil {
		return nil, err
	}
	return records, nil
}

// splitSQLStatements 按分号安全切分多语句 SQL 脚本（忽略纯注释行与单引号字符串字面量内的分号）。
func splitSQLStatements(script string) []string {
	var cleanedLines []string
	for _, line := range strings.Split(script, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		cleanedLines = append(cleanedLines, line)
	}
	cleaned := strings.Join(cleanedLines, "\n")

	var stmts []string
	var cur strings.Builder
	inSingleQuote := false
	for i := 0; i < len(cleaned); i++ {
		ch := cleaned[i]
		if ch == '\'' {
			if inSingleQuote && i+1 < len(cleaned) && cleaned[i+1] == '\'' {
				cur.WriteByte(ch)
				cur.WriteByte(cleaned[i+1])
				i++
				continue
			}
			inSingleQuote = !inSingleQuote
			cur.WriteByte(ch)
			continue
		}
		if ch == ';' && !inSingleQuote {
			if s := strings.TrimSpace(cur.String()); s != "" {
				stmts = append(stmts, s)
			}
			cur.Reset()
			continue
		}
		cur.WriteByte(ch)
	}
	if tail := strings.TrimSpace(cur.String()); tail != "" {
		stmts = append(stmts, tail)
	}
	return stmts
}
