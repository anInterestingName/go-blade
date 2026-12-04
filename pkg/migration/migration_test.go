// Package migration 提供版本化增量 SQL 数据库迁移执行器的单元测试。
package migration

import (
	"context"
	"testing"
	"testing/fstest"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRunner_UpIdempotencyAndChecksumTamperDetection(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)

	fsys := fstest.MapFS{
		"migrations/000001_create_posts.up.sql": &fstest.MapFile{
			Data: []byte(`
-- 创建文章表
CREATE TABLE blade_demo_post (
    id BIGINT PRIMARY KEY,
    tenant_id VARCHAR(12) NOT NULL DEFAULT '000000',
    title VARCHAR(128) NOT NULL
);
INSERT INTO blade_demo_post (id, tenant_id, title) VALUES (1, '000000', 'hello;world');
`),
		},
		"migrations/000002_add_post_author.up.sql": &fstest.MapFile{
			Data: []byte(`
ALTER TABLE blade_demo_post ADD COLUMN author VARCHAR(64) DEFAULT 'system';
`),
		},
	}

	runner := NewRunner(db, fsys, "migrations")

	// 1. 首次运行应按序应用 000001 与 000002
	applied1, err := runner.Up(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"000001", "000002"}, applied1)

	// 验证表结构、带分号的字符串数据以及迁移元数据均正确落盘
	var title, author string
	row := db.Raw("SELECT title, author FROM blade_demo_post WHERE id = 1").Row()
	require.NoError(t, row.Scan(&title, &author))
	assert.Equal(t, "hello;world", title)
	assert.Equal(t, "system", author)

	records, err := runner.Applied(context.Background())
	require.NoError(t, err)
	require.Len(t, records, 2)

	// 2. 二次重复执行应完全幂等跳过（返回空切片且无错误）
	applied2, err := runner.Up(context.Background())
	require.NoError(t, err)
	assert.Empty(t, applied2)

	// 3. 模拟篡改已应用的历史迁移文件 000001，执行时必须主动报 ErrChecksumMismatch 拦截
	fsys["migrations/000001_create_posts.up.sql"] = &fstest.MapFile{
		Data: []byte("DROP TABLE blade_demo_post;"),
	}
	_, tamperErr := runner.Up(context.Background())
	require.Error(t, tamperErr)
	assert.ErrorIs(t, tamperErr, ErrChecksumMismatch)
}
