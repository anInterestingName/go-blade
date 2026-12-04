//go:build integration

// Package test 验证 PostgreSQL 上的提示词状态机及权限。
package test

import (
	"path/filepath"
	"testing"

	v1 "github.com/go-blade/api/proto/ai/v1"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestPostgreSQLAIPrompts 覆盖草稿、发布、回滚、大小写匹配和实时撤权。
func TestPostgreSQLAIPrompts(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *gorm.DB)
	}{
		{"提示词状态机", exercisePromptWorkflow},
		{"并发发布与回滚", exercisePromptConcurrency},
		{"实时撤权", exercisePromptRevocation},
		{"历史快照访问", exercisePromptProtectedHistory},
		{"编码及搜索大小写", exercisePromptCaseMatching},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, testkit.PostgreSQLDatabase(t, dir)) })
	}
}

func exercisePromptCaseMatching(t *testing.T, db *gorm.DB) {
	t.Helper()
	srv, ctx, _, _, other, _ := setupAITestServer(t, db)
	req := &v1.CreatePromptRequest{
		PromptName: "Résumé Review", PromptCode: "review_case", PromptType: "TEXT",
		PublishMode: 1, UserTemplate: "draft", VariablesJson: "[]",
	}
	created, err := srv.CreatePrompt(ctx, req)
	require.NoError(t, err)
	req.PromptCode = "REVIEW_CASE"
	_, err = srv.CreatePrompt(ctx, req)
	assertPromptBizCode(t, err, xerr.PromptCodeDuplicate)
	_, err = srv.CreatePrompt(other, req)
	require.NoError(t, err)
	list, err := srv.ListPrompts(ctx, &v1.ListPromptsRequest{Name: "resume", Code: "REVIEW"})
	require.NoError(t, err)
	require.Len(t, list.Records, 1)
	require.Equal(t, created.Id, list.Records[0].Id)
}
