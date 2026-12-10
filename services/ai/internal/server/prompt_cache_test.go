// Package server 验证 L0 编译模板 AST 与变量定义有界 LRU 缓存的容量淘汰与渲染等价性。
package server

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPromptCompiledLRU_BoundedAndEvictsOldest(t *testing.T) {
	lru := newPromptCompiledLRU(3)
	for i := 1; i <= 4; i++ {
		k := compiledPromptKey{versionID: int64(i), contentDigest: fmt.Sprintf("h%d", i)}
		lru.set(k, &compiledPromptVersion{orderedNames: []string{fmt.Sprintf("v%d", i)}})
		if i == 2 {
			// 访问 key 1，使其成为最近使用，下一次淘汰应淘汰 key 2。
			_, ok := lru.get(compiledPromptKey{versionID: 1, contentDigest: "h1"})
			require.True(t, ok)
		}
	}
	assert.Equal(t, 3, lru.len())
	_, has1 := lru.get(compiledPromptKey{versionID: 1, contentDigest: "h1"})
	_, has2 := lru.get(compiledPromptKey{versionID: 2, contentDigest: "h2"})
	_, has3 := lru.get(compiledPromptKey{versionID: 3, contentDigest: "h3"})
	_, has4 := lru.get(compiledPromptKey{versionID: 4, contentDigest: "h4"})
	assert.True(t, has1)
	assert.False(t, has2)
	assert.True(t, has3)
	assert.True(t, has4)
}

func TestCompiledPromptVersion_MatchesStatelessRenderAndPreventsRecursion(t *testing.T) {
	varsJSON := `[
		{"name":"userName","displayName":"用户名","type":"TEXT","required":true,"defaultValue":null,"exampleValue":"Alice","maxLength":50},
		{"name":"toneStyle","displayName":"语气","type":"TEXT","required":false,"defaultValue":"礼貌","exampleValue":"正式","maxLength":20},
		{"name":"maxItems","displayName":"条数","type":"NUMBER","required":true,"defaultValue":3,"exampleValue":5},
		{"name":"unusedVar","displayName":"未引用","type":"BOOLEAN","required":false,"defaultValue":false}
	]`
	ver := cachedPromptVersion{
		ID:               1001,
		PromptID:         501,
		VersionNo:        1,
		PromptCode:       "demo_ast",
		PromptType:       PromptTypeText,
		FixedInstruction: "系统提示 {{toneStyle}}",
		UserTemplate:     "你好 {{userName}}，列出 {{maxItems}} 条",
		VariableSchema:   varsJSON,
		ContentHash:      "digest-v1",
	}

	compiled, err := compilePromptVersion(ver, 32768, 32768, 100)
	require.NoError(t, err)

	inputs := map[string]any{
		"userName":    "Bob {{maxItems}}",
		"extraUnused": "ignored",
	}
	astResp := renderCompiledPromptVersion(compiled, ver, inputs, 131072)

	defs, err := decodeVariableDefs(varsJSON)
	require.NoError(t, err)
	outcome := validatePromptRender(ver.FixedInstruction, ver.UserTemplate, defs, inputs, 32768, 32768, 100)
	directResp := buildPromptRenderResponse(
		ver.PromptCode,
		ver.PromptType,
		ver.ID,
		int32(ver.VersionNo),
		ver.ContentHash,
		ver.FixedInstruction,
		ver.UserTemplate,
		outcome,
		131072,
	)

	assert.Equal(t, directResp.GetValid(), astResp.GetValid())
	assert.Equal(t, directResp.GetFixedInstruction(), astResp.GetFixedInstruction())
	assert.Equal(t, directResp.GetUserMessage(), astResp.GetUserMessage())
	assert.Equal(t, "你好 Bob {{maxItems}}，列出 3 条", astResp.GetUserMessage())
	assert.Equal(t, directResp.GetReferencedVariables(), astResp.GetReferencedVariables())
	assert.Len(t, astResp.GetWarnings(), len(directResp.GetWarnings()))

	// 损坏的 VariableSchema 不得写入 L0 LRU。
	srv := NewAIServer(nil)
	_, err = srv.getOrCompilePromptVersion(cachedPromptVersion{
		ID:             2002,
		VariableSchema: "{bad-json",
		ContentHash:    "bad-hash",
	}, 32768, 32768, 100)
	require.Error(t, err)
	assert.Equal(t, 0, srv.compiledLRU.len())
}
