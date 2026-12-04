// Package server 验证快照摘要保留语义类型和字段边界。
package server

import "testing"

func TestPromptContentHashPreservesBoundaries(t *testing.T) {
	first := calculatePromptContentHash("code", "name", "TEXT", "a\nb", "c", "[]")
	second := calculatePromptContentHash("code", "name", "TEXT", "a", "b\nc", "[]")
	if first == second {
		t.Fatal("different content field boundaries must produce different hashes")
	}
	image := calculatePromptContentHash("code", "name", "IMAGE", "a\nb", "c", "[]")
	if first == image {
		t.Fatal("prompt type must affect the published content hash")
	}
}
