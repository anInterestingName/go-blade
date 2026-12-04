// Package openapi 嵌入并导出 go-blade 统一网关的 OpenAPI 3.0.3 规范契约文档。
package openapi

import (
	_ "embed"
	"net/http"
)

// SpecYAML 嵌入的网关标准 OpenAPI 3.0.3 YAML 原始字节流。
//
//go:embed openapi.yaml
var SpecYAML []byte

// Handler 返回输出 `application/yaml; charset=utf-8` 格式 OpenAPI 3.0 契约文档的 HTTP 处理器。
func Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(SpecYAML)
	}
}
