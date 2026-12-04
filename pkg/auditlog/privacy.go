// Package auditlog 提供在日志采集前排除敏感正文和查询串的通用上下文策略。
package auditlog

import (
	"context"
	"encoding/json"
	"sync"
)

type omittedPayloadKey struct{}
type operationMetadata struct {
	mu                  sync.Mutex
	objectID, requestID string
}

// WithPayloadOmitted 禁止审计和异常采集器读取或记录请求正文、查询串及原始异常内容。
func WithPayloadOmitted(ctx context.Context) context.Context {
	return context.WithValue(ctx, omittedPayloadKey{}, &operationMetadata{})
}

// PayloadOmitted 返回当前请求是否要求仅采集安全操作元数据。
func PayloadOmitted(ctx context.Context) bool {
	_, ok := ctx.Value(omittedPayloadKey{}).(*operationMetadata)
	return ok
}

// SetOperationMetadata 记录由业务白名单校验后的对象和请求号，替代敏感正文；不得传入用户正文。
func SetOperationMetadata(ctx context.Context, objectID, requestID string) {
	if m, ok := ctx.Value(omittedPayloadKey{}).(*operationMetadata); ok {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.objectID = objectID
		m.requestID = requestID
	}
}

func operationMetadataJSON(ctx context.Context, resultCode int) string {
	m, ok := ctx.Value(omittedPayloadKey{}).(*operationMetadata)
	if !ok {
		return OmittedRequestBody
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, _ := json.Marshal(struct {
		ObjectID   string `json:"object_id,omitempty"`
		RequestID  string `json:"request_id,omitempty"`
		ResultCode int    `json:"result_code,omitempty"`
	}{m.objectID, m.requestID, resultCode})
	return string(raw)
}
