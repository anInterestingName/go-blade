// Package auditlog 提供无需消息队列的本地结构化审计日志记录器。
package auditlog

import "github.com/go-blade/pkg/logpipeline"

// LogRecorder 将已脱敏的审计条目写入 logx，由应用日志配置决定输出到标准输出或文件。
type LogRecorder = logpipeline.LogRecorder[Entry]

// NewLogRecorder 创建无需外部连接或后台任务的审计日志记录器。
func NewLogRecorder() *LogRecorder {
	return logpipeline.NewLogRecorder("api audit", "audit", func(entry *Entry) {
		if entry.RequestBody != "" {
			entry.RequestBody = MaskRequestBody([]byte(entry.RequestBody))
		}
	})
}
