// Package errorlog 提供无需消息队列的本地结构化异常日志记录器。
package errorlog

import (
	"context"
	"encoding/json"

	"github.com/go-blade/pkg/auditlog"
	"github.com/zeromicro/go-zero/core/logx"
)

// LogRecorder 将系统异常条目写入 logx，由应用日志配置决定输出到标准输出或文件。
type LogRecorder struct{}

// NewLogRecorder 创建无需外部连接或后台任务的异常日志记录器。
func NewLogRecorder() *LogRecorder { return &LogRecorder{} }

// Record 同步输出一条异常日志，并再次脱敏请求体以保护直接调用的场景。
func (r *LogRecorder) Record(ctx context.Context, entry Entry) error {
	if entry.RequestBody != "" {
		entry.RequestBody = auditlog.MaskRequestBody([]byte(entry.RequestBody))
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	logx.WithContext(ctx).Errorw("system error", logx.Field("error_log", json.RawMessage(raw)))
	return nil
}
