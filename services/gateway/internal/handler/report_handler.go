// Package handler 提供报表目录和受权设计预览的 VO 适配，拒绝浏览器指定引擎路径。
package handler

import (
	reportv1 "github.com/go-blade/api/proto/report/v1"
	"github.com/go-blade/pkg/snowflake"
)

type reportVO struct {
	ID           snowflake.ID `json:"id"`
	Name         string       `json:"name"`
	Revision     int64        `json:"revision"`
	State        string       `json:"state"`
	OperationKey string       `json:"operationKey"`
}

func toReportVO(in *reportv1.ReportInfo) reportVO {
	return reportVO{snowflake.ID(in.Id), in.Name, in.Revision, in.State, in.OperationKey}
}

type reportDesignVO struct {
	Session        string   `json:"session"`
	ExpiresAt      string   `json:"expiresAt"`
	Report         reportVO `json:"report"`
	Content        string   `json:"content"`
	PendingContent string   `json:"pendingContent"`
	PendingName    string   `json:"pendingName"`
}

func toReportDesign(in *reportv1.DesignSessionResponse) reportDesignVO {
	return reportDesignVO{in.Session, in.ExpiresAt, toReportVO(in.Report), in.Content, in.PendingContent, in.PendingName}
}

func toReportListVO(in *reportv1.ListReportsResponse) map[string]any {
	rows := make([]reportVO, 0, len(in.GetRecords()))
	for _, r := range in.GetRecords() {
		rows = append(rows, toReportVO(r))
	}
	return map[string]any{"records": rows, "total": in.GetTotal(), "current": in.GetCurrent(), "size": in.GetSize()}
}

func toReportPreviewVO(in *reportv1.PreviewReportResponse) map[string]any {
	return map[string]any{"html": in.GetHtml(), "revision": in.GetRevision()}
}
