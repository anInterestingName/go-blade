// Package server 提供 Desk、Notification 与 Report 服务端的声明式契约分级鉴权拦截器装配。
package server

import (
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewDeskContractAuthInterceptor 构造覆盖 DeskService、NotificationService 与 ReportService 的服务端契约鉴权拦截器。
func NewDeskContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	return pkgrpc.NewServiceContractAuthInterceptor(
		pkgrpc.ContractAuthOptions{
			Services: []string{
				deskv1.DeskService_ServiceDesc.ServiceName,
				notificationv1.NotificationService_ServiceDesc.ServiceName,
				reportv1.ReportService_ServiceDesc.ServiceName,
			},
		},
		deskv1.File_api_proto_desk_v1_desk_proto,
		notificationv1.File_api_proto_notification_v1_notification_proto,
		reportv1.File_api_proto_report_v1_report_proto,
	)
}
