// Package server 提供 Desk 与 Report 服务端的声明式契约分级鉴权拦截器装配。
package server

import (
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	"github.com/go-blade/pkg/contract"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewDeskContractAuthInterceptor 构造同时覆盖 DeskService 与 ReportService 的服务端契约鉴权拦截器。
func NewDeskContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	reg, err := contract.Load(
		deskv1.File_api_proto_desk_v1_desk_proto,
		reportv1.File_api_proto_report_v1_report_proto,
	)
	if err != nil {
		return nil, err
	}
	return pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: reg,
		Services: []string{
			deskv1.DeskService_ServiceDesc.ServiceName,
			reportv1.ReportService_ServiceDesc.ServiceName,
		},
	})
}
