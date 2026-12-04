// Package server 提供 System 与 Settings 服务端的声明式契约分级鉴权拦截器装配。
package server

import (
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewSystemContractAuthInterceptor 构造同时覆盖 SystemService 与 SettingsService 的服务端契约鉴权拦截器（GATEWAY_DELEGATED + Fail-Closed）。
func NewSystemContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	reg, err := contract.Load(
		systemv1.File_api_proto_system_v1_system_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
	)
	if err != nil {
		return nil, err
	}
	return pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: reg,
		Services: []string{
			systemv1.SystemService_ServiceDesc.ServiceName,
			settingsv1.SettingsService_ServiceDesc.ServiceName,
		},
	})
}
