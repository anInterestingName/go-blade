// Package server 提供 System、Settings 与 Mail 服务端的声明式契约分级鉴权拦截器装配。
package server

import (
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewSystemContractAuthInterceptor 构造同时覆盖 SystemService、SettingsService 与 MailService 的服务端契约鉴权拦截器（GATEWAY_DELEGATED + Fail-Closed）。
func NewSystemContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	return pkgrpc.NewServiceContractAuthInterceptor(
		pkgrpc.ContractAuthOptions{
			Services: []string{
				systemv1.SystemService_ServiceDesc.ServiceName,
				settingsv1.SettingsService_ServiceDesc.ServiceName,
				mailv1.MailService_ServiceDesc.ServiceName,
			},
		},
		systemv1.File_api_proto_system_v1_system_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
		mailv1.File_api_proto_mail_v1_mail_proto,
	)
}
