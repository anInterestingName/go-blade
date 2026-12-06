// Package server 装配认证微服务的契约驱动服务端鉴权拦截器。
package server

import (
	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewAuthContractAuthInterceptor 加载 AuthService 契约描述符并构造基于 GATEWAY_DELEGATED 模式的服务端鉴权拦截器。
func NewAuthContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	return pkgrpc.NewServiceContractAuthInterceptor(
		pkgrpc.ContractAuthOptions{Services: []string{authv1.AuthService_ServiceDesc.ServiceName}},
		authv1.File_api_proto_auth_v1_auth_proto,
	)
}
