// Package server 装配认证微服务的契约驱动服务端鉴权拦截器。
package server

import (
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/contract"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewAuthContractAuthInterceptor 加载 AuthService 契约描述符并构造基于 GATEWAY_DELEGATED 模式的服务端鉴权拦截器。
func NewAuthContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	reg, err := contract.Load(authv1.File_api_proto_auth_v1_auth_proto)
	if err != nil {
		return nil, err
	}
	return pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: reg,
		Services: []string{authv1.AuthService_ServiceDesc.ServiceName},
	})
}
