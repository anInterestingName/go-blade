// Package server 装配资源与附件管理微服务的契约驱动服务端鉴权拦截器。
package server

import (
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/contract"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewResourceContractAuthInterceptor 加载 ResourceService 契约描述符并构造基于 GATEWAY_DELEGATED 模式的服务端鉴权拦截器。
func NewResourceContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	registry, err := contract.Load(resourcev1.File_api_proto_resource_v1_resource_proto)
	if err != nil {
		return nil, err
	}
	return pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: registry,
		Services: []string{resourcev1.ResourceService_ServiceDesc.ServiceName},
	})
}
