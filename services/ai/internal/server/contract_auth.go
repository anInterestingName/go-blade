// Package server 提供 AI 服务端的声明式契约分级鉴权拦截器装配。
package server

import (
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	"github.com/go-blade/pkg/contract"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"
)

// NewAIContractAuthInterceptor 构造校验 AIService 全部方法契约的服务端拦截器。
func NewAIContractAuthInterceptor() (grpc.UnaryServerInterceptor, error) {
	reg, err := contract.Load(aiv1.File_api_proto_ai_v1_ai_proto)
	if err != nil {
		return nil, err
	}
	return pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: reg,
		Services: []string{aiv1.AIService_ServiceDesc.ServiceName},
	})
}
