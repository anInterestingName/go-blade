// Package main 装配 System 的标准 RPC 监听。
package main

import (
	"net"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/health"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/server"
	"google.golang.org/grpc"
)

type rpcEndpoint struct {
	listener net.Listener
	server   *grpc.Server
}

func openSystemRPC(c config.Config, service systemv1.SystemServiceServer, checks *health.Checker) (rpcEndpoint, error) {
	systemAuth, err := server.NewSystemContractAuthInterceptor()
	if err != nil {
		return rpcEndpoint{}, err
	}
	address := c.RpcServer.ListenOn
	if address == "" {
		address = "0.0.0.0:9002"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return rpcEndpoint{}, err
	}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(systemAuth))
	systemv1.RegisterSystemServiceServer(grpcServer, service)
	if settingsService, ok := service.(settingsv1.SettingsServiceServer); ok {
		settingsv1.RegisterSettingsServiceServer(grpcServer, settingsService)
	}
	if mailService, ok := service.(mailv1.MailServiceServer); ok {
		mailv1.RegisterMailServiceServer(grpcServer, mailService)
	} else if provider, ok := service.(interface {
		MailServiceServer() mailv1.MailServiceServer
	}); ok {
		mailv1.RegisterMailServiceServer(grpcServer, provider.MailServiceServer())
	}
	health.RegisterGRPCHealthServer(grpcServer, checks)
	return rpcEndpoint{listener: listener, server: grpcServer}, nil
}

func (endpoint rpcEndpoint) instance(nc pkgconfig.NacosConfig) (discovery.Instance, error) {
	return serviceboot.Instance(serviceName, endpoint.listener.Addr().String(), nc, nil)
}
