// Package server 验证真实普通RPC提交响应丢失后的同号重试与敏感响应缓存标记。
package server

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testContractAuthorizer struct{ policy Policy }

func (a testContractAuthorizer) Authorize(ctx context.Context, permissions []string, _ contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error) {
	return a.policy.Authorize(ctx, permissions[0], targetUserID)
}

// TestRPCCommittedResponseLossAndSensitiveHeaders 验证原事务已提交但响应丢失时永远回放原订单。
func TestRPCCommittedResponseLossAndSensitiveHeaders(t *testing.T) {
	s := service(t, sqliteDB(t))
	_, _, sku := seed(t, s, "CARD", 1)
	fund(t, s, 8, "20", "rpc_fund_request1")
	request := redeemRequest(t, s, sku, "rpc_redeem_key01")
	committed := make(chan struct{})
	var lost atomic.Bool
	reg, e := contract.Load(v1.File_api_proto_commerce_v1_commerce_proto, v1.File_api_proto_commerce_v1_payment_proto)
	must(t, e)
	auth, e := rpc.NewContractAuthInterceptor(rpc.ContractAuthOptions{
		Registry:    reg,
		Services:    []string{v1.CommerceService_ServiceDesc.ServiceName, v1.CommercePaymentService_ServiceDesc.ServiceName},
		FixedTenant: "shop",
		Authorizer:  testContractAuthorizer{policy: s.policy},
	})
	must(t, e)
	rpcServer := rpc.NewServer(grpc.ChainUnaryInterceptor(auth, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		resp, err := next(ctx, req)
		if info.FullMethod == v1.CommerceService_Redeem_FullMethodName && err == nil && lost.CompareAndSwap(false, true) {
			close(committed)
			<-ctx.Done()
			return nil, status.Error(codes.DeadlineExceeded, "synthetic response loss")
		}
		return resp, err
	}))
	v1.RegisterCommerceServiceServer(rpcServer, s)
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	must(t, e)
	go rpcServer.Serve(listener)
	t.Cleanup(rpcServer.Stop)
	conn, e := rpc.Dial(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(t, e)
	t.Cleanup(func() { conn.Close() })
	client := v1.NewCommerceServiceClient(conn)
	call, cancel := context.WithTimeout(actor(8), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, e := client.Redeem(call, request); result <- e }()
	select {
	case <-committed:
	case <-call.Done():
		t.Fatal("redemption did not commit")
	}
	cancel()
	if e := <-result; e == nil {
		t.Fatal("expected response loss")
	}
	ord, e := client.Redeem(actor(8), request)
	must(t, e)
	orders, e := client.ListMyOrders(actor(8), &v1.OrderListRequest{})
	must(t, e)
	if orders.Total != 1 {
		t.Fatal("request replay wrote second order")
	}
	var header metadata.MD
	delivery, e := client.GetMyDelivery(actor(8), &v1.IDRequest{Id: ord.Order.Id}, grpc.Header(&header))
	must(t, e)
	if len(delivery.Records) != 1 || len(header.Get("cache-control")) != 1 || header.Get("cache-control")[0] != "no-store" {
		t.Fatal("sensitive response cache contract")
	}
	_, e = client.GetMyDelivery(actor(9), &v1.IDRequest{Id: ord.Order.Id})
	if status.Code(e) != codes.NotFound {
		t.Fatal("cross buyer RPC access")
	}
}
