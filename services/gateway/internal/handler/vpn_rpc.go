// Package handler 统一封装 VPN 域上游 gRPC 调用与错误映射。
package handler

import (
	"context"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vpnRPCErrorOptions struct {
	unavailableMsg      string
	alreadyExistsMsg    string
	internalMsg         string
	abortedAsParam      bool
	parseBizError       bool
	manualWriteDisabled bool
	internalAsUnavail   bool
	nilRespUnavailable  bool
}

var (
	vpnAccountRPCErrOpts = vpnRPCErrorOptions{
		unavailableMsg:   "VPN 账户数据暂不可用",
		alreadyExistsMsg: "该面板账户已有归属",
	}
	vpnManagedRPCErrOpts = vpnRPCErrorOptions{
		unavailableMsg:      "VPN 账户数据暂不可用",
		alreadyExistsMsg:    "请求标识已使用，或账户已有未完成操作",
		parseBizError:       true,
		manualWriteDisabled: true,
	}
	vpnPanelRPCErrOpts = vpnRPCErrorOptions{
		unavailableMsg: "VPN 面板管理暂不可用",
		internalMsg:    "VPN 面板管理内部错误",
		abortedAsParam: true,
	}
	vpnPlanRPCErrOpts = vpnRPCErrorOptions{
		unavailableMsg:     "VPN 套餐目录暂不可用",
		abortedAsParam:     true,
		nilRespUnavailable: true,
	}
	vpnSubscriptionRPCErrOpts = vpnRPCErrorOptions{
		unavailableMsg:     "VPN 订阅服务暂不可用",
		parseBizError:      true,
		internalAsUnavail:  true,
		nilRespUnavailable: true,
	}
)

func callVPNRPC[Req, Resp any](
	s *svc.ServiceContext,
	write bool,
	errOpts vpnRPCErrorOptions,
	call func(v1.VPNServiceClient, context.Context, *Req, ...grpc.CallOption) (*Resp, error),
) func(context.Context, *Req, ...grpc.CallOption) (*Resp, error) {
	return func(ctx context.Context, req *Req, opts ...grpc.CallOption) (*Resp, error) {
		if write {
			opts = append(opts, rpc.WithoutRetry())
		}
		out, err := call(s.VPNClient, ctx, req, opts...)
		if err == nil && errOpts.nilRespUnavailable && isClientNil(out) {
			err = status.Error(codes.Unavailable, "empty upstream")
		}
		if err != nil {
			return nil, mapVPNRPCError(err, errOpts)
		}
		return out, nil
	}
}

func mapVPNRPCError(err error, opts vpnRPCErrorOptions) error {
	if err == nil {
		return nil
	}
	msg := status.Convert(err).Message()
	if opts.parseBizError || opts.manualWriteDisabled {
		if code, message, ok := xerr.ParseGrpcBizError(msg); ok {
			if opts.parseBizError || code == xerr.VPNAccountManualWriteDisabled {
				if message == "" {
					message = xerr.MapErrMsg(code)
				}
				return xerr.NewCodeError(code, message)
			}
		}
	}

	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return xerr.NewCodeError(xerr.ServiceUnavailable, opts.unavailableMsg)
	case codes.Internal, codes.Unknown, codes.DataLoss:
		if opts.internalAsUnavail {
			return xerr.NewCodeError(xerr.ServiceUnavailable, opts.unavailableMsg)
		}
		if opts.internalMsg != "" {
			return status.Error(codes.Internal, opts.internalMsg)
		}
		return err
	case codes.AlreadyExists:
		if opts.alreadyExistsMsg != "" {
			return xerr.NewCodeError(xerr.RequestParamError, opts.alreadyExistsMsg)
		}
		return xerr.NewCodeError(xerr.RequestParamError, msg)
	case codes.Aborted:
		if opts.abortedAsParam {
			return xerr.NewCodeError(xerr.RequestParamError, msg)
		}
		return err
	case codes.FailedPrecondition:
		return xerr.NewCodeError(xerr.RequestParamError, msg)
	default:
		return err
	}
}
