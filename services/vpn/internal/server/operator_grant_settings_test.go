package server

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubOperatorSettingReader struct {
	fn func(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error)
}

func (s stubOperatorSettingReader) GetBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.fn(ctx, def, mode)
}

func (s stubOperatorSettingReader) GetServiceBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.GetBool(ctx, def, mode)
}

func TestRequireOperatorGrantEnabled_Semantics(t *testing.T) {
	srv := &Server{}

	// 1. 未装配配置客户端时 fail-closed 返回 Unavailable
	err := srv.requireOperatorGrantEnabled(t.Context())
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable when settings reader is nil, got %v", err)
	}

	// 2. 配置读失败（超时、不可用或无效数据）一律返回 Unavailable
	for _, readErr := range []error{settings.ErrTimeout, settings.ErrUnavailable, settings.ErrInvalidData, errors.New("network error")} {
		srv.SetRuntimeSettings(stubOperatorSettingReader{
			fn: func(_ context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
				if def.Key != v1.KeyOperatorGrantEnabled || mode != settings.ReadAuthoritative {
					t.Fatalf("unexpected key/mode: key=%s mode=%v", def.Key, mode)
				}
				return settings.BoolResult{}, readErr
			},
		})
		if err := srv.requireOperatorGrantEnabled(t.Context()); status.Code(err) != codes.Unavailable {
			t.Fatalf("expected Unavailable on read error %v, got %v", readErr, err)
		}
	}

	// 3. 显式关闭返回稳定业务错误 VPNOperatorGrantDisabled
	srv.SetRuntimeSettings(stubOperatorSettingReader{
		fn: func(_ context.Context, _ settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
			if mode != settings.ReadAuthoritative {
				t.Fatalf("expected ReadAuthoritative, got %v", mode)
			}
			return settings.BoolResult{Key: v1.KeyOperatorGrantEnabled, Value: false, Source: settings.SourceExplicit, Version: 1}, nil
		},
	})
	err = srv.requireOperatorGrantEnabled(t.Context())
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when disabled, got %v", err)
	}
	bizCode, _, isBiz := xerr.ParseGrpcBizError(status.Convert(err).Message())
	if !isBiz || bizCode != xerr.VPNOperatorGrantDisabled {
		t.Fatalf("expected VPNOperatorGrantDisabled (%d), got ok=%v code=%d msg=%s", xerr.VPNOperatorGrantDisabled, isBiz, bizCode, status.Convert(err).Message())
	}

	// 4. 开启（显式或默认）放行
	for _, src := range []settings.ValueSource{settings.SourceDefault, settings.SourceExplicit} {
		srv.SetRuntimeSettings(stubOperatorSettingReader{
			fn: func(_ context.Context, _ settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
				if mode != settings.ReadAuthoritative {
					t.Fatalf("expected ReadAuthoritative, got %v", mode)
				}
				return settings.BoolResult{Key: v1.KeyOperatorGrantEnabled, Value: true, Source: src, Version: 1}, nil
			},
		})
		if err := srv.requireOperatorGrantEnabled(t.Context()); err != nil {
			t.Fatalf("expected nil when enabled (source=%v), got %v", src, err)
		}
	}
}
