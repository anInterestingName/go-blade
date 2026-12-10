package logic

import (
	"context"
	"testing"

	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegistrationCheckRate_NilReceiverOrNilSvcCtxReturnsBusinessError(t *testing.T) {
	ctx := tenant.WithTenant(context.Background(), "100001")

	cases := []struct {
		name  string
		logic *RegisterLogic
	}{
		{
			name:  "nil RegisterLogic receiver",
			logic: nil,
		},
		{
			name:  "nil svcCtx",
			logic: NewRegisterLogic(ctx, nil),
		},
		{
			name:  "empty svcCtx without Redis or DB",
			logic: NewRegisterLogic(ctx, &svc.ServiceContext{}),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() {
				err = tc.logic.registrationCheckRate(ctx, "198.51.100.10")
			})
			require.Error(t, err)
			var biz *xerr.CodeError
			require.ErrorAs(t, err, &biz)
			assert.Equal(t, xerr.ServerCommonError, biz.GetCode())
			assert.Equal(t, "查重服务暂不可用", biz.GetMsg())
		})
	}
}
