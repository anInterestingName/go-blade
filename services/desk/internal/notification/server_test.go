package notification

import (
	"context"
	"net"
	"testing"

	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type captureTargetsSystemServer struct {
	systemv1.UnimplementedSystemServiceServer
	gotReq *systemv1.ResolveNotificationTargetsRequest
}

func (s *captureTargetsSystemServer) ResolveNotificationTargets(
	_ context.Context,
	req *systemv1.ResolveNotificationTargetsRequest,
) (*systemv1.ResolveNotificationTargetsResponse, error) {
	s.gotReq = req
	return &systemv1.ResolveNotificationTargetsResponse{
		Targets: []*systemv1.NotificationTarget{
			{UserId: 1001, Email: "u1@example.com", PreferredLocale: LocaleZhCN},
		},
	}, nil
}

func TestNewSystemTargetResolver_ForwardsTenantAll(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { _ = lis.Close() })

	fake := &captureTargetsSystemServer{}
	gs := grpc.NewServer()
	systemv1.RegisterSystemServiceServer(gs, fake)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	resolver := NewSystemTargetResolver(conn)
	targets, err := resolver(context.Background(), "100001", &notificationv1.NotificationAudience{
		TenantAll: true,
	})
	require.NoError(t, err)
	require.Len(t, targets, 1)
	require.NotNil(t, fake.gotReq)
	assert.Equal(t, "100001", fake.gotReq.TenantId)
	assert.True(t, fake.gotReq.TenantAll)
}
