package server

import (
	"context"
	"testing"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestNewDeskContractAuthInterceptor(t *testing.T) {
	reg, err := contract.Load(
		deskv1.File_api_proto_desk_v1_desk_proto,
		notificationv1.File_api_proto_notification_v1_notification_proto,
		reportv1.File_api_proto_report_v1_report_proto,
	)
	if err != nil {
		t.Fatalf("contract.Load(desk.proto, notification.proto, report.proto) failed: %v", err)
	}
	notifSpec, ok := reg.Service(notificationv1.NotificationService_ServiceDesc.ServiceName)
	if !ok || len(notifSpec.Methods) != 14 {
		t.Fatalf("expected 14 NotificationService methods, got ok=%v count=%d", ok, len(notifSpec.Methods))
	}
	dispatchSpec, exists := reg.Method(notificationv1.NotificationService_DispatchEvent_FullMethodName)
	if !exists || dispatchSpec.RPC.Identity != contract.RpcIdentityMachine || dispatchSpec.RPC.Scope != "blade.rpc.desk.notif-dispatch" {
		t.Fatalf("unexpected DispatchEvent contract spec: exists=%v spec=%+v", exists, dispatchSpec)
	}
	deskSpec, ok := reg.Service(deskv1.DeskService_ServiceDesc.ServiceName)
	if !ok || len(deskSpec.Methods) != 15 {
		t.Fatalf("expected 15 DeskService methods, got ok=%v count=%d", ok, len(deskSpec.Methods))
	}
	reportSpec, ok := reg.Service(reportv1.ReportService_ServiceDesc.ServiceName)
	if !ok || len(reportSpec.Methods) != 6 {
		t.Fatalf("expected 6 ReportService methods, got ok=%v count=%d", ok, len(reportSpec.Methods))
	}

	// 验证 /blade-realtime/stream 与 /blade-desk/notice/stream 均绑定在 ListNotices 上，
	// 且已移除 timeout_ms: 1860000 避免污染普通列表 RPC 超时与全网关 ReadTimeout/WriteTimeout（P0-4）。
	listSpec, exists := reg.Method(deskv1.DeskService_ListNotices_FullMethodName)
	if !exists {
		t.Fatalf("missing contract method %s", deskv1.DeskService_ListNotices_FullMethodName)
	}
	if listSpec.RPC.TimeoutMs != 0 {
		t.Fatalf("expected ListNotices timeout_ms=0 (default), got %d", listSpec.RPC.TimeoutMs)
	}
	replaySpec, exists := reg.Method(notificationv1.NotificationService_ReplayDeliveries_FullMethodName)
	if !exists {
		t.Fatalf("missing contract method %s", notificationv1.NotificationService_ReplayDeliveries_FullMethodName)
	}
	if replaySpec.RPC.TimeoutMs != 30000 {
		t.Fatalf("expected ReplayDeliveries timeout_ms=30000, got %d", replaySpec.RPC.TimeoutMs)
	}
	if len(listSpec.HTTP.AdditionalBindings) != 2 {
		t.Fatalf("expected 2 additional_bindings on ListNotices, got %d", len(listSpec.HTTP.AdditionalBindings))
	}
	gotStreamPaths := map[string]bool{}
	for _, ab := range listSpec.HTTP.AdditionalBindings {
		if !ab.CustomHandler || ab.Method != "GET" {
			t.Fatalf("expected GET custom_handler additional binding, got %+v", ab)
		}
		gotStreamPaths[ab.Path] = true
	}
	if !gotStreamPaths["/blade-desk/notice/stream"] || !gotStreamPaths["/blade-realtime/stream"] {
		t.Fatalf("expected both /blade-desk/notice/stream and /blade-realtime/stream, got %+v", gotStreamPaths)
	}

	// 验证新增内部机器 RPC 与用户端收件箱 RPC 契约元模型策略
	for _, fullMethod := range []string{
		deskv1.DeskService_SendTargetedNotification_FullMethodName,
		deskv1.DeskService_ResolveInboxByBiz_FullMethodName,
	} {
		spec, exists := reg.Method(fullMethod)
		if !exists {
			t.Fatalf("missing contract method %s", fullMethod)
		}
		if spec.RPC.Identity != contract.RpcIdentityMachine {
			t.Fatalf("%s: expected MACHINE identity, got %v", fullMethod, spec.RPC.Identity)
		}
		if len(spec.RPC.Callers) != 1 || spec.RPC.Callers[0] != "commerce" {
			t.Fatalf("%s: expected callers=[commerce], got %v", fullMethod, spec.RPC.Callers)
		}
		if spec.RPC.Scope != "blade.rpc.desk.inbox-dispatch" {
			t.Fatalf("%s: unexpected scope %q", fullMethod, spec.RPC.Scope)
		}
	}
	for _, fullMethod := range []string{
		deskv1.DeskService_ListMyInbox_FullMethodName,
		deskv1.DeskService_GetMyInboxSummary_FullMethodName,
		deskv1.DeskService_MarkInboxRead_FullMethodName,
		deskv1.DeskService_GetNotificationPreferences_FullMethodName,
		deskv1.DeskService_SaveNotificationPreference_FullMethodName,
		deskv1.DeskService_SyncMyInbox_FullMethodName,
		deskv1.DeskService_MarkNoticeRead_FullMethodName,
		deskv1.DeskService_MarkAllNoticesRead_FullMethodName,
		deskv1.DeskService_GetNoticeUnreadSummary_FullMethodName,
	} {
		spec, exists := reg.Method(fullMethod)
		if !exists {
			t.Fatalf("missing contract method %s", fullMethod)
		}
		if spec.RPC.Identity != contract.RpcIdentityUser || spec.Auth.Access != contract.AccessAuthenticated {
			t.Fatalf("%s: expected USER+AUTHENTICATED, got identity=%v access=%v", fullMethod, spec.RPC.Identity, spec.Auth.Access)
		}
	}

	ic, err := NewDeskContractAuthInterceptor()
	if err != nil {
		t.Fatalf("NewDeskContractAuthInterceptor() failed: %v", err)
	}

	// 1. DeskService 与 ReportService 均受保护且携带合法用户元数据时放行
	for _, fullMethod := range []string{
		deskv1.DeskService_ListNotices_FullMethodName,
		deskv1.DeskService_SaveNotice_FullMethodName,
		deskv1.DeskService_ListMyInbox_FullMethodName,
		deskv1.DeskService_GetMyInboxSummary_FullMethodName,
		deskv1.DeskService_MarkInboxRead_FullMethodName,
		deskv1.DeskService_GetNotificationPreferences_FullMethodName,
		deskv1.DeskService_SaveNotificationPreference_FullMethodName,
		deskv1.DeskService_SyncMyInbox_FullMethodName,
		deskv1.DeskService_MarkNoticeRead_FullMethodName,
		deskv1.DeskService_MarkAllNoticesRead_FullMethodName,
		deskv1.DeskService_GetNoticeUnreadSummary_FullMethodName,
		reportv1.ReportService_ListReports_FullMethodName,
		reportv1.ReportService_SaveReport_FullMethodName,
		reportv1.ReportService_PreviewReport_FullMethodName,
	} {
		md := metadata.Pairs(
			pkgrpc.MetadataTenantID, "000000",
			pkgrpc.MetadataUserID, "1001",
			pkgrpc.MetadataDeptID, "2001",
		)
		ctx := metadata.NewIncomingContext(t.Context(), md)
		called := false
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(ctx context.Context, req any) (any, error) {
			called = true
			if got := tenant.FromTenant(ctx); got != "000000" {
				t.Fatalf("expected tenant 000000, got %q", got)
			}
			claims := jwt.FromClaims(ctx)
			if claims == nil || claims.UserID != 1001 || claims.DeptID != 2001 {
				t.Fatalf("expected delegated claims UserID=1001 DeptID=2001, got %+v", claims)
			}
			return "ok", nil
		})
		if err != nil || !called {
			t.Fatalf("method %s failed: called=%v err=%v", fullMethod, called, err)
		}
	}

	// 2. 缺少用户身份时拒绝
	missingUserCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(pkgrpc.MetadataTenantID, "000000"))
	for _, fullMethod := range []string{
		deskv1.DeskService_SaveNotice_FullMethodName,
		deskv1.DeskService_ListMyInbox_FullMethodName,
		deskv1.DeskService_GetMyInboxSummary_FullMethodName,
		deskv1.DeskService_MarkInboxRead_FullMethodName,
		deskv1.DeskService_GetNotificationPreferences_FullMethodName,
		deskv1.DeskService_SaveNotificationPreference_FullMethodName,
		deskv1.DeskService_SyncMyInbox_FullMethodName,
		deskv1.DeskService_MarkNoticeRead_FullMethodName,
		deskv1.DeskService_MarkAllNoticesRead_FullMethodName,
		deskv1.DeskService_GetNoticeUnreadSummary_FullMethodName,
		reportv1.ReportService_SaveReport_FullMethodName,
	} {
		_, err = ic(missingUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(ctx context.Context, req any) (any, error) {
			t.Fatalf("handler should not be called for %s without user", fullMethod)
			return nil, nil
		})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("%s: expected Unauthenticated, got %v", fullMethod, status.Code(err))
		}
	}

	// 2b. 未携带合法机器调用方身份时拒绝访问内部机器 RPC
	for _, fullMethod := range []string{
		deskv1.DeskService_SendTargetedNotification_FullMethodName,
		deskv1.DeskService_ResolveInboxByBiz_FullMethodName,
	} {
		_, err = ic(missingUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(ctx context.Context, req any) (any, error) {
			t.Fatalf("handler should not be called for %s without machine caller", fullMethod)
			return nil, nil
		})
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("%s: expected PermissionDenied without machine caller, got %v", fullMethod, status.Code(err))
		}
	}

	// 3. 未声明服务或方法 Fail-Closed 拒绝
	validUserCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(pkgrpc.MetadataTenantID, "000000", pkgrpc.MetadataUserID, "1001"))
	_, err = ic(validUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/desk.v1.DeskService/Undeclared"}, func(ctx context.Context, req any) (any, error) {
		t.Fatal("handler should not be called for undeclared method")
		return nil, nil
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for undeclared method, got %v", status.Code(err))
	}

	// 4. gRPC 健康检查放行
	healthCalled := false
	_, err = ic(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, func(ctx context.Context, req any) (any, error) {
		healthCalled = true
		return "SERVING", nil
	})
	if err != nil || !healthCalled {
		t.Fatalf("expected health check passthrough, called=%v err=%v", healthCalled, err)
	}
}
