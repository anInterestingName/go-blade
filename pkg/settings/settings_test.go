// Package settings 验证受管配置声明、错误语义映射、类型化客户端及跨命名空间隔离契约。
package settings_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var testDemoSetting = settings.Definition{
	Key:              "demo.feature.enabled",
	Namespace:        "demo",
	Type:             settings.TypeBool,
	Scope:            settings.ScopeTenant,
	DefaultBool:      false,
	AllowedReadModes: []settings.ReadMode{settings.ReadCached, settings.ReadAuthoritative},
	DefaultReadMode:  settings.ReadCached,
	ViewPermission:   "demo:settings:view",
	EditPermission:   "demo:settings:edit",
	DisplayName:      "演示开关",
	Description:      "用于验证多命名空间接入契约的测试布尔开关",
}

func testActorCtx(t *testing.T, tid string, uid int64) context.Context {
	t.Helper()
	ctx := tenant.WithTenant(t.Context(), tid)
	return jwt.WithClaims(ctx, &jwt.BladeClaims{
		TenantID: tid,
		UserID:   uid,
		Account:  "tester",
	})
}

func TestRegistryAndDefinitionValidation(t *testing.T) {
	reg, err := settings.NewRegistry(vpnv1.OperatorGrantEnabled, vpnv1.CommerceFulfillmentEnabled, testDemoSetting)
	require.NoError(t, err)
	require.Len(t, reg.Definitions(), 3)

	vpnDef, ok := reg.Lookup(vpnv1.KeyOperatorGrantEnabled)
	require.True(t, ok)
	require.Equal(t, "settings.vpn.subscription.operator_grant_enabled", vpnDef.StorageKey())
	require.True(t, vpnDef.DefaultBool)

	demoDef, ok := reg.Lookup(testDemoSetting.Key)
	require.True(t, ok)
	require.Equal(t, "settings.demo.feature.enabled", demoDef.StorageKey())
	require.False(t, demoDef.DefaultBool)

	// 重复键拒绝
	_, err = settings.NewRegistry(vpnv1.OperatorGrantEnabled, vpnv1.OperatorGrantEnabled)
	require.ErrorIs(t, err, settings.ErrDuplicateKey)

	// 非法键拒绝（大写、空白、无命名空间点号、连续点号、超长）
	invalidKeys := []string{
		"",
		"vpn",
		"VPN.subscription.operator_grant_enabled",
		"vpn.subscription.operator grant",
		"vpn..operator",
		".vpn.operator",
		"vpn.operator.",
		"vpn." + strings.Repeat("a", 80),
	}
	for _, k := range invalidKeys {
		require.Error(t, settings.ValidateKey(k), "expected invalid key: %q", k)
		bad := testDemoSetting
		bad.Key = k
		_, err = settings.NewRegistry(bad)
		require.ErrorIs(t, err, settings.ErrInvalidDefinition, "key=%q", k)
	}

	// 命名空间与键首段不匹配
	mismatch := testDemoSetting
	mismatch.Namespace = "other"
	_, err = settings.NewRegistry(mismatch)
	require.ErrorIs(t, err, settings.ErrInvalidDefinition)

	// 非法类型与读模式
	badType := testDemoSetting
	badType.Type = settingsv1.ValueType_VALUE_TYPE_UNSPECIFIED
	_, err = settings.NewRegistry(badType)
	require.ErrorIs(t, err, settings.ErrInvalidDefinition)

	badMode := testDemoSetting
	badMode.DefaultReadMode = settings.ReadUnspecified
	_, err = settings.NewRegistry(badMode)
	require.ErrorIs(t, err, settings.ErrInvalidDefinition)

	// 保留键前缀大小写和空白变体识别
	for _, raw := range []string{
		"settings.vpn.subscription.operator_grant_enabled",
		"SETTINGS.foo",
		"  \tSeTtInGs.bar ",
		"\nsettings.baz",
	} {
		require.True(t, settings.IsReservedParamKey(raw), "expected reserved: %q", raw)
	}
	require.False(t, settings.IsReservedParamKey("account.initPassword"))
	require.False(t, settings.IsReservedParamKey("my.settings.key"))

	// 严格布尔存储解析
	v, err := settings.ParseBoolStorageValue("true")
	require.NoError(t, err)
	require.True(t, v)
	v, err = settings.ParseBoolStorageValue("false")
	require.NoError(t, err)
	require.False(t, v)
	for _, invalidRaw := range []string{"", "1", "0", "TRUE", "False", " true ", "yes"} {
		_, err = settings.ParseBoolStorageValue(invalidRaw)
		require.ErrorIs(t, err, settings.ErrInvalidData, "raw=%q", invalidRaw)
	}
}

type stubSettingsRPC struct {
	settingsv1.SettingsServiceClient
	runtimeFn func(context.Context, *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error)
	managedFn func(context.Context, *settingsv1.GetManagedSettingRequest) (*settingsv1.GetManagedSettingResponse, error)
	updateFn  func(context.Context, *settingsv1.UpdateManagedSettingRequest) (*settingsv1.UpdateManagedSettingResponse, error)
}

func (s *stubSettingsRPC) GetRuntimeSetting(ctx context.Context, req *settingsv1.GetRuntimeSettingRequest, _ ...grpc.CallOption) (*settingsv1.GetRuntimeSettingResponse, error) {
	return s.runtimeFn(ctx, req)
}

func (s *stubSettingsRPC) GetManagedSetting(ctx context.Context, req *settingsv1.GetManagedSettingRequest, _ ...grpc.CallOption) (*settingsv1.GetManagedSettingResponse, error) {
	return s.managedFn(ctx, req)
}

func (s *stubSettingsRPC) UpdateManagedSetting(ctx context.Context, req *settingsv1.UpdateManagedSettingRequest, _ ...grpc.CallOption) (*settingsv1.UpdateManagedSettingResponse, error) {
	return s.updateFn(ctx, req)
}

func TestClientBoolSemanticsAndErrorMapping(t *testing.T) {
	ctx := testActorCtx(t, "100001", 7)
	stub := &stubSettingsRPC{}
	client := settings.NewClient(stub, settings.ClientConfig{})

	// 1. 缺省值 vs 显式 false 区分
	stub.runtimeFn = func(_ context.Context, req *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
		require.Equal(t, settings.ReadAuthoritative, req.GetReadMode())
		return &settingsv1.GetRuntimeSettingResponse{
			Record: &settingsv1.SettingRecord{
				Key:       vpnv1.KeyOperatorGrantEnabled,
				ValueType: settings.TypeBool,
				Source:    settings.SourceDefault,
				Version:   0,
				Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: true},
			},
		}, nil
	}
	res, err := client.GetBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadUnspecified)
	require.NoError(t, err)
	require.True(t, res.Value)
	require.Equal(t, settings.SourceDefault, res.Source)
	require.Equal(t, int64(0), res.Version)

	stub.runtimeFn = func(_ context.Context, req *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
		require.Equal(t, settings.ReadCached, req.GetReadMode())
		return &settingsv1.GetRuntimeSettingResponse{
			Record: &settingsv1.SettingRecord{
				Key:       vpnv1.KeyOperatorGrantEnabled,
				ValueType: settings.TypeBool,
				Source:    settings.SourceExplicit,
				Version:   3,
				Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: false},
				UpdatedAt: "2026-11-23T12:00:00Z",
				UpdatedBy: 7,
			},
		}, nil
	}
	res, err = client.GetBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.False(t, res.Value)
	require.Equal(t, settings.SourceExplicit, res.Source)
	require.Equal(t, int64(3), res.Version)

	// 2. 损坏响应（缺失值、默认来源但版本非零、显式来源但版本为 0、默认来源返回值与定义不符）
	corruptRecords := []*settingsv1.SettingRecord{
		nil,
		{Key: vpnv1.KeyOperatorGrantEnabled, ValueType: settings.TypeBool, Source: settings.SourceDefault},
		{Key: vpnv1.KeyOperatorGrantEnabled, ValueType: settings.TypeBool, Source: settings.SourceDefault, Version: 1, Value: &settingsv1.SettingRecord_BoolValue{BoolValue: true}},
		{Key: vpnv1.KeyOperatorGrantEnabled, ValueType: settings.TypeBool, Source: settings.SourceDefault, Version: 0, Value: &settingsv1.SettingRecord_BoolValue{BoolValue: false}},
		{Key: vpnv1.KeyOperatorGrantEnabled, ValueType: settings.TypeBool, Source: settings.SourceExplicit, Version: 0, Value: &settingsv1.SettingRecord_BoolValue{BoolValue: false}},
		{Key: "other.key", ValueType: settings.TypeBool, Source: settings.SourceExplicit, Version: 1, Value: &settingsv1.SettingRecord_BoolValue{BoolValue: true}},
	}
	for i, bad := range corruptRecords {
		stub.runtimeFn = func(context.Context, *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
			return &settingsv1.GetRuntimeSettingResponse{Record: bad}, nil
		}
		_, err = client.GetBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
		require.ErrorIs(t, err, settings.ErrInvalidData, "case=%d", i)
	}

	// 3. 本地校验与错误映射
	_, err = client.GetBool(tenant.WithTenant(t.Context(), "100001"), vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrUnauthenticated)

	mismatchCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100002"), &jwt.BladeClaims{TenantID: "100001", UserID: 7})
	_, err = client.GetBool(mismatchCtx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrPermissionDenied)

	authoritativeOnly := testDemoSetting
	authoritativeOnly.AllowedReadModes = []settings.ReadMode{settings.ReadAuthoritative}
	authoritativeOnly.DefaultReadMode = settings.ReadAuthoritative
	_, err = client.GetBool(ctx, authoritativeOnly, settings.ReadCached)
	require.ErrorIs(t, err, settings.ErrReadModeNotAllowed)

	wrongType := testDemoSetting
	wrongType.Type = settingsv1.ValueType_VALUE_TYPE_UNSPECIFIED
	_, err = client.GetBool(ctx, wrongType, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrInvalidDefinition)

	for _, tc := range []struct {
		rpcErr error
		want   error
	}{
		{xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "bad")), settings.ErrInvalidData},
		{xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, "stale")), settings.ErrVersionConflict},
		{xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, "down")), settings.ErrUnavailable},
		{status.Error(codes.PermissionDenied, "denied"), settings.ErrPermissionDenied},
		{status.Error(codes.Unauthenticated, "unauth"), settings.ErrUnauthenticated},
		{status.Error(codes.DeadlineExceeded, "timeout"), settings.ErrTimeout},
		{context.DeadlineExceeded, settings.ErrTimeout},
		{status.Error(codes.Unavailable, "offline"), settings.ErrUnavailable},
		{errors.New("transport error"), settings.ErrUnavailable},
	} {
		stub.runtimeFn = func(context.Context, *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
			return nil, tc.rpcErr
		}
		_, err = client.GetBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
		require.ErrorIs(t, err, tc.want)
	}

	// 4. 管理读写及期望版本
	stub.managedFn = func(_ context.Context, req *settingsv1.GetManagedSettingRequest) (*settingsv1.GetManagedSettingResponse, error) {
		require.Equal(t, settings.ReadCached, req.GetReadMode())
		return &settingsv1.GetManagedSettingResponse{
			Record: &settingsv1.SettingRecord{
				Key:       vpnv1.KeyOperatorGrantEnabled,
				ValueType: settings.TypeBool,
				Source:    settings.SourceDefault,
				Version:   0,
				Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: true},
			},
		}, nil
	}
	managedClient := settings.NewClient(stub, settings.ClientConfig{})
	_, err = managedClient.GetManagedBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)

	stub.updateFn = func(_ context.Context, req *settingsv1.UpdateManagedSettingRequest) (*settingsv1.UpdateManagedSettingResponse, error) {
		require.Equal(t, int64(0), req.GetExpectedVersion())
		require.False(t, req.GetBoolValue())
		return &settingsv1.UpdateManagedSettingResponse{
			Record: &settingsv1.SettingRecord{
				Key:       req.GetKey(),
				ValueType: settings.TypeBool,
				Source:    settings.SourceExplicit,
				Version:   1,
				Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: false},
			},
		}, nil
	}
	updated, err := managedClient.UpdateManagedBool(ctx, vpnv1.OperatorGrantEnabled, false, 0)
	require.NoError(t, err)
	require.False(t, updated.Value)
	require.Equal(t, int64(1), updated.Version)
}

type loopbackNamespaceServer struct {
	settingsv1.UnimplementedSettingsServiceServer
	reg      *settings.Registry
	policies map[string]rpc.ServiceCallerPolicy
}

func (s *loopbackNamespaceServer) GetRuntimeSetting(ctx context.Context, req *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
	def, ok := s.reg.Lookup(req.GetKey())
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "unknown setting key")
	}
	if _, _, err := rpc.AuthorizeServiceNamespace(ctx, def.Namespace, s.policies); err != nil {
		return nil, err
	}
	val := def.DefaultBool
	return &settingsv1.GetRuntimeSettingResponse{
		Record: &settingsv1.SettingRecord{
			Key:       def.Key,
			ValueType: def.Type,
			Source:    settings.SourceDefault,
			Version:   0,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: val},
		},
	}, nil
}

func TestLoopbackRPCNamespaceIsolation(t *testing.T) {
	reg, err := settings.NewRegistry(vpnv1.OperatorGrantEnabled, vpnv1.CommerceFulfillmentEnabled, testDemoSetting)
	require.NoError(t, err)

	rules := []rpctest.TestMachineRule{{
		Target:   "system",
		Methods:  []string{"/settings.v1.SettingsService/GetRuntimeSetting"},
		Scope:    "blade.rpc.system.runtime-settings",
		Callers:  []string{"vpn", "demo"},
		Identity: "either",
	}}
	issuer := rpctest.NewTestMachineIssuer(t, "vpn", "demo", "system")

	policies := map[string]rpc.ServiceCallerPolicy{
		"service-vpn": {
			Caller:            "service-vpn",
			AllowedNamespaces: map[string]struct{}{"vpn": {}},
		},
		"service-demo": {
			Caller:            "service-demo",
			AllowedNamespaces: map[string]struct{}{"demo": {}},
		},
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := rpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "system", rules)))
	settingsv1.RegisterSettingsServiceServer(srv, &loopbackNamespaceServer{reg: reg, policies: policies})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	dialCaller := func(caller string) *settings.Client {
		conn, dialErr := rpc.DialWithConfig(
			rpc.ClientConfig{Target: lis.Addr().String(), Timeout: 2000, DisableBreaker: true},
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, caller, "system", rules)),
		)
		require.NoError(t, dialErr)
		t.Cleanup(func() { _ = conn.Close() })
		return settings.NewClientFromConn(conn, settings.ClientConfig{})
	}
	vpnClient := dialCaller("vpn")
	demoClient := dialCaller("demo")
	rawConn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: lis.Addr().String(), Timeout: 2000, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawConn.Close() })
	unauthClient := settings.NewClientFromConn(rawConn, settings.ClientConfig{})

	ctx := testActorCtx(t, "100001", 11)

	// 无机器令牌拒绝
	_, err = unauthClient.GetBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrUnauthenticated)

	resVPN, err := vpnClient.GetBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.NoError(t, err)
	require.True(t, resVPN.Value)
	require.Equal(t, settings.SourceDefault, resVPN.Source)

	resDemo, err := demoClient.GetBool(ctx, testDemoSetting, settings.ReadCached)
	require.NoError(t, err)
	require.False(t, resDemo.Value)
	require.Equal(t, settings.SourceDefault, resDemo.Source)

	// 跨命名空间读取被拒绝
	_, err = vpnClient.GetBool(ctx, testDemoSetting, settings.ReadCached)
	require.ErrorIs(t, err, settings.ErrPermissionDenied)
	_, err = demoClient.GetBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrPermissionDenied)

	// 超时验证
	expiredCtx, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Millisecond))
	defer cancel()
	_, err = vpnClient.GetBool(expiredCtx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrTimeout)
}

func TestMachineBoolExplicitTenant(t *testing.T) {
	def := vpnv1.CommerceFulfillmentEnabled
	reg, err := settings.NewRegistry(def)
	require.NoError(t, err)
	rules := []rpctest.TestMachineRule{{
		Target:   "system",
		Methods:  []string{"/settings.v1.SettingsService/GetRuntimeSetting"},
		Scope:    "blade.rpc.system.runtime-settings",
		Callers:  []string{"vpn"},
		Identity: "either",
	}}
	issuer := rpctest.NewTestMachineIssuer(t, "vpn", "system")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	rpcServer := rpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "system", rules)))
	settingsv1.RegisterSettingsServiceServer(rpcServer, &loopbackNamespaceServer{
		reg: reg,
		policies: map[string]rpc.ServiceCallerPolicy{"service-vpn": {
			Caller:            "service-vpn",
			AllowedNamespaces: map[string]struct{}{"vpn": {}},
			AllowedTenants:    map[string]struct{}{tenant.DefaultTenantID: {}},
		}},
	})
	go func() { _ = rpcServer.Serve(lis) }()
	t.Cleanup(rpcServer.Stop)
	conn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: lis.Addr().String(), Timeout: 1000, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "vpn", "system", rules)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := settings.NewClientFromConn(conn, settings.ClientConfig{})
	ctx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	res, err := client.GetServiceBool(ctx, def, settings.ReadUnspecified)
	require.NoError(t, err)
	require.True(t, res.Value)
	require.Equal(t, settings.SourceDefault, res.Source)
	for _, missing := range []context.Context{nil, t.Context(), tenant.WithTenant(t.Context(), "   ")} {
		_, err := client.GetServiceBool(missing, def, settings.ReadAuthoritative)
		require.ErrorIs(t, err, settings.ErrUnauthenticated)
	}
	for _, key := range []string{rpc.MetadataUserID, rpc.MetadataDeptID, rpc.MetadataRoleID, rpc.MetadataRoleName, rpc.MetadataAccount, rpc.MetadataUserName, rpc.MetadataNickName} {
		for _, values := range [][]string{nil, {""}, {"1", "1"}} {
			_, err := client.GetServiceBool(metadata.NewOutgoingContext(ctx, metadata.MD{key: values}), def, settings.ReadAuthoritative)
			require.ErrorIs(t, err, settings.ErrUnauthenticated, "%s: %v", key, values)
		}
	}
	_, err = client.GetServiceBool(testActorCtx(t, tenant.DefaultTenantID, 11), def, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrUnauthenticated)
	_, err = client.GetServiceBool(ctx, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrPermissionDenied)
	_, err = client.GetServiceBool(ctx, def, settings.ReadMode(99))
	require.ErrorIs(t, err, settings.ErrReadModeNotAllowed)
	_, err = client.GetBool(ctx, def, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrUnauthenticated)
}

func TestRuntimeSettingsConfig_ResolveCaller(t *testing.T) {
	require.Equal(t, "service-commerce", (settings.RuntimeSettingsConfig{}).ResolveCaller("service-commerce"))
	require.Equal(t, "service-vpn", (settings.RuntimeSettingsConfig{Caller: "   "}).ResolveCaller("service-vpn"))
	require.Equal(t, "custom-caller", (settings.RuntimeSettingsConfig{Caller: " custom-caller "}).ResolveCaller("service-vpn"))
}
