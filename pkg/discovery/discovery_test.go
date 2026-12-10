package discovery

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client/naming_cache"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/serviceconfig"
)

// mockNamingClient 模拟 Nacos Naming 客户端用于单元测试
type mockNamingClient struct {
	naming_client.INamingClient
	registered                  []vo.RegisterInstanceParam
	deregistered                []vo.DeregisterInstanceParam
	instances                   []model.Instance
	subscribed                  *vo.SubscribeParam
	subscribeErr                error
	queries                     atomic.Int32
	queryErr                    error
	invalidQueries              int
	callbacks                   *naming_cache.SubscribeCallback
	unsubscribed                []*vo.SubscribeParam
	removedServiceSubscriptions int
}

func (m *mockNamingClient) RegisterInstance(param vo.RegisterInstanceParam) (bool, error) {
	m.registered = append(m.registered, param)
	return true, nil
}

func (m *mockNamingClient) DeregisterInstance(param vo.DeregisterInstanceParam) (bool, error) {
	m.deregistered = append(m.deregistered, param)
	return true, nil
}

func (m *mockNamingClient) SelectAllInstances(param vo.SelectAllInstancesParam) ([]model.Instance, error) {
	q := int(m.queries.Add(1))
	if q <= m.invalidQueries {
		return nil, m.queryErr
	}
	return m.instances, nil
}

func (m *mockNamingClient) Subscribe(param *vo.SubscribeParam) error {
	m.subscribed = param
	if m.callbacks != nil {
		m.callbacks.AddCallbackFunc(param.ServiceName, "", naming_cache.NewSubscribeCallbackFuncWrapper(naming_cache.NewClusterSelector(param.Clusters), &param.SubscribeCallback))
	}
	return m.subscribeErr
}

func (m *mockNamingClient) Unsubscribe(param *vo.SubscribeParam) error {
	m.subscribed = nil
	m.unsubscribed = append(m.unsubscribed, param)
	if m.callbacks != nil {
		m.callbacks.RemoveCallbackFunc(param.ServiceName, "", naming_cache.NewSubscribeCallbackFuncWrapper(naming_cache.NewClusterSelector(param.Clusters), &param.SubscribeCallback))
		if !m.callbacks.IsSubscribed(param.ServiceName, "") {
			m.removedServiceSubscriptions++
		}
	}
	return nil
}

func TestNacosRegistry_RegisterAndDeregister(t *testing.T) {
	mockCli := &mockNamingClient{}
	reg := NewNacosRegistryWithClient(mockCli)

	inst := Instance{
		ServiceName: "service-auth",
		IP:          "127.0.0.1",
		Port:        9001,
		Metadata: map[string]string{
			"version": "1.0.0",
		},
	}

	// 1. 注册实例
	err := reg.Register(context.Background(), inst)
	require.NoError(t, err)
	require.Len(t, mockCli.registered, 1)
	assert.Equal(t, "service-auth", mockCli.registered[0].ServiceName)
	assert.Equal(t, "127.0.0.1", mockCli.registered[0].Ip)
	assert.Equal(t, uint64(9001), mockCli.registered[0].Port)
	assert.Equal(t, "DEFAULT_GROUP", mockCli.registered[0].GroupName)

	// 2. 注销实例
	err = reg.Deregister(context.Background(), inst)
	require.NoError(t, err)
	require.Len(t, mockCli.deregistered, 1)
	assert.Equal(t, "service-auth", mockCli.deregistered[0].ServiceName)
	assert.Equal(t, "127.0.0.1", mockCli.deregistered[0].Ip)
	assert.Equal(t, uint64(9001), mockCli.deregistered[0].Port)
}

// TestParseAddressAndPort 验证监听地址拆分不依赖操作系统的出站路由。
func TestParseAddressAndPort(t *testing.T) {
	// 指定具体 IP 和端口
	ip, port, err := ParseAddressAndPort("192.168.1.100:9090")
	require.NoError(t, err)
	assert.Equal(t, "192.168.1.100", ip)
	assert.Equal(t, uint64(9090), port)

	// 通配地址原样交给注册地址策略。
	ip2, port2, err := ParseAddressAndPort("0.0.0.0:8080")
	require.NoError(t, err)
	assert.Equal(t, "0.0.0.0", ip2)
	assert.Equal(t, uint64(8080), port2)

	// 错误格式
	_, _, err = ParseAddressAndPort("invalid_address")
	assert.Error(t, err)
	for _, invalid := range []string{":0", ":65536"} {
		_, _, err := ParseAddressAndPort(invalid)
		assert.Error(t, err)
	}
}

// mockClientConn 模拟 gRPC resolver.ClientConn
type mockClientConn struct {
	mu    sync.Mutex
	state resolver.State
	errs  []error
}

func (m *mockClientConn) UpdateState(state resolver.State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = state
	return nil
}

func (m *mockClientConn) ReportError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.errs = append(m.errs, err)
}

func (m *mockClientConn) NewAddress(addresses []resolver.Address) {}

func (m *mockClientConn) ParseServiceConfig(serviceConfigJSON string) *serviceconfig.ParseResult {
	return &serviceconfig.ParseResult{}
}

// TestNacosResolver_ResolveAndSubscribe 验证实例变化及最后一个实例下线会更新解析状态。
func TestNacosResolver_ResolveAndSubscribe(t *testing.T) {
	mockCli := &mockNamingClient{
		instances: []model.Instance{
			{
				Ip:      "10.0.0.1",
				Port:    9001,
				Healthy: true,
				Enable:  true,
				Weight:  1.0,
			},
			{
				Ip:      "10.0.0.2",
				Port:    9002,
				Healthy: false, // 不健康实例应被自动过滤
				Enable:  true,
				Weight:  1.0,
			},
		},
	}

	builder := NewNacosResolverBuilder(mockCli, "DEFAULT_GROUP")
	assert.Equal(t, SchemeNacos, builder.Scheme())

	mockCC := &mockClientConn{}
	parsedURL, err := url.Parse("nacos:///service-auth")
	require.NoError(t, err)
	target := resolver.Target{
		URL: *parsedURL,
	}

	r, err := builder.Build(target, mockCC, resolver.BuildOptions{})
	require.NoError(t, err)
	defer r.Close()

	// 校验过滤后的健康地址只有 10.0.0.1:9001
	require.Len(t, mockCC.state.Addresses, 1)
	assert.Equal(t, "10.0.0.1:9001", mockCC.state.Addresses[0].Addr)

	// 模拟触发 Nacos 实例变动回调
	require.NotNil(t, mockCli.subscribed)
	mockCli.subscribed.SubscribeCallback(nil, nil)
	require.Empty(t, mockCC.state.Addresses)

	mockCli.subscribed.SubscribeCallback([]model.Instance{
		{
			Ip:      "10.0.0.3",
			Port:    9003,
			Healthy: true,
			Enable:  true,
			Weight:  1.0,
		},
	}, nil)

	// 校验地址变更为 10.0.0.3:9003
	require.Len(t, mockCC.state.Addresses, 1)
	assert.Equal(t, "10.0.0.3:9003", mockCC.state.Addresses[0].Addr)
}

// TestNacosResolverUnsubscribesOriginalCallback 验证两个连接和 SDK 回调表的退订行为。
func TestNacosResolverUnsubscribesOriginalCallback(t *testing.T) {
	client := &mockNamingClient{callbacks: naming_cache.NewSubscribeCallback()}
	builder := NewNacosResolverBuilder(client, "RELEASE")
	target := resolver.Target{URL: url.URL{Scheme: SchemeNacos, Path: "/service-system"}}
	first, second := &mockClientConn{}, &mockClientConn{}
	r1, err := builder.Build(target, first, resolver.BuildOptions{})
	require.NoError(t, err)
	t.Cleanup(r1.Close)
	param1 := client.subscribed
	r2, err := builder.Build(target, second, resolver.BuildOptions{})
	require.NoError(t, err)
	t.Cleanup(r2.Close)
	param2 := client.subscribed
	require.Equal(t, "RELEASE", param2.GroupName)

	r1.Close()
	r1.Close()
	instances := []model.Instance{{Ip: "10.0.0.1", Port: 9002, Healthy: true, Enable: true, Weight: 1}}
	param1.SubscribeCallback(instances, nil)
	client.callbacks.ServiceChanged("service-system", &model.Service{Hosts: instances})
	require.Empty(t, first.state.Addresses)
	require.Len(t, second.state.Addresses, 1)
	require.True(t, client.callbacks.IsSubscribed("service-system", ""))
	require.Zero(t, client.removedServiceSubscriptions)

	r2.Close()
	require.False(t, client.callbacks.IsSubscribed("service-system", ""))
	require.Equal(t, 1, client.removedServiceSubscriptions)
	require.Len(t, client.unsubscribed, 2)
	require.Same(t, param1, client.unsubscribed[0])
	require.Same(t, param2, client.unsubscribed[1])
}

// TestNacosResolverIsScopedToApplicationRPC 避免 SDK 的 nacos:9848 连接被业务解析器拦截。
func TestNacosResolverIsScopedToApplicationRPC(t *testing.T) {
	previous := processResolver.Load()
	t.Cleanup(func() { processResolver.Store(previous) })
	RegisterNacosResolver(&mockNamingClient{}, "RELEASE")
	require.NotNil(t, NacosResolver())
	require.Nil(t, resolver.Get(SchemeNacos))
}

// TestNacosResolverRecoversAfterInitialFailure 验证初次订阅和查询失败后可用同一回调恢复。
func TestNacosResolverRecoversAfterInitialFailure(t *testing.T) {
	initialErr := errors.New("Nacos unavailable")
	client := &mockNamingClient{
		subscribeErr: initialErr, queryErr: initialErr, invalidQueries: 1,
		instances: []model.Instance{{Ip: "10.0.0.2", Port: 9002, Healthy: true, Enable: true, Weight: 1}},
	}
	cc := &mockClientConn{}
	target := resolver.Target{URL: url.URL{Scheme: SchemeNacos, Path: "/service-system"}}
	r, err := NewNacosResolverBuilder(client, "").Build(target, cc, resolver.BuildOptions{})
	require.NoError(t, err)
	t.Cleanup(r.Close)
	require.Eventually(t, func() bool {
		cc.mu.Lock()
		defer cc.mu.Unlock()
		return len(cc.state.Addresses) == 1 && len(cc.errs) == 2
	}, 4*time.Second, 20*time.Millisecond)
}

func TestNacosResolver_DoesNotSpinWhenHealthyAndResolvesImmediately(t *testing.T) {
	client := &mockNamingClient{
		instances: []model.Instance{{Ip: "10.0.0.1", Port: 9001, Healthy: true, Enable: true, Weight: 1}},
	}
	cc := &mockClientConn{}
	target := resolver.Target{URL: url.URL{Scheme: SchemeNacos, Path: "/service-auth"}}
	r, err := NewNacosResolverBuilder(client, "").Build(target, cc, resolver.BuildOptions{})
	require.NoError(t, err)
	t.Cleanup(r.Close)

	// 健康态下不应存在每秒空转轮询；等待 1.2s 后 SelectAllInstances 仍应保持初始 1 次。
	time.Sleep(1200 * time.Millisecond)
	assert.Equal(t, int32(1), client.queries.Load())

	// 主动 ResolveNow 应立即触发解析而无需等待 1s tick。
	r.ResolveNow(resolver.ResolveNowOptions{})
	require.Eventually(t, func() bool {
		return client.queries.Load() == 2
	}, 200*time.Millisecond, 5*time.Millisecond)
}
