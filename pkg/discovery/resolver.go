// Package discovery 提供微服务实例的注册、注销与服务发现功能，基于 Nacos 注册中心实现。
package discovery

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"google.golang.org/grpc/resolver"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/logger"
)

// SchemeNacos 定义 Nacos Resolver 的 URI Schema。
const SchemeNacos = "nacos"

// ServiceName 根据逻辑服务名推导 Nacos 注册和寻址共同使用的名称。
func ServiceName(logicalName string) string { return "service-" + logicalName }

// nacosResolverBuilder 实现 gRPC 标准 resolver.Builder 接口。
type nacosResolverBuilder struct {
	client naming_client.INamingClient
	group  string
	// SDK 回调表的添加、移除和最后一条订阅判定需要串行执行。
	mu sync.Mutex
}

// NewNacosResolverBuilder 创建并返回一个 Nacos Resolver Builder。
func NewNacosResolverBuilder(client naming_client.INamingClient, group string) resolver.Builder {
	return newNacosResolverBuilder(client, group)
}

func newNacosResolverBuilder(client naming_client.INamingClient, group string) *nacosResolverBuilder {
	if group == "" {
		group = config.DefaultGroup
	}
	return &nacosResolverBuilder{
		client: client,
		group:  group,
	}
}

// Build 构建 Nacos 动态服务发现 Resolver。
func (b *nacosResolverBuilder) Build(target resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	serviceName := target.Endpoint()
	if serviceName == "" {
		return nil, fmt.Errorf("Nacos Target 缺少服务名")
	}

	r := &nacosResolver{
		builder: b,
		cc:      cc,
		refresh: make(chan struct{}, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	r.subscription = &vo.SubscribeParam{
		ServiceName:       serviceName,
		GroupName:         b.group,
		SubscribeCallback: r.onChange,
	}
	b.mu.Lock()
	err := b.client.Subscribe(r.subscription)
	b.mu.Unlock()
	if err != nil {
		// SDK 即使订阅失败也会保留回调，随后由重连或主动查询恢复订阅。
		cc.ReportError(fmt.Errorf("订阅 Nacos 服务 %s: %w", serviceName, err))
	}
	retry := !r.resolve()
	go r.watch(retry)
	return r, nil
}

// Scheme 返回 "nacos"
func (b *nacosResolverBuilder) Scheme() string {
	return SchemeNacos
}

// nacosResolver 实现 gRPC resolver.Resolver 接口。
type nacosResolver struct {
	builder      *nacosResolverBuilder
	cc           resolver.ClientConn
	subscription *vo.SubscribeParam
	refresh      chan struct{}
	stop         chan struct{}
	done         chan struct{}
	closeOnce    sync.Once
	mu           sync.Mutex
	closed       bool
	revision     uint64
}

// ResolveNow 主动触发一次地址解析。
func (r *nacosResolver) ResolveNow(resolver.ResolveNowOptions) {
	select {
	case r.refresh <- struct{}{}:
	default:
	}
}

// Close 关闭 Resolver 并取消事件订阅。
func (r *nacosResolver) Close() {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		close(r.stop)
		<-r.done

		r.builder.mu.Lock()
		err := r.builder.client.Unsubscribe(r.subscription)
		r.builder.mu.Unlock()
		if err != nil {
			logger.Component("discovery.resolver").Error(context.Background(), "nacos unsubscribe failed",
				logger.Event("discovery.resolver.unsubscribe.failed"),
				logger.String("target_service", r.subscription.ServiceName),
				logger.Err(err),
			)
		}
	})
}

func (r *nacosResolver) watch(retry bool) {
	defer close(r.done)
	var timer *time.Timer
	var timerC <-chan time.Time
	resetTimer := func() {
		if timer == nil {
			timer = time.NewTimer(time.Second)
		} else {
			timer.Reset(time.Second)
		}
		timerC = timer.C
	}
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerC = nil
		}
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	if retry {
		resetTimer()
	}

	for {
		select {
		case <-r.stop:
			return
		case <-r.refresh:
			stopTimer()
			retry = !r.resolve()
			if retry {
				resetTimer()
			}
		case <-timerC:
			timerC = nil
			retry = !r.resolve()
			if retry {
				resetTimer()
			}
		}
	}
}

func (r *nacosResolver) resolve() bool {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return true
	}
	revision := r.revision
	r.mu.Unlock()

	// SelectAllInstances 将空服务视为正常状态，也能在初次订阅失败时重新查询。
	r.builder.mu.Lock()
	instances, err := r.builder.client.SelectAllInstances(vo.SelectAllInstancesParam{
		ServiceName: r.subscription.ServiceName,
		GroupName:   r.subscription.GroupName,
	})
	r.builder.mu.Unlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed && r.revision == revision {
		r.publish(instances, err)
	}
	return err == nil
}

func (r *nacosResolver) onChange(instances []model.Instance, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed {
		r.revision++
		r.publish(instances, err)
	}
}

func (r *nacosResolver) publish(instances []model.Instance, err error) {
	if err != nil {
		r.cc.ReportError(fmt.Errorf("解析 Nacos 服务 %s: %w", r.subscription.ServiceName, err))
		return
	}

	var addrs []resolver.Address
	for _, inst := range instances {
		if !inst.Healthy || !inst.Enable || inst.Weight <= 0 {
			continue
		}
		addr := net.JoinHostPort(inst.Ip, strconv.FormatUint(inst.Port, 10))
		addrs = append(addrs, resolver.Address{
			Addr:       addr,
			ServerName: r.subscription.ServiceName,
		})
	}

	if err := r.cc.UpdateState(resolver.State{Addresses: addrs}); err != nil && len(addrs) > 0 {
		logger.Component("discovery.resolver").Error(context.Background(), "grpc resolver update state failed",
			logger.Event("discovery.resolver.update_state.failed"),
			logger.String("target_service", r.subscription.ServiceName),
			logger.Err(err),
		)
	}
}

var processResolver atomic.Pointer[nacosResolverBuilder]

// RegisterNacosResolver 配置业务 RPC 使用的进程共享解析器。
func RegisterNacosResolver(client naming_client.INamingClient, group string) {
	processResolver.Store(newNacosResolverBuilder(client, group))
}

// NacosResolver 返回业务 RPC 的解析器，供连接单独装配。
func NacosResolver() resolver.Builder {
	if registered := processResolver.Load(); registered != nil {
		return registered
	}
	return nil
}
