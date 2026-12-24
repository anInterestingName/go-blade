// Package svc 验证组件启停与初始化失败，不访问现有业务环境。
package svc

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/lock"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/config"
	"gorm.io/gorm"
)

func runtimeConfig(t *testing.T) config.Config {
	t.Helper()
	c := config.Config{OperatingTenantID: "shop"}
	c.DB.DSN = "postgres://fixture@localhost/isolated"
	c.RpcServer.ListenOn = "127.0.0.1:0"
	c.System.Target = "127.0.0.1:1"
	return c
}

// TestMinimalModeDoesNotCreateRedisBrokerOrRelay 验证对应边界的成功、拒绝或恢复行为。
func TestMinimalModeDoesNotCreateRedisBrokerOrRelay(t *testing.T) {
	c := runtimeConfig(t)
	// 零值开关也必须关闭，不能沿用公共 MQ 的兼容性自动开启规则。
	calledRedis, calledMQ := false, false
	d := dependencies{
		openDB:    func(database.Config) (*gorm.DB, error) { return gorm.Open(sqlite.Open(":memory:"), &gorm.Config{}) },
		initRedis: func(redis.Config) error { calledRedis = true; return nil },
		newBroker: func(mq.Config) (mq.Broker, error) { calledMQ = true; return nil, nil },
	}
	s, err := newServiceContext(context.Background(), c, d)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if calledRedis || calledMQ || s.Broker != nil || s.OutboxRunner != nil || s.Relay != nil {
		t.Fatal("disabled optional component initialized")
	}
	// MQ 关闭时启停与即时刷盘均应安全空操作。
	s.StartOutboxRelay(context.Background())
	if s.Relay != nil {
		t.Fatal("disabled MQ started outbox relay")
	}
	s.FlushOutboxOnce(context.Background())
	s.StopOutboxRelay()
	d.openDB = func(database.Config) (*gorm.DB, error) { return nil, errors.New("secret DSN") }
	if _, err := newServiceContext(context.Background(), c, d); err == nil || err.Error() != "commerce PostgreSQL initialization failed" {
		t.Fatal(err)
	}
	for _, mutate := range []func(*config.Config){func(c *config.Config) { c.OperatingTenantID = "" }, func(c *config.Config) { c.DB.DSN = "" }, func(c *config.Config) { c.System.Target = "" }} {
		bad := c
		mutate(&bad)
		if bad.Validate() == nil {
			t.Fatal("incomplete config accepted")
		}
	}
}

// TestExplicitMQInitializationFailureCannotFallBack 验证对应边界的成功、拒绝或恢复行为。
func TestExplicitMQInitializationFailureCannotFallBack(t *testing.T) {
	c := runtimeConfig(t)
	enabled := true
	c.Redis.Enabled = &enabled
	c.Redis.Host = "127.0.0.1:6379"
	c.MQ.Enabled = &enabled
	c.MQ.Driver = mq.DriverRedis
	d := dependencies{
		openDB:    func(database.Config) (*gorm.DB, error) { return gorm.Open(sqlite.Open(":memory:"), &gorm.Config{}) },
		initRedis: func(redis.Config) error { return nil },
		pingRedis: func(context.Context) error { return nil },
		newBroker: func(mq.Config) (mq.Broker, error) { return nil, errors.New("broker down") },
	}
	if _, err := newServiceContext(context.Background(), c, d); err == nil || err.Error() != "commerce MQ initialization failed" {
		t.Fatal(err)
	}
	c.MQ.Driver = mq.DriverAuto
	if c.Validate() == nil {
		t.Fatal("automatic in-memory fallback accepted")
	}
	c.MQ.Driver = mq.DriverKafka
	if c.Validate() == nil {
		t.Fatal("unregistered kafka driver accepted")
	}
}

// TestInlinePaymentKeyringInitialization 验证 Nacos 内联支付密钥环可初始化加密引擎，且拒绝空配置或与文件混用。
func TestInlinePaymentKeyringInitialization(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32))
	c := runtimeConfig(t)
	c.PaymentKeyring = &config.PaymentKeyringConfig{Active: "k1", Keys: map[string]string{"k1": key}}
	d := dependencies{
		openDB: func(database.Config) (*gorm.DB, error) { return gorm.Open(sqlite.Open(":memory:"), &gorm.Config{}) },
	}
	s, err := newServiceContext(context.Background(), c, d)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if s.Payment.Keys == nil {
		t.Fatal("inline payment keyring was not initialized")
	}

	emptyInline := runtimeConfig(t)
	emptyInline.PaymentKeyring = &config.PaymentKeyringConfig{}
	if _, err := newServiceContext(context.Background(), emptyInline, d); err == nil {
		t.Fatal("empty inline payment keyring accepted")
	}

	conflict := c
	conflict.PaymentKeyringFile = "/run/commerce/payment-keyring.yaml"
	if _, err := newServiceContext(context.Background(), conflict, d); err == nil {
		t.Fatal("combined payment keyring sources accepted")
	}
}

// TestDeskRefundNotifierInitialization 验证配置 Desk 上游时自动装配 DeskRefundNotifier，未配置时保持 nil。
func TestDeskRefundNotifierInitialization(t *testing.T) {
	c := runtimeConfig(t)
	d := dependencies{
		openDB: func(database.Config) (*gorm.DB, error) { return gorm.Open(sqlite.Open(":memory:"), &gorm.Config{}) },
	}
	withoutDesk, err := newServiceContext(context.Background(), c, d)
	if err != nil {
		t.Fatal(err)
	}
	if withoutDesk.Desk != nil || withoutDesk.RefundNotifier != nil {
		_ = withoutDesk.Close(context.Background())
		t.Fatal("expected nil Desk and RefundNotifier when Desk upstream is omitted")
	}
	_ = withoutDesk.Close(context.Background())

	c.Desk = &rpc.ClientConfig{Target: "127.0.0.1:2"}
	withDesk, err := newServiceContext(context.Background(), c, d)
	if err != nil {
		t.Fatal(err)
	}
	defer withDesk.Close(context.Background())
	if withDesk.Desk == nil || withDesk.RefundNotifier == nil {
		t.Fatal("expected non-nil Desk and RefundNotifier when Desk upstream is configured")
	}
}

// TestResourceUpstreamInitializationDoesNotBlockReadiness 验证配置 Resource 上游时初始化客户端，且不阻断商城就绪探针。
func TestResourceUpstreamInitializationDoesNotBlockReadiness(t *testing.T) {
	c := runtimeConfig(t)
	c.Resource = &rpc.ClientConfig{Target: "127.0.0.1:3", NonBlock: true}
	d := dependencies{
		openDB: func(database.Config) (*gorm.DB, error) { return gorm.Open(sqlite.Open(":memory:"), &gorm.Config{}) },
	}
	s, err := newServiceContext(context.Background(), c, d)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if s.Resource == nil {
		t.Fatal("expected non-nil Resource when Resource upstream is configured")
	}
	report, _ := s.Health.Check(context.Background())
	if _, exists := report.Components["resource"]; exists {
		t.Fatalf("expected resource component to not be registered in readiness health checker, got %+v", report.Components)
	}
	if _, exists := report.Components["system"]; !exists {
		t.Fatalf("expected system component in readiness health checker, got %+v", report.Components)
	}
}

type recordingBroker struct {
	published atomic.Int32
}

func (b *recordingBroker) Publish(context.Context, string, any, ...mq.PublishOption) error {
	b.published.Add(1)
	return nil
}

func (b *recordingBroker) Subscribe(string, mq.HandlerFunc, ...mq.SubscribeOption) error {
	return nil
}

func (b *recordingBroker) Close(context.Context) error {
	return nil
}

// TestOutboxRelayRunnerUsesCommerceLockKeyAndGatedByMQEnabled 验证商城 OutboxRelayRunner 仅在 MQ 启用时创建，并独占使用独立锁键 blade:mq:outbox:relay:commerce:lock。
func TestOutboxRelayRunnerUsesCommerceLockKeyAndGatedByMQEnabled(t *testing.T) {
	if CommerceOutboxRelayLockKey != "blade:mq:outbox:relay:commerce:lock" {
		t.Fatalf("unexpected commerce outbox lock key: %q", CommerceOutboxRelayLockKey)
	}

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	if err := db.AutoMigrate(&mq.OutboxRecord{}); err != nil {
		t.Fatal(err)
	}

	broker := &recordingBroker{}
	c := runtimeConfig(t)
	enabled := true
	c.Redis.Enabled = &enabled
	c.Redis.Host = "127.0.0.1:6379"
	c.MQ.Enabled = &enabled
	c.MQ.Driver = mq.DriverRedis
	d := dependencies{
		openDB:    func(database.Config) (*gorm.DB, error) { return db, nil },
		initRedis: func(redis.Config) error { return nil },
		pingRedis: func(context.Context) error { return nil },
		newBroker: func(mq.Config) (mq.Broker, error) { return broker, nil },
	}
	s, err := newServiceContext(context.Background(), c, d)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())

	if s.OutboxRunner == nil {
		t.Fatal("expected OutboxRunner to be initialized when MQ.Enabled=true")
	}
	if s.Relay != nil {
		t.Fatal("expected Relay to remain nil before StartOutboxRelay is invoked")
	}

	now := time.Now().UTC().Add(-time.Second)
	rec := mq.OutboxRecord{
		ID:          snowflake.ID(550001),
		TenantID:    "shop",
		Topic:       "blade.commerce.test",
		Payload:     `{"ok":true}`,
		Headers:     `{}`,
		Status:      mq.OutboxStatusPending,
		MaxRetries:  3,
		NextRetryAt: now,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := db.Create(&rec).Error; err != nil {
		t.Fatal(err)
	}

	// 预先持有独立锁键 blade:mq:outbox:relay:commerce:lock，验证 OutboxRunner 确实竞争该精确锁键而非全局锁键。
	held, err := lock.Acquire(context.Background(), CommerceOutboxRelayLockKey, 5*time.Second)
	if err != nil {
		t.Fatalf("acquire commerce outbox lock failed: %v", err)
	}
	s.FlushOutboxOnce(context.Background())
	if got := broker.published.Load(); got != 0 {
		_ = held.Unlock(context.Background())
		t.Fatalf("expected 0 published messages while %q is held, got %d", CommerceOutboxRelayLockKey, got)
	}
	if err := held.Unlock(context.Background()); err != nil {
		t.Fatalf("unlock commerce outbox lock failed: %v", err)
	}

	// 释放专属锁后立即刷盘应成功投递该条发件箱消息。
	s.FlushOutboxOnce(context.Background())
	if got := broker.published.Load(); got != 1 {
		t.Fatalf("expected 1 published message after releasing %q, got %d", CommerceOutboxRelayLockKey, got)
	}

	// 验证 StartOutboxRelay / StopOutboxRelay 正常切换 Relay 生命周期。
	s.StartOutboxRelay(context.Background())
	if s.Relay == nil {
		t.Fatal("expected Relay to be non-nil after StartOutboxRelay")
	}
	s.StopOutboxRelay()
	if s.Relay != nil {
		t.Fatal("expected Relay to be nil after StopOutboxRelay")
	}
}

// TestMQDefaultServiceNameFallback 验证 MQ 启用时拷贝配置副本并对空 MQ.ServiceName 回退为 "service-commerce"。
func TestMQDefaultServiceNameFallback(t *testing.T) {
	enabled := true
	for _, tc := range []struct {
		name     string
		input    string
		wantName string
	}{
		{"empty_defaults_to_service_commerce", "", "service-commerce"},
		{"custom_name_preserved", "custom-commerce-mq", "custom-commerce-mq"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.AutoMigrate(&mq.OutboxRecord{}); err != nil {
				t.Fatal(err)
			}
			var captured mq.Config
			c := runtimeConfig(t)
			c.Redis.Enabled = &enabled
			c.Redis.Host = "127.0.0.1:6379"
			c.MQ.Enabled = &enabled
			c.MQ.Driver = mq.DriverRedis
			c.MQ.ServiceName = tc.input
			d := dependencies{
				openDB:    func(database.Config) (*gorm.DB, error) { return db, nil },
				initRedis: func(redis.Config) error { return nil },
				pingRedis: func(context.Context) error { return nil },
				newBroker: func(cfg mq.Config) (mq.Broker, error) {
					captured = cfg
					return &recordingBroker{}, nil
				},
			}
			s, err := newServiceContext(context.Background(), c, d)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(context.Background())
			if captured.ServiceName != tc.wantName {
				t.Fatalf("expected newBroker ServiceName=%q, got %q", tc.wantName, captured.ServiceName)
			}
			if s.Config.MQ.ServiceName != tc.input {
				t.Fatalf("expected original config MQ.ServiceName=%q preserved, got %q", tc.input, s.Config.MQ.ServiceName)
			}
		})
	}
}
