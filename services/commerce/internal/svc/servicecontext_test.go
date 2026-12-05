// Package svc 验证组件启停与初始化失败，不访问现有业务环境。
package svc

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/rpc"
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
	if calledRedis || calledMQ || s.Broker != nil || s.Relay != nil {
		t.Fatal("disabled optional component initialized")
	}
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
	c.MQ.Enabled = &enabled
	c.MQ.Driver = mq.DriverKafka
	d := dependencies{
		openDB:    func(database.Config) (*gorm.DB, error) { return gorm.Open(sqlite.Open(":memory:"), &gorm.Config{}) },
		newBroker: func(mq.Config) (mq.Broker, error) { return nil, errors.New("broker down") },
	}
	if _, err := newServiceContext(context.Background(), c, d); err == nil || err.Error() != "commerce MQ initialization failed" {
		t.Fatal(err)
	}
	c.MQ.Driver = mq.DriverAuto
	if c.Validate() == nil {
		t.Fatal("automatic in-memory fallback accepted")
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
