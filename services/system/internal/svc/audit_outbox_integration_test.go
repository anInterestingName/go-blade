//go:build integration

// Package svc 验证真实发件箱和 System 审计消费的重试幂等。
package svc

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type auditDeliveryProbe struct {
	mq.Broker
	handle       mq.HandlerFunc
	deliveries   []mq.Message
	loseFirstAck bool
}

// Subscribe 捕获真实 System 消费回调供测试传输层直接交付。
func (p *auditDeliveryProbe) Subscribe(topic string, handler mq.HandlerFunc, _ ...mq.SubscribeOption) error {
	if topic != auditlog.AuditEventTopic {
		return errors.New("unexpected audit topic")
	}
	p.handle = handler
	return nil
}

// Publish 调用真实审计消费回调，并可在消费提交后模拟一次响应丢失。
func (p *auditDeliveryProbe) Publish(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error {
	msg, _, err := mq.BuildMessage(ctx, topic, payload, opts...)
	if err != nil {
		return err
	}
	p.deliveries = append(p.deliveries, msg)
	if err := p.handle(ctx, msg); err != nil {
		return err
	}
	if p.loseFirstAck {
		p.loseFirstAck = false
		return errors.New("fixture delivery acknowledgement lost")
	}
	return nil
}

// TestPostgreSQLAuditOutbox 验证回滚、投递失败重启、信封稳定和审计去重。
func TestPostgreSQLAuditOutbox(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseAuditOutbox(t, testkit.PostgreSQLDatabase(t, dir))
}

func exerciseAuditOutbox(t *testing.T, db *gorm.DB) {
	t.Helper()
	ctx := trace.WithTraceID(tenant.WithTenant(t.Context(), "100001"), "0123456789abcdef0123456789abcdef")
	entry := auditlog.Entry{
		ID: snowflake.ID(92001), TenantID: "100001", ServiceName: "fixture", Method: "POST",
		Path: "/fixture", RequestBody: `{"password":"******"}`, CreatedAt: time.Now().UTC().Truncate(time.Second),
	}
	writeNotice := func(tx *gorm.DB) error {
		return tx.Exec("INSERT INTO blade_notice (id,tenant_id,title) VALUES (?, ?, ?)", 91001, "100001", "outbox fixture").Error
	}
	// 载荷编码失败发生在业务写入之后，因此两张表均应回滚。
	require.Error(t, mq.ExecuteInTx(ctx, db, auditlog.AuditEventTopic, make(chan int), writeNotice))
	var count int64
	require.NoError(t, db.Table("blade_notice").Where("tenant_id = ? AND id = ?", "100001", 91001).Count(&count).Error)
	require.Zero(t, count)
	require.NoError(t, db.Table("blade_mq_outbox").Count(&count).Error)
	require.Zero(t, count)
	require.NoError(t, mq.ExecuteInTx(ctx, db, auditlog.AuditEventTopic, entry, writeNotice, mq.WithKey("fixture-key")))
	var noticeCount int64
	require.NoError(t, db.Table("blade_notice").Where("tenant_id = ? AND id = ?", "100001", 91001).Count(&noticeCount).Error)
	require.EqualValues(t, 1, noticeCount)
	var committed mq.OutboxRecord
	require.NoError(t, db.Take(&committed).Error)
	var storedHeaders map[string]string
	require.NoError(t, json.Unmarshal([]byte(committed.Headers), &storedHeaders))
	require.NotEmpty(t, storedHeaders[mq.HeaderMessageID])

	publisher := &auditDeliveryProbe{loseFirstAck: true}
	(&ServiceContext{DB: db, MQBroker: publisher}).RegisterAuditLogConsumer()
	relay := mq.NewOutboxRelay(db, publisher)
	var sent int
	var err error
	require.Eventually(t, func() bool {
		sent, err = relay.ProcessPendingOnce(t.Context())
		return err != nil || len(publisher.deliveries) == 1
	}, 3*time.Second, 20*time.Millisecond)
	require.NoError(t, err)
	require.Zero(t, sent)
	var failed mq.OutboxRecord
	require.NoError(t, db.Take(&failed, committed.ID).Error)
	require.Equal(t, 1, failed.RetryCount)
	require.Equal(t, mq.OutboxStatusPending, failed.Status)
	require.Equal(t, "fixture delivery acknowledgement lost", failed.ErrorMsg)
	require.Equal(t, committed.Payload, failed.Payload)
	require.Equal(t, committed.TenantID, failed.TenantID)

	restarted := &auditDeliveryProbe{}
	(&ServiceContext{DB: db, MQBroker: restarted}).RegisterAuditLogConsumer()
	relay = mq.NewOutboxRelay(db, restarted)
	require.Eventually(t, func() bool {
		sent, err = relay.ProcessPendingOnce(t.Context())
		return err != nil || len(restarted.deliveries) > 0
	}, 3*time.Second, 20*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, 1, sent, "重复审计应确认消费")
	require.Len(t, restarted.deliveries, 1)
	first, second := publisher.deliveries[0], restarted.deliveries[0]
	for _, message := range []mq.Message{first, second} {
		require.Equal(t, storedHeaders[mq.HeaderMessageID], message.ID)
		require.Equal(t, storedHeaders[mq.HeaderOccurredAt], message.OccurredAt.Format(time.RFC3339Nano))
		require.Equal(t, "100001", message.TenantID)
		require.Equal(t, "fixture-key", message.Key)
		require.Equal(t, committed.TraceID, message.TraceID)
		require.Equal(t, committed.Payload, string(message.Payload))
	}
	var rows []model.AuditLog
	require.NoError(t, db.WithContext(ctx).Find(&rows).Error)
	require.Len(t, rows, 1)
	require.Equal(t, entry.ID, rows[0].ID)
	require.Equal(t, "100001", rows[0].TenantID)
	require.Equal(t, entry.RequestBody, rows[0].RequestBody)
	var final mq.OutboxRecord
	require.NoError(t, db.Take(&final, committed.ID).Error)
	require.Equal(t, mq.OutboxStatusSent, final.Status)
	require.Equal(t, 1, final.RetryCount)

	// 没有业务审计 ID 的旧信封使用稳定的消息 ID 去重。
	entry.ID = 0
	legacy, _, err := mq.BuildMessage(ctx, auditlog.AuditEventTopic, entry)
	require.NoError(t, err)
	require.NoError(t, restarted.handle(ctx, legacy))
	require.NoError(t, restarted.handle(ctx, legacy))
	legacyID, err := strconv.ParseInt(legacy.ID, 10, 64)
	require.NoError(t, err)
	var legacyCount int64
	require.NoError(t, db.WithContext(ctx).Model(&model.AuditLog{}).Where("id = ?", legacyID).Count(&legacyCount).Error)
	require.EqualValues(t, 1, legacyCount)
}
