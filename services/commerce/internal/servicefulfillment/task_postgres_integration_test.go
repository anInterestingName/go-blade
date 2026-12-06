//go:build integration

// Package servicefulfillment 在真实 PostgreSQL 上验证持久履约队列的 FOR UPDATE SKIP LOCKED 并发原子认领与 Tracing 降噪。
package servicefulfillment

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func openFulfillmentPostgresDB(t *testing.T) *gorm.DB {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	return testkit.PostgreSQLDatabase(t, dir)
}

type concurrentFulfillmentUpstream struct {
	fv1.FulfillmentServiceClient
	mu           sync.Mutex
	delay        time.Duration
	submitCounts map[string]int
	getCounts    map[string]int
	inFlight     atomic.Int32
	maxInFlight  atomic.Int32
	totalSubmits atomic.Int32
}

func newConcurrentFulfillmentUpstream(delay time.Duration) *concurrentFulfillmentUpstream {
	return &concurrentFulfillmentUpstream{
		delay:        delay,
		submitCounts: make(map[string]int),
		getCounts:    make(map[string]int),
	}
}

func (u *concurrentFulfillmentUpstream) trackInFlight() func() {
	cur := u.inFlight.Add(1)
	for {
		prev := u.maxInFlight.Load()
		if cur <= prev || u.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func() { u.inFlight.Add(-1) }
}

func (u *concurrentFulfillmentUpstream) SubmitFulfillment(_ context.Context, req *fv1.SubmitFulfillmentRequest, _ ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	done := u.trackInFlight()
	defer done()
	if u.delay > 0 {
		time.Sleep(u.delay)
	}
	u.mu.Lock()
	u.submitCounts[req.GetFulfillmentId()]++
	u.mu.Unlock()
	u.totalSubmits.Add(1)
	return &fv1.FulfillmentResult{
		FulfillmentId: req.GetFulfillmentId(),
		Status:        fulfillment.Delivered,
		ResourceId:    "res-" + req.GetFulfillmentId(),
	}, nil
}

func (u *concurrentFulfillmentUpstream) GetFulfillment(_ context.Context, req *fv1.GetFulfillmentRequest, _ ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	u.mu.Lock()
	u.getCounts[req.GetFulfillmentId()]++
	u.mu.Unlock()
	return &fv1.FulfillmentResult{
		FulfillmentId: req.GetFulfillmentId(),
		Status:        fulfillment.Delivered,
		ResourceId:    "res-" + req.GetFulfillmentId(),
	}, nil
}

// TestPostgreSQLFulfillmentSkipLockedSkipsLockedRow 验证 PG 认领通过 FOR UPDATE SKIP LOCKED 跳过被锁定行、保留认领前 state 且尊重无交付方过滤。
func TestPostgreSQLFulfillmentSkipLockedSkipsLockedRow(t *testing.T) {
	db := openFulfillmentPostgresDB(t)
	now := domain.Now()
	due1 := now.Add(-2 * time.Minute)
	due2 := now.Add(-time.Minute)

	t1, t2 := snowflake.ID(771001), snowflake.ID(771002)
	for i, item := range []struct {
		id  snowflake.ID
		due time.Time
	}{{t1, due1}, {t2, due2}} {
		require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "shop")).Table((model.FulfillmentTask{}).TableName()).Create(&model.FulfillmentTask{
			ID: item.id, OrderID: snowflake.ID(881001 + i), BuyerID: 701,
			ProviderCode: "membership", VersionID: "ver-1", Quantity: 1,
			DisplayJSON: `{}`, State: 0, NextAttempt: &item.due,
			TenantID: "shop", CreateTime: now, UpdateTime: now,
		}).Error)
	}

	upstream := newConcurrentFulfillmentUpstream(0)
	worker := Worker{
		DB:     db,
		Tenant: "shop",
		Providers: Providers{
			"membership": {
				Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}},
				Client: fulfillment.NewClient(upstream, []string{"shop"}),
			},
		},
	}

	// 手动事务持锁锁住 t1，claimTasksPG 必须零阻塞跳过 t1 认领 t2，返回更新前 state=0 且 DB 写入 Uncertain(4)。
	tx := db.Begin()
	require.NoError(t, tx.Error)
	defer tx.Rollback()
	var locked int64
	require.NoError(t, tx.Raw("SELECT id FROM blade_commerce_fulfillment_task WHERE id = ? FOR UPDATE", t1).Scan(&locked).Error)
	require.Equal(t, t1.Int64(), locked)

	start := time.Now()
	token := snowflake.NextID()
	claimCtx := tenant.WithTenant(database.WithSensitiveSQL(t.Context()), "shop")
	claimed, err := worker.claimTasksPG(claimCtx, now, now.Add(fulfillmentLeaseDuration), token, 1)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, t2, claimed[0].ID)
	require.Equal(t, int32(0), claimed[0].State, "RETURNING 必须保留认领前的原始 state=0")
	require.Equal(t, token, claimed[0].LeaseToken)
	require.Less(t, time.Since(start), 2*time.Second)
	require.NoError(t, tx.Rollback().Error)

	// 核实 DB 中 t2 的 state 已原子置为 Uncertain(4) 且租约已落盘。
	var saved model.FulfillmentTask
	shopDB := db.WithContext(tenant.WithTenant(t.Context(), "shop"))
	require.NoError(t, shopDB.Table(saved.TableName()).Where("id = ?", t2).Take(&saved).Error)
	require.Equal(t, int32(fulfillment.Uncertain), saved.State)
	require.Equal(t, token, saved.LeaseToken)

	// 验证 len(Providers)==0 时仅认领 NotDelivered(3) 任务且绝不改写其 state。
	t3 := snowflake.ID(771003)
	require.NoError(t, shopDB.Table(saved.TableName()).Create(&model.FulfillmentTask{
		ID: t3, OrderID: 881003, BuyerID: 701,
		ProviderCode: "membership", VersionID: "ver-1", Quantity: 1,
		DisplayJSON: `{}`, State: int32(fulfillment.NotDelivered), FailureCode: "buyer_unavailable",
		NextAttempt: &due2, TenantID: "shop", CreateTime: now, UpdateTime: now,
	}).Error)

	noProviderWorker := Worker{DB: db, Tenant: "shop"}
	token2 := snowflake.NextID()
	claimedRefunds, err := noProviderWorker.claimTasksPG(claimCtx, now, now.Add(fulfillmentLeaseDuration), token2, 8)
	require.NoError(t, err)
	require.Len(t, claimedRefunds, 1)
	require.Equal(t, t3, claimedRefunds[0].ID)
	require.Equal(t, int32(fulfillment.NotDelivered), claimedRefunds[0].State)
	var saved3 model.FulfillmentTask
	require.NoError(t, shopDB.Table(saved3.TableName()).Where("id = ?", t3).Take(&saved3).Error)
	require.Equal(t, int32(fulfillment.NotDelivered), saved3.State, "NotDelivered 任务认领不得改写为 Uncertain")
	require.Equal(t, token2, saved3.LeaseToken)
}

// TestPostgreSQLFulfillmentWorkerConcurrentSkipLocked 验证多并发 Worker 在 PG 下以 DispatchOne 与小批量模式均匀无重复完成履约任务。
func TestPostgreSQLFulfillmentWorkerConcurrentSkipLocked(t *testing.T) {
	runConcurrentCase := func(t *testing.T, totalActive int, batchSize int) {
		t.Helper()
		db := openFulfillmentPostgresDB(t)
		now := domain.Now()
		due := now.Add(-time.Minute)

		activeIDs := make([]snowflake.ID, 0, totalActive)
		shopCtx := tenant.WithTenant(t.Context(), "shop")
		otherCtx := tenant.WithTenant(t.Context(), "other")
		for i := range totalActive {
			id := snowflake.ID(7720001 + i)
			activeIDs = append(activeIDs, id)
			itemDue := due.Add(time.Duration(i) * time.Millisecond)
			require.NoError(t, db.WithContext(shopCtx).Table((model.FulfillmentTask{}).TableName()).Create(&model.FulfillmentTask{
				ID: id, OrderID: snowflake.ID(8820001 + i), BuyerID: 701,
				ProviderCode: "membership", VersionID: "ver-1", Quantity: 1,
				DisplayJSON: `{}`, State: 0, NextAttempt: &itemDue,
				TenantID: "shop", CreateTime: now, UpdateTime: now,
			}).Error)
		}
		// 写入 2 条异租户记录，验证 tenant_id 隔离。
		otherIDs := []snowflake.ID{7729901, 7729902}
		for i, id := range otherIDs {
			require.NoError(t, db.WithContext(otherCtx).Table((model.FulfillmentTask{}).TableName()).Create(&model.FulfillmentTask{
				ID: id, OrderID: snowflake.ID(8829901 + i), BuyerID: 701,
				ProviderCode: "membership", VersionID: "ver-1", Quantity: 1,
				DisplayJSON: `{}`, State: 0, NextAttempt: &due,
				TenantID: "other", CreateTime: now, UpdateTime: now,
			}).Error)
		}

		upstream := newConcurrentFulfillmentUpstream(15 * time.Millisecond)
		providers := Providers{
			"membership": {
				Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}},
				Client: fulfillment.NewClient(upstream, []string{"shop"}),
			},
		}

		const workerCount = 4
		workerHits := make([]atomic.Int32, workerCount)
		errCh := make(chan error, workerCount)
		startGate := make(chan struct{})
		var wg sync.WaitGroup
		for w := range workerCount {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				worker := Worker{DB: db, Tenant: "shop", Providers: providers}
				<-startGate
				deadline := time.Now().Add(15 * time.Second)
				for time.Now().Before(deadline) {
					var handled int
					var err error
					if batchSize == 1 {
						var found bool
						found, err = worker.DispatchOne(t.Context())
						if found {
							handled = 1
						}
					} else {
						handled, err = worker.dispatchBatchPG(t.Context(), batchSize)
					}
					if err != nil {
						errCh <- err
						return
					}
					if handled > 0 {
						workerHits[idx].Add(int32(handled))
						continue
					}
					var remaining int64
					if qErr := db.Table((model.FulfillmentTask{}).TableName()).
						Where("id IN ? AND state <> ?", activeIDs, int32(fulfillment.Delivered)).
						Count(&remaining).Error; qErr != nil {
						errCh <- qErr
						return
					}
					if remaining == 0 {
						return
					}
					time.Sleep(5 * time.Millisecond)
				}
			}(w)
		}
		close(startGate)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		var deliveredCount int64
		require.NoError(t, db.Table((model.FulfillmentTask{}).TableName()).
			Where("id IN ? AND state = ? AND next_attempt IS NULL AND resource_id <> ''", activeIDs, int32(fulfillment.Delivered)).
			Count(&deliveredCount).Error)
		require.Equal(t, int64(totalActive), deliveredCount)

		require.Equal(t, int32(totalActive), upstream.totalSubmits.Load(), "每条任务应严格提交一次履约，严禁双发")
		upstream.mu.Lock()
		for _, id := range activeIDs {
			require.Equal(t, 1, upstream.submitCounts[id.String()], "任务 %s 发生重复提交", id.String())
			require.Equal(t, 0, upstream.getCounts[id.String()], "首次 state=0 任务不应多发 GetFulfillment")
		}
		for _, id := range otherIDs {
			require.Equal(t, 0, upstream.submitCounts[id.String()], "异租户任务 %s 不应被认领", id.String())
		}
		upstream.mu.Unlock()

		require.GreaterOrEqual(t, upstream.maxInFlight.Load(), int32(2), "多并发 Worker 应在提交租约释放行锁后并行调用上游")
		activeWorkers := 0
		for i := range workerHits {
			if workerHits[i].Load() > 0 {
				activeWorkers++
			}
		}
		require.GreaterOrEqual(t, activeWorkers, 2, "任务应被多个并发 Worker 均匀分担")

		var untouchedOther int64
		require.NoError(t, db.Table((model.FulfillmentTask{}).TableName()).
			Where("id IN ? AND state = 0 AND lease_token = 0", otherIDs).
			Count(&untouchedOther).Error)
		require.Equal(t, int64(len(otherIDs)), untouchedOther)
	}

	t.Run("DispatchOne单条并发认领", func(t *testing.T) {
		runConcurrentCase(t, 16, 1)
	})
	t.Run("dispatchBatchPG小批量8条并发认领", func(t *testing.T) {
		runConcurrentCase(t, 24, fulfillmentClaimBatch)
	})
}

// TestPostgreSQLFulfillmentIdlePollZeroSpansAndActiveTracePreserved 验证 PG 路径空探测零 Span/INFO SQL，命中任务后业务写库保留 Tracing。
func TestPostgreSQLFulfillmentIdlePollZeroSpansAndActiveTracePreserved(t *testing.T) {
	var output bytes.Buffer
	prevLog := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	defer logx.SetWriter(prevLog)

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer func() {
		otel.SetTracerProvider(prevProvider)
		_ = provider.Shutdown(context.Background())
	}()

	db := openFulfillmentPostgresDB(t)
	tracedDB := db.Session(&gorm.Session{
		Logger: database.NewGormLogger(0, gormlogger.Info),
	})

	upstream := newConcurrentFulfillmentUpstream(0)
	worker := Worker{
		DB:     tracedDB,
		Tenant: "shop",
		Providers: Providers{
			"membership": {
				Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}},
				Client: fulfillment.NewClient(upstream, []string{"shop"}),
			},
		},
	}

	// 1. 空队列 PG 探测零新 Span、零 [GORM-SQL]。
	output.Reset()
	before := len(recorder.Ended())
	found, err := worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, before, len(recorder.Ended()), "PG 空探测不应产生任何 Tracing Span")
	require.NotContains(t, output.String(), "[GORM-SQL]")

	// 2. 插入 1 条到期任务，命中后业务落盘应保留归属同一 TraceID 的 Span。
	now := domain.Now()
	due := now.Add(-time.Second)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "shop")).Table((model.FulfillmentTask{}).TableName()).Create(&model.FulfillmentTask{
		ID: 7730001, OrderID: 8830001, BuyerID: 701,
		ProviderCode: "membership", VersionID: "ver-1", Quantity: 1,
		DisplayJSON: `{}`, State: 0, NextAttempt: &due,
		TenantID: "shop", CreateTime: now, UpdateTime: now,
	}).Error)

	parentCtx, rootSpan := otel.Tracer("test").Start(t.Context(), "root-fulfillment-pg")
	rootTraceID := rootSpan.SpanContext().TraceID()
	before = len(recorder.Ended())
	found, err = worker.DispatchOne(parentCtx)
	rootSpan.End()
	require.NoError(t, err)
	require.True(t, found)

	var matched int
	for _, sp := range recorder.Ended()[before:] {
		if sp.SpanContext().TraceID() == rootTraceID && strings.Contains(sp.Name(), "blade_commerce_fulfillment_task") {
			matched++
		}
	}
	require.Greater(t, matched, 0, "PG 命中真实履约任务后的业务落盘必须保留正常 Tracing Span")
}
