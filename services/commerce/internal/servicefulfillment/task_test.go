// Package servicefulfillment 验证持久履约任务空闲轮询不产生误报日志或无意义追踪 Span。
package servicefulfillment

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestWorkerIdlePollDoesNotLogErrorOrCreateSpan 验证空闲轮询不打错误/SQL日志、不建 Span、不抬高 Error 日志级别，且真实异常仍可记录并脱敏。
func TestWorkerIdlePollDoesNotLogErrorOrCreateSpan(t *testing.T) {
	logCap := logger.CaptureForTest(t)

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer func() {
		otel.SetTracerProvider(prevProvider)
		_ = provider.Shutdown(context.Background())
	}()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: database.NewGormLogger(0, gormlogger.Info),
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := db.DB()
	pool.SetMaxOpenConns(1)
	defer pool.Close()

	for _, plugin := range []gorm.Plugin{
		tenant.NewTenantPlugin(),
		database.NewAuditPlugin(),
		database.NewDataScopePlugin(),
		database.NewTracingPlugin(),
	} {
		if err := db.Use(plugin); err != nil {
			t.Fatal(err)
		}
	}

	ddl := `CREATE TABLE blade_commerce_fulfillment_task (
		id INTEGER PRIMARY KEY,
		order_id INTEGER NOT NULL,
		buyer_id INTEGER NOT NULL,
		provider_code TEXT NOT NULL,
		version_id TEXT NOT NULL,
		quantity INTEGER NOT NULL,
		display_json TEXT NOT NULL,
		state INTEGER NOT NULL DEFAULT 0,
		resource_id TEXT NOT NULL DEFAULT '',
		failure_code TEXT NOT NULL DEFAULT '',
		next_attempt DATETIME,
		lease_token INTEGER NOT NULL DEFAULT 0,
		tenant_id TEXT NOT NULL,
		create_time DATETIME NOT NULL,
		update_time DATETIME NOT NULL
	)`
	if err := db.Exec(ddl).Error; err != nil {
		t.Fatal(err)
	}

	logCap.Reset()
	beforeSpans := len(recorder.Ended())
	found, err := Worker{DB: db, Tenant: "shop"}.DispatchOne(context.Background())
	if err != nil {
		t.Fatalf("unexpected error on empty queue poll: %v", err)
	}
	if found {
		t.Fatal("expected found=false on empty queue")
	}
	if len(logCap.Entries()) > 0 {
		t.Fatalf("unexpected log output on idle poll: %s", logCap.Raw())
	}
	if len(recorder.Ended()) != beforeSpans {
		t.Fatalf("expected 0 new spans on idle poll, got %d", len(recorder.Ended())-beforeSpans)
	}

	// 模拟 commerce-api.yaml 中 DB.LogLevel=error 配置，确认不会把 Error 级别错误抬高到 Warn（如误报慢查询）。
	logCap.Reset()
	beforeSpans = len(recorder.Ended())
	errorDB := db.Session(&gorm.Session{
		Logger: database.NewGormLogger(time.Nanosecond, gormlogger.Error),
	})
	found, err = Worker{DB: errorDB, Tenant: "shop"}.DispatchOne(context.Background())
	if err != nil {
		t.Fatalf("unexpected error with error logger on empty queue: %v", err)
	}
	if found {
		t.Fatal("expected found=false on empty queue with error logger")
	}
	if len(logCap.Entries()) > 0 {
		t.Fatalf("unexpected log output with error logger on idle poll: %s", logCap.Raw())
	}
	if len(recorder.Ended()) != beforeSpans {
		t.Fatalf("expected 0 new spans on idle poll with error logger, got %d", len(recorder.Ended())-beforeSpans)
	}

	// 删除表后应返回真实数据库错误，且错误日志按敏感 SQL 脱敏输出。
	if err := db.Exec("DROP TABLE blade_commerce_fulfillment_task").Error; err != nil {
		t.Fatal(err)
	}
	logCap.Reset()
	found, err = Worker{DB: errorDB, Tenant: "shop"}.DispatchOne(context.Background())
	if err == nil {
		t.Fatal("expected real database error after dropping table")
	}
	if found {
		t.Fatal("expected found=false on query failure")
	}
	var dbErrEntry map[string]any
	for _, entry := range logCap.Entries() {
		if entry[logger.FieldComponent] == "gorm" && entry[logger.FieldEvent] == "db.error" {
			dbErrEntry = entry
			break
		}
	}
	if dbErrEntry == nil || dbErrEntry[logger.FieldLevel] != "ERROR" ||
		dbErrEntry[logger.FieldSQL] != "[sensitive SQL]" ||
		!strings.Contains(fmt.Sprint(dbErrEntry[logger.FieldError]), "sensitive database operation failed") {
		t.Fatalf("expected sanitized GORM error log on real failure, got: %s", logCap.Raw())
	}
	if strings.Contains(logCap.Raw(), "blade_commerce_fulfillment_task") {
		t.Fatalf("real SQL table name leaked in error log: %s", logCap.Raw())
	}
}

type stubFulfillmentUpstream struct {
	fv1.FulfillmentServiceClient
	submitFn func(context.Context, *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error)
	getFn    func(context.Context, *fv1.GetFulfillmentRequest) (*fv1.FulfillmentResult, error)
}

func (s stubFulfillmentUpstream) SubmitFulfillment(ctx context.Context, in *fv1.SubmitFulfillmentRequest, _ ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	if s.submitFn != nil {
		return s.submitFn(ctx, in)
	}
	return nil, status.Error(codes.Unavailable, "downstream unavailable")
}

func (s stubFulfillmentUpstream) GetFulfillment(ctx context.Context, in *fv1.GetFulfillmentRequest, _ ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	if s.getFn != nil {
		return s.getFn(ctx, in)
	}
	return nil, status.Error(codes.Unavailable, "downstream unavailable")
}

type fulfillmentUnitSQLStateErr struct {
	state string
	msg   string
}

func (e fulfillmentUnitSQLStateErr) Error() string    { return e.msg }
func (e fulfillmentUnitSQLStateErr) SQLState() string { return e.state }

type fulfillmentUnitNetErr struct {
	timeout bool
	msg     string
}

func (e fulfillmentUnitNetErr) Error() string   { return e.msg }
func (e fulfillmentUnitNetErr) Timeout() bool   { return e.timeout }
func (e fulfillmentUnitNetErr) Temporary() bool { return false }

func openFulfillmentTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: database.NewGormLogger(0, gormlogger.Error),
	})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })

	ddl := `CREATE TABLE blade_commerce_fulfillment_task (
		id INTEGER PRIMARY KEY,
		order_id INTEGER NOT NULL,
		buyer_id INTEGER NOT NULL,
		provider_code TEXT NOT NULL,
		version_id TEXT NOT NULL,
		quantity INTEGER NOT NULL,
		display_json TEXT NOT NULL,
		state INTEGER NOT NULL DEFAULT 0,
		resource_id TEXT NOT NULL DEFAULT '',
		failure_code TEXT NOT NULL DEFAULT '',
		next_attempt DATETIME,
		lease_token INTEGER NOT NULL DEFAULT 0,
		tenant_id TEXT NOT NULL,
		create_time DATETIME NOT NULL,
		update_time DATETIME NOT NULL
	)`
	require.NoError(t, db.Exec(ddl).Error)
	return db
}

// TestFulfillmentRetryBackoffSchedule 验证履约渐进退避阶梯与上限 15m 边界值。
func TestFulfillmentRetryBackoffSchedule(t *testing.T) {
	cases := []struct {
		name    string
		elapsed time.Duration
		want    time.Duration
	}{
		{name: "negative", elapsed: -10 * time.Second, want: 5 * time.Second},
		{name: "zero", elapsed: 0, want: 5 * time.Second},
		{name: "under_1m", elapsed: 59 * time.Second, want: 5 * time.Second},
		{name: "at_1m", elapsed: time.Minute, want: 15 * time.Second},
		{name: "under_5m", elapsed: 4*time.Minute + 59*time.Second, want: 15 * time.Second},
		{name: "at_5m", elapsed: 5 * time.Minute, want: time.Minute},
		{name: "under_15m", elapsed: 14*time.Minute + 59*time.Second, want: time.Minute},
		{name: "at_15m", elapsed: 15 * time.Minute, want: 5 * time.Minute},
		{name: "under_30m", elapsed: 29*time.Minute + 59*time.Second, want: 5 * time.Minute},
		{name: "at_30m", elapsed: 30 * time.Minute, want: 15 * time.Minute},
		{name: "over_2h", elapsed: 2 * time.Hour, want: 15 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, fulfillmentRetryBackoff(tc.elapsed))
		})
	}
}

// TestFulfillmentErrorCategorySanitization 验证履约错误分类仅输出安全枚举或错误码，不泄露敏感原文。
func TestFulfillmentErrorCategorySanitization(t *testing.T) {
	require.Equal(t, "none", fulfillmentErrorCategory(nil))
	require.Equal(t, "context_deadline_exceeded", fulfillmentErrorCategory(fmt.Errorf("secret=abc: %w", context.DeadlineExceeded)))
	require.Equal(t, "context_canceled", fulfillmentErrorCategory(context.Canceled))
	require.Equal(t, "db_not_found", fulfillmentErrorCategory(gorm.ErrRecordNotFound))
	require.Equal(t, "biz_code_409003", fulfillmentErrorCategory(xerr.NewCodeError(409003, "sensitive payload")))
	require.Equal(t, "grpc_unavailable", fulfillmentErrorCategory(status.Error(codes.Unavailable, "Authorization: Bearer secret")))
	require.Equal(t, "db_duplicate_key", fulfillmentErrorCategory(fulfillmentUnitSQLStateErr{state: "23505", msg: "secret"}))
	require.Equal(t, "db_sqlstate_57014", fulfillmentErrorCategory(fulfillmentUnitSQLStateErr{state: "57014", msg: "SELECT secret"}))
	require.Equal(t, "db_error", fulfillmentErrorCategory(fulfillmentUnitSQLStateErr{state: "bad", msg: "raw"}))
	require.Equal(t, "network_timeout", fulfillmentErrorCategory(fulfillmentUnitNetErr{timeout: true, msg: "secret"}))
	require.Equal(t, "network_error", fulfillmentErrorCategory(fulfillmentUnitNetErr{timeout: false, msg: "secret"}))

	cat := fulfillmentErrorCategory(errors.New("raw_secret_token=TOP_SECRET_123 blade_commerce_fulfillment_task"))
	require.Equal(t, "internal_error", cat)
	require.NotContains(t, cat, "TOP_SECRET_123")
	require.NotContains(t, cat, "blade_commerce_fulfillment_task")
}

// TestWorkerDispatchBackoffAndStructuredLogs 验证不同滞留时长下 next_attempt 按阶梯递增、上限 15m、滞留超 30m 告警、与 Processing NextCheckAt 互不冲突且日志含 task_id 与原因分类。
func TestWorkerDispatchBackoffAndStructuredLogs(t *testing.T) {
	logCap := logger.CaptureForTest(t)

	db := openFulfillmentTestDB(t)
	now := domain.Now()

	failingUpstream := stubFulfillmentUpstream{
		submitFn: func(context.Context, *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
			return nil, status.Error(codes.Unavailable, "Bearer TOP_SECRET_FULFILLMENT_TOKEN")
		},
	}
	providers := Providers{
		"membership": {
			Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}},
			Client: fulfillment.NewClient(failingUpstream, []string{"shop"}),
		},
	}
	worker := Worker{DB: db, Tenant: "shop", Providers: providers}

	tiers := []struct {
		name        string
		taskID      snowflake.ID
		orderID     snowflake.ID
		age         time.Duration
		wantBackoff time.Duration
		wantAlert   bool
	}{
		{name: "age_10s_backoff_5s", taskID: 50001, orderID: 60001, age: 10 * time.Second, wantBackoff: 5 * time.Second},
		{name: "age_2m_backoff_15s", taskID: 50002, orderID: 60002, age: 2 * time.Minute, wantBackoff: 15 * time.Second},
		{name: "age_8m_backoff_1m", taskID: 50003, orderID: 60003, age: 8 * time.Minute, wantBackoff: time.Minute},
		{name: "age_20m_backoff_5m", taskID: 50004, orderID: 60004, age: 20 * time.Minute, wantBackoff: 5 * time.Minute},
		{name: "age_45m_backoff_15m_alert", taskID: 50005, orderID: 60005, age: 45 * time.Minute, wantBackoff: 15 * time.Minute, wantAlert: true},
		{name: "age_3h_capped_15m_alert", taskID: 50006, orderID: 60006, age: 3 * time.Hour, wantBackoff: 15 * time.Minute, wantAlert: true},
	}

	for _, tc := range tiers {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, db.Exec("DELETE FROM blade_commerce_fulfillment_task").Error)
			due := now.Add(-time.Second)
			created := now.Add(-tc.age)
			task := model.FulfillmentTask{
				ID:           tc.taskID,
				OrderID:      tc.orderID,
				BuyerID:      701,
				ProviderCode: "membership",
				VersionID:    "ver-1",
				Quantity:     1,
				DisplayJSON:  `{}`,
				TenantID:     "shop",
				NextAttempt:  &due,
				CreateTime:   created,
				UpdateTime:   created,
			}
			require.NoError(t, db.Table(task.TableName()).Create(&task).Error)

			logCap.Reset()
			before := domain.Now()
			found, err := worker.DispatchOne(context.Background())
			after := domain.Now()
			require.NoError(t, err)
			require.True(t, found)

			var saved model.FulfillmentTask
			require.NoError(t, db.Table(task.TableName()).Where("id = ?", tc.taskID).Take(&saved).Error)
			require.Equal(t, int32(fulfillment.Uncertain), saved.State)
			require.NotNil(t, saved.NextAttempt)

			deltaMin := before.Add(tc.wantBackoff).Add(-2 * time.Second)
			deltaMax := after.Add(tc.wantBackoff).Add(2 * time.Second)
			require.False(t, saved.NextAttempt.Before(deltaMin), "next_attempt=%v 早于预期下界 %v", saved.NextAttempt, deltaMin)
			require.False(t, saved.NextAttempt.After(deltaMax), "next_attempt=%v 晚于预期上界 %v", saved.NextAttempt, deltaMax)

			entries := logCap.Entries()
			require.NotContains(t, logCap.Raw(), "TOP_SECRET_FULFILLMENT_TOKEN")
			require.NotContains(t, logCap.Raw(), "[ALERT]")

			var failEntry, alertEntry map[string]any
			for _, entry := range entries {
				switch entry[logger.FieldEvent] {
				case "commerce.fulfillment.task_failed":
					failEntry = entry
				case "commerce.fulfillment.task_stale":
					alertEntry = entry
				}
			}
			require.NotNil(t, failEntry, "expected task_failed structured log, raw=%s", logCap.Raw())
			require.Equal(t, "ERROR", failEntry[logger.FieldLevel])
			require.Equal(t, "commerce.servicefulfillment.worker", failEntry[logger.FieldComponent])
			require.Equal(t, tc.taskID.String(), failEntry["task_id"])
			require.Equal(t, tc.orderID.String(), failEntry["order_id"])
			require.Equal(t, "membership", failEntry["provider_code"])
			require.Equal(t, "submit_fulfillment", failEntry["stage"])
			require.Equal(t, "grpc_unavailable", failEntry["reason"])
			require.Equal(t, "none", failEntry["ctx_err"])
			require.Equal(t, "shop", failEntry[logger.FieldTenantID])

			if tc.wantAlert {
				require.NotNil(t, alertEntry, "expected commerce.fulfillment.task_stale alert log, raw=%s", logCap.Raw())
				require.Equal(t, "WARN", alertEntry[logger.FieldLevel])
				require.Equal(t, true, alertEntry["alert"])
				require.Equal(t, "warning", alertEntry["severity"])
				require.Equal(t, "商城持久履约任务持续未决超过滞留阈值", alertEntry[logger.FieldMessage])
				require.Equal(t, float64(900), alertEntry["next_retry_seconds"])
				require.Equal(t, tc.taskID.String(), alertEntry["task_id"])
			} else {
				require.Nil(t, alertEntry, "unexpected stale alert log: %v", alertEntry)
			}
		})
	}

	// 验证滞留超过 45 分钟的任务在下游恢复并返回 Processing(NextCheckAt) 时，尊重上游指定回查时间，与失败退避互不冲突。
	t.Run("Processing上游NextCheckAt不被失败退避覆盖", func(t *testing.T) {
		require.NoError(t, db.Exec("DELETE FROM blade_commerce_fulfillment_task").Error)
		targetCheck := domain.Now().Add(20 * time.Second).Truncate(time.Second)
		processingUpstream := stubFulfillmentUpstream{
			submitFn: func(_ context.Context, req *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
				return &fv1.FulfillmentResult{
					FulfillmentId: req.GetFulfillmentId(),
					Status:        fulfillment.Processing,
					NextCheckAt:   targetCheck.Unix(),
				}, nil
			},
		}
		procWorker := Worker{
			DB:     db,
			Tenant: "shop",
			Providers: Providers{
				"membership": {
					Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}},
					Client: fulfillment.NewClient(processingUpstream, []string{"shop"}),
				},
			},
		}
		due := domain.Now().Add(-time.Second)
		staleCreated := domain.Now().Add(-45 * time.Minute)
		task := model.FulfillmentTask{
			ID:           50007,
			OrderID:      60007,
			BuyerID:      701,
			ProviderCode: "membership",
			VersionID:    "ver-1",
			Quantity:     1,
			DisplayJSON:  `{}`,
			TenantID:     "shop",
			NextAttempt:  &due,
			CreateTime:   staleCreated,
			UpdateTime:   staleCreated,
		}
		require.NoError(t, db.Table(task.TableName()).Create(&task).Error)

		logCap.Reset()
		found, err := procWorker.DispatchOne(context.Background())
		require.NoError(t, err)
		require.True(t, found)

		var saved model.FulfillmentTask
		require.NoError(t, db.Table(task.TableName()).Where("id = ?", task.ID).Take(&saved).Error)
		require.Equal(t, int32(fulfillment.Processing), saved.State)
		require.NotNil(t, saved.NextAttempt)
		require.Equal(t, targetCheck.Unix(), saved.NextAttempt.Unix())
		for _, entry := range logCap.Entries() {
			require.NotEqual(t, "commerce.fulfillment.task_stale", entry[logger.FieldEvent])
			require.NotEqual(t, true, entry["alert"])
		}
	})

	// 验证 dispatch 遇到 ctx 取消/超时时日志准确输出 ctx_err 状态。
	t.Run("dispatch超时记录ctx_err状态", func(t *testing.T) {
		require.NoError(t, db.Exec("DELETE FROM blade_commerce_fulfillment_task").Error)
		deadlineUpstream := stubFulfillmentUpstream{
			submitFn: func(callCtx context.Context, _ *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
				<-callCtx.Done()
				return nil, callCtx.Err()
			},
		}
		timeoutWorker := Worker{
			DB:     db,
			Tenant: "shop",
			Providers: Providers{
				"membership": {
					Config: config.FulfillmentProvider{Name: "会员", TenantIDs: []string{"shop"}},
					Client: fulfillment.NewClient(deadlineUpstream, []string{"shop"}),
				},
			},
		}
		due := domain.Now().Add(-time.Second)
		task := model.FulfillmentTask{
			ID:           50008,
			OrderID:      60008,
			BuyerID:      701,
			ProviderCode: "membership",
			VersionID:    "ver-1",
			Quantity:     1,
			DisplayJSON:  `{}`,
			TenantID:     "shop",
			NextAttempt:  &due,
			CreateTime:   due,
			UpdateTime:   due,
		}
		require.NoError(t, db.Table(task.TableName()).Create(&task).Error)

		logCap.Reset()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		found, err := timeoutWorker.DispatchOne(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.True(t, found)

		var matched bool
		for _, entry := range logCap.Entries() {
			if entry[logger.FieldEvent] == "commerce.fulfillment.task_failed" &&
				entry["task_id"] == "50008" &&
				entry["order_id"] == "60008" &&
				entry["provider_code"] == "membership" &&
				entry["ctx_err"] == "context_deadline_exceeded" {
				matched = true
				break
			}
		}
		require.True(t, matched, "expected task_failed log with ctx_err=context_deadline_exceeded, raw=%s", logCap.Raw())
	})

	// 验证未注册交付方（resolve_provider 失败）时仍记录 task_id、order_id、provider_code 与安全错误分类。
	t.Run("未注册交付方记录resolve_provider失败分类", func(t *testing.T) {
		require.NoError(t, db.Exec("DELETE FROM blade_commerce_fulfillment_task").Error)
		due := domain.Now().Add(-time.Second)
		task := model.FulfillmentTask{
			ID:           50009,
			OrderID:      60009,
			BuyerID:      701,
			ProviderCode: "unknown_provider",
			VersionID:    "ver-1",
			Quantity:     1,
			DisplayJSON:  `{}`,
			TenantID:     "shop",
			NextAttempt:  &due,
			CreateTime:   due,
			UpdateTime:   due,
		}
		require.NoError(t, db.Table(task.TableName()).Create(&task).Error)

		logCap.Reset()
		found, err := worker.DispatchOne(context.Background())
		require.NoError(t, err)
		require.True(t, found)

		var matched bool
		for _, entry := range logCap.Entries() {
			if entry[logger.FieldEvent] == "commerce.fulfillment.task_failed" &&
				entry["task_id"] == "50009" &&
				entry["order_id"] == "60009" &&
				entry["provider_code"] == "unknown_provider" &&
				entry["stage"] == "resolve_provider" &&
				strings.HasPrefix(fmt.Sprint(entry["reason"]), "biz_code_") {
				matched = true
				break
			}
		}
		require.True(t, matched, "expected resolve_provider failure log, raw=%s", logCap.Raw())
	})
}
