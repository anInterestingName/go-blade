package test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	authtestkit "github.com/go-blade/services/auth/testkit"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	systestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type gatingBroker struct {
	inner       mq.Broker
	mu          sync.Mutex
	gate        chan struct{}
	publishErr  error
	delay       time.Duration
	events      []string
	closedFirst atomic.Bool
}

func newGatingBroker(inner mq.Broker) *gatingBroker {
	return &gatingBroker{inner: inner}
}

func (b *gatingBroker) blockPublish() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gate == nil {
		b.gate = make(chan struct{})
	}
}

func (b *gatingBroker) unblockPublish() {
	b.mu.Lock()
	g := b.gate
	b.gate = nil
	b.mu.Unlock()
	if g != nil {
		close(g)
	}
}

func (b *gatingBroker) setDelay(d time.Duration) {
	b.mu.Lock()
	b.delay = d
	b.mu.Unlock()
}

func (b *gatingBroker) setError(err error) {
	b.mu.Lock()
	b.publishErr = err
	b.mu.Unlock()
}

func (b *gatingBroker) recordEvent(ev string) {
	b.mu.Lock()
	b.events = append(b.events, ev)
	b.mu.Unlock()
}

func (b *gatingBroker) snapshotEvents() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, len(b.events))
	copy(out, b.events)
	return out
}

func (b *gatingBroker) Publish(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error {
	b.mu.Lock()
	g := b.gate
	delay := b.delay
	pubErr := b.publishErr
	b.mu.Unlock()

	if g != nil {
		select {
		case <-g:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if pubErr != nil {
		b.recordEvent("publish_err:" + topic)
		return pubErr
	}
	b.recordEvent("publish:" + topic)
	return b.inner.Publish(ctx, topic, payload, opts...)
}

func (b *gatingBroker) Subscribe(topic string, handler mq.HandlerFunc, opts ...mq.SubscribeOption) error {
	return b.inner.Subscribe(topic, handler, opts...)
}

func (b *gatingBroker) Close(ctx context.Context) error {
	b.closedFirst.Store(true)
	b.recordEvent("broker_close")
	return b.inner.Close(ctx)
}

func TestGateway_AsyncLogPipeline_NonBlockingAndGracefulDrain(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	tpHolder, err := trace.InitTracer(trace.Config{ServiceName: "gateway-async-drain-test", Sampler: 1.0, Disabled: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tpHolder.Shutdown(context.Background()) })

	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "async-logpipeline.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	innerBroker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "gateway-async-drain"})
	broker := newGatingBroker(innerBroker)

	authServer, err := authtestkit.NewEmbeddedAuthServer(db, nil, "async-gateway-secret-key-32bytes!")
	require.NoError(t, err)
	systemServer, err := systestkit.NewEmbeddedSystemServer(db, broker)
	require.NoError(t, err)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := pkgrpc.NewServer()
	authv1.RegisterAuthServiceServer(grpcServer, authServer)
	systemv1.RegisterSystemServiceServer(grpcServer, systemServer)
	t.Cleanup(func() { grpcServer.Stop(); _ = lis.Close() })
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	c := config.Config{
		Auth: config.AuthConfig{
			AccessSecret: "async-gateway-secret-key-32bytes!",
			Whitelist:    []string{"/blade-auth/oauth/token"},
		},
	}
	c.RestConf = rest.RestConf{Host: "127.0.0.1", Port: 0}
	svcCtx := svc.NewServiceContext(c, broker)
	svcCtx.AuthClient = authv1.NewAuthServiceClient(conn)
	svcCtx.SystemClient = systemv1.NewSystemServiceClient(conn)
	t.Cleanup(svcCtx.Close)

	server := rest.MustNewServer(c.RestConf)
	t.Cleanup(server.Stop)
	handler.RegisterHandlers(server, svcCtx)
	server.AddRoute(rest.Route{
		Method: http.MethodPost,
		Path:   "/blade-test/async-panic",
		Handler: func(http.ResponseWriter, *http.Request) {
			panic("simulated panic for async errorlog")
		},
	})

	require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (8100001, '100001', '管理员', 'administrator', 1, 0)").Error)
	require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (9100001, '100001', 'async_admin', 'fixture', '管理员', '8100001', 1, 0)").Error)
	tok, err := svcCtx.JWTHandler.GenerateToken(jwt.TokenPayload{
		TenantID: "100001",
		UserID:   9100001,
		RoleID:   "8100001",
		RoleName: "administrator",
		Account:  "async_admin",
		UserName: "管理员",
	})
	require.NoError(t, err)

	// 1. 阻塞 Broker Publish，验证写请求与 Panic 500 请求立即返回不被阻塞，放行后仍投递至 System 落库。
	broker.blockPublish()

	postBody, _ := json.Marshal(map[string]any{
		"post_code": "async_post",
		"post_name": "异步审计岗位",
	})
	reqPost := httptest.NewRequest(http.MethodPost, "/blade-system/post/submit", bytes.NewReader(postBody))
	reqPost.Header.Set("Content-Type", "application/json")
	reqPost.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
	reqPost.Header.Set(tenant.HeaderTenantID, "100001")
	wPost := httptest.NewRecorder()

	startPost := time.Now()
	server.ServeHTTP(wPost, reqPost)
	assert.Less(t, time.Since(startPost), 100*time.Millisecond, "阻塞 MQ 时写接口仍应快速返回")
	require.Equal(t, http.StatusOK, wPost.Code)

	crashBody, _ := json.Marshal(map[string]string{
		"password": "PlainPasswordSecret!",
		"phone":    "13812345678",
	})
	reqCrash := httptest.NewRequest(http.MethodPost, "/blade-test/async-panic", bytes.NewReader(crashBody))
	reqCrash.Header.Set("Content-Type", "application/json")
	reqCrash.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
	reqCrash.Header.Set(tenant.HeaderTenantID, "100001")
	wCrash := httptest.NewRecorder()

	startCrash := time.Now()
	server.ServeHTTP(wCrash, reqCrash)
	assert.Less(t, time.Since(startCrash), 100*time.Millisecond, "阻塞 MQ 时 500/Panic 响应仍应快速返回")
	require.Equal(t, http.StatusInternalServerError, wCrash.Code)

	broker.unblockPublish()

	// 验证 System 异步消费并持久化审计日志与脱敏异常日志（列表返回精简字段，详情返回完整脱敏正文）
	var auditLogID string
	require.Eventually(t, func() bool {
		req := httptest.NewRequest(http.MethodGet, "/blade-system/log/api/list?path=/blade-system/post/submit&current=1&size=10", nil)
		req.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
		req.Header.Set(tenant.HeaderTenantID, "100001")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			return false
		}
		var page struct {
			Data struct {
				Records []struct {
					ID          string `json:"id"`
					RequestBody string `json:"request_body"`
				} `json:"records"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Data.Records) == 0 {
			return false
		}
		assert.Empty(t, page.Data.Records[0].RequestBody)
		auditLogID = page.Data.Records[0].ID
		return auditLogID != ""
	}, 3*time.Second, 20*time.Millisecond, "异步缓冲的审计日志应成功投递至 System 落库")

	reqAuditDetail := httptest.NewRequest(http.MethodGet, "/blade-system/log/api/detail?id="+auditLogID, nil)
	reqAuditDetail.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
	reqAuditDetail.Header.Set(tenant.HeaderTenantID, "100001")
	wAuditDetail := httptest.NewRecorder()
	server.ServeHTTP(wAuditDetail, reqAuditDetail)
	require.Equal(t, http.StatusOK, wAuditDetail.Code)
	assert.Contains(t, wAuditDetail.Body.String(), "async_post")

	var errorLogID string
	require.Eventually(t, func() bool {
		req := httptest.NewRequest(http.MethodGet, "/blade-system/log/error/list?path=/blade-test/async-panic&current=1&size=10", nil)
		req.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
		req.Header.Set(tenant.HeaderTenantID, "100001")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "simulated panic for async errorlog") {
			return false
		}
		var page struct {
			Data struct {
				Records []struct {
					ID          string `json:"id"`
					RequestBody string `json:"request_body"`
					StackTrace  string `json:"stack_trace"`
				} `json:"records"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Data.Records) == 0 {
			return false
		}
		assert.Empty(t, page.Data.Records[0].RequestBody)
		assert.Empty(t, page.Data.Records[0].StackTrace)
		errorLogID = page.Data.Records[0].ID
		return errorLogID != ""
	}, 3*time.Second, 20*time.Millisecond, "异步缓冲的异常日志应成功投递至 System 落库")

	reqErrDetail := httptest.NewRequest(http.MethodGet, "/blade-system/log/error/detail?id="+errorLogID, nil)
	reqErrDetail.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
	reqErrDetail.Header.Set(tenant.HeaderTenantID, "100001")
	wErrDetail := httptest.NewRecorder()
	server.ServeHTTP(wErrDetail, reqErrDetail)
	require.Equal(t, http.StatusOK, wErrDetail.Code)
	errDetailBody := wErrDetail.Body.String()
	assert.Contains(t, errDetailBody, "simulated panic for async errorlog")
	assert.NotContains(t, errDetailBody, "PlainPasswordSecret!")
	assert.Contains(t, errDetailBody, "138****5678")

	// 2. 分阶段停机排空：制造延迟发布，验证 PhaseServerStop -> PhaseBackgroundWorker(DrainLogPipelines) -> PhaseMessageQueue(CloseWithContext)
	broker.setDelay(30 * time.Millisecond)
	drainBody, _ := json.Marshal(map[string]any{
		"post_code": "drain_post",
		"post_name": "停机排空岗位",
	})
	reqDrain := httptest.NewRequest(http.MethodPost, "/blade-system/post/submit", bytes.NewReader(drainBody))
	reqDrain.Header.Set("Content-Type", "application/json")
	reqDrain.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
	reqDrain.Header.Set(tenant.HeaderTenantID, "100001")
	wDrain := httptest.NewRecorder()
	server.ServeHTTP(wDrain, reqDrain)
	require.Equal(t, http.StatusOK, wDrain.Code)

	// 停机前验证分阶段执行顺序：DrainLogPipelines 完成后才调用 broker.Close
	lc := lifecycle.NewManager(5 * time.Second)
	lc.Register("servers-stop", lifecycle.PhaseServerStop, func(context.Context) error {
		broker.recordEvent("phase_server_stop")
		return nil
	})
	lc.Register("log-pipelines-drain", lifecycle.PhaseBackgroundWorker, func(ctx context.Context) error {
		err := svcCtx.DrainLogPipelines(ctx)
		broker.recordEvent("phase_drain_done")
		return err
	})
	lc.Register("config-listener-stop", lifecycle.PhaseBackgroundWorker, func(context.Context) error {
		svcCtx.StopConfigHotReload()
		broker.recordEvent("phase_config_stop")
		return nil
	})
	lc.Register("gateway-mq-close", lifecycle.PhaseMessageQueue, func(ctx context.Context) error {
		return svcCtx.CloseWithContext(ctx)
	})

	require.NoError(t, lc.Shutdown(context.Background()))

	events := broker.snapshotEvents()
	idxServerStop := indexOfEvent(events, "phase_server_stop")
	idxConfigStop := indexOfEvent(events, "phase_config_stop")
	idxDrainDone := indexOfEvent(events, "phase_drain_done")
	idxBrokerClose := indexOfEvent(events, "broker_close")
	lastAuditPub := lastIndexOfEvent(events, "publish:"+auditlog.AuditEventTopic)

	require.GreaterOrEqual(t, idxServerStop, 0)
	assert.Less(t, idxServerStop, idxConfigStop)
	assert.Less(t, idxConfigStop, idxDrainDone)
	assert.Less(t, lastAuditPub, idxDrainDone, "在途审计消息必须在 DrainLogPipelines 完成前全部发出")
	assert.Less(t, idxDrainDone, idxBrokerClose, "Broker 关闭必须在 DrainLogPipelines 之后执行")

	// 3. 验证 Broker 失败时异步管线安全触发 Fallback 而不返回错误给网关调用方
	errBroker := newGatingBroker(mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "err-fallback"}))
	errBroker.setError(errors.New("redis stream unavailable"))
	fbCtx := svc.NewServiceContext(c, errBroker)
	require.NoError(t, fbCtx.AuditPipeline.Record(context.Background(), auditlog.Entry{
		TenantID:    "100001",
		Method:      http.MethodPost,
		Path:        "/blade-system/post/submit",
		RequestBody: `{"password":"SecretFallbackPassword"}`,
	}))
	require.NoError(t, fbCtx.ErrorPipeline.Record(context.Background(), errorlog.Entry{
		TenantID:    "100001",
		Method:      http.MethodPost,
		Path:        "/blade-desk/crash",
		ErrorType:   "panic",
		ErrorMsg:    "crash",
		RequestBody: `{"phone":"13812345678"}`,
	}))
	require.NoError(t, fbCtx.DrainLogPipelines(context.Background()))
	require.NoError(t, fbCtx.CloseWithContext(context.Background()))
}

func indexOfEvent(events []string, target string) int {
	for i, ev := range events {
		if ev == target {
			return i
		}
	}
	return -1
}

func lastIndexOfEvent(events []string, target string) int {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i] == target {
			return i
		}
	}
	return -1
}
