// Package metrics 提供 Prometheus HTTP 与 gRPC 监控指标收集器及中间件的单元测试。
package metrics

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMetrics_HTTPMiddlewareAndHandler(t *testing.T) {
	mw := MetricsMiddleware("service-gateway")
	bizHandler := mw(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/blade-auth/oauth/token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":401}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":200}`))
	})

	// 发送 2 次 200 请求和 1 次 401 请求
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/blade-system/user/list", nil)
		rec := httptest.NewRecorder()
		bizHandler(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
	}

	req401 := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/token", nil)
	rec401 := httptest.NewRecorder()
	bizHandler(rec401, req401)
	require.Equal(t, http.StatusUnauthorized, rec401.Code)

	// 记录一次 gRPC 调用指标
	RecordGRPC("service-system", "/system.v1.UserService/GetUser", "OK", 15*time.Millisecond)
	RecordGRPC("service-auth", "/auth.v1.AuthService/Verify", "Unauthenticated", 5*time.Millisecond)

	// 请求 /metrics 验证 Prometheus 文本输出
	metricsReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRec := httptest.NewRecorder()
	MetricsHandler()(metricsRec, metricsReq)

	require.Equal(t, http.StatusOK, metricsRec.Code)
	body := metricsRec.Body.String()

	assert.Contains(t, body, `blade_http_requests_total{method="GET",path="/blade-system/user/list",service="service-gateway",status="200"} 2`)
	assert.Contains(t, body, `blade_http_requests_total{method="POST",path="/blade-auth/oauth/token",service="service-gateway",status="401"} 1`)
	assert.Contains(t, body, `blade_http_request_duration_seconds_count{method="GET",path="/blade-system/user/list",service="service-gateway"} 2`)
	assert.Contains(t, body, `blade_grpc_requests_total{code="OK",method="/system.v1.UserService/GetUser",service="service-system"} 1`)
	assert.Contains(t, body, `blade_grpc_requests_total{code="Unauthenticated",method="/auth.v1.AuthService/Verify",service="service-auth"} 1`)
	assert.Contains(t, body, `blade_grpc_request_duration_seconds_count{method="/system.v1.UserService/GetUser",service="service-system"} 1`)
}

// TestMetrics_StreamingFlush 验证真实中间件链能在请求结束前刷新 SSE 内容并支持 ResponseController 解包。
func TestMetrics_StreamingFlush(t *testing.T) {
	recorder := httptest.NewRecorder()
	handler := MetricsMiddleware("stream-fixture")(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, err := w.Write([]byte("data: ready\n\n"))
		require.NoError(t, err)
		rc := http.NewResponseController(w)
		require.NoError(t, rc.Flush())
		require.True(t, recorder.Flushed, "请求尚未结束时必须已经刷新到底层")
		unwrapper, ok := w.(interface{ Unwrap() http.ResponseWriter })
		require.True(t, ok, "指标采集包装器必须实现 Unwrap()")
		require.Same(t, recorder, unwrapper.Unwrap())
	})
	handler(recorder, httptest.NewRequest(http.MethodGet, "/stream", nil))
}

func TestMetrics_IsolatedCollector(t *testing.T) {
	c := NewCollector()
	c.RecordHTTP("service-desk", "GET", "/blade-desk/notice/list", "200", 8*time.Millisecond)
	c.RecordGRPC("service-desk", "/desk.v1.NoticeService/List", "OK", 4*time.Millisecond)
	c.RecordDB("blade_notice", "query", "OK", 2*time.Millisecond)
	c.RecordSettingsRead("vpn", "vpn.subscription.operator_grant_enabled", "cached", "hit")
	c.RecordSettingsInvalidation("vpn", "vpn.subscription.operator_grant_enabled", "ok")

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	c.Handler()(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()
	assert.Contains(t, body, `blade_http_requests_total{method="GET",path="/blade-desk/notice/list",service="service-desk",status="200"} 1`)
	assert.Contains(t, body, `blade_grpc_requests_total{code="OK",method="/desk.v1.NoticeService/List",service="service-desk"} 1`)
	assert.Contains(t, body, `blade_db_queries_total{operation="query",status="OK",table="blade_notice"} 1`)
	assert.Contains(t, body, `blade_settings_reads_total{key="vpn.subscription.operator_grant_enabled",mode="cached",namespace="vpn",result="hit"} 1`)
	assert.Contains(t, body, `blade_settings_invalidations_total{key="vpn.subscription.operator_grant_enabled",namespace="vpn",result="ok"} 1`)
}

func TestMetrics_JobGoldenSignals_RegistrationNormalizationAndExport(t *testing.T) {
	c := NewCollector()

	// 1. 正常枚举与 5 项黄金指标写入
	c.AddJobInFlight("commerce", "commerce_payment_reconcile", 1)
	c.RecordJobRun("commerce", "commerce_payment_reconcile", JobResultOK, 120*time.Millisecond)
	c.RecordJobRun("commerce", "commerce_payment_reconcile", JobResultError, 45*time.Millisecond)
	c.RecordJobRun("commerce", "commerce_payment_reconcile", JobResultDiscarded, -1)
	c.RecordJobRun("commerce", "commerce_payment_reconcile", JobResultPanic, -1)
	c.RecordJobRun("commerce", "commerce_payment_reconcile", JobResultSkipped, 5*time.Millisecond)
	c.AddJobInFlight("commerce", "commerce_payment_reconcile", -1)
	c.SetJobBacklog("system", "blade_mq_outbox", "dead_letter", 3)

	// 2. 空标签与非法动态结果枚举必须归一化兜底，严禁高基数扩散
	c.RecordJobRun("   ", "", "dynamic_user_12345", 10*time.Millisecond)
	c.SetJobBacklog("", " ", "", -5)
	c.ObserveJobDuration("", "", -2*time.Second)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	c.Handler()(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()

	assert.Contains(t, body, `blade_job_runs_total{job="commerce_payment_reconcile",result="ok",service="commerce"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="commerce_payment_reconcile",result="error",service="commerce"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="commerce_payment_reconcile",result="discarded",service="commerce"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="commerce_payment_reconcile",result="panic",service="commerce"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="commerce_payment_reconcile",result="skipped",service="commerce"} 1`)
	// 仅 ok 与 error 传入非负耗时（skipped、discarded(-1)、panic(-1) 不计入耗时直方图）
	assert.Contains(t, body, `blade_job_duration_seconds_count{job="commerce_payment_reconcile",service="commerce"} 2`)
	assert.Contains(t, body, `blade_job_last_success_timestamp_seconds{job="commerce_payment_reconcile",service="commerce"} `)
	assert.Contains(t, body, `blade_job_in_flight{job="commerce_payment_reconcile",service="commerce"} 0`)
	assert.Contains(t, body, `blade_job_backlog_items{queue="blade_mq_outbox",service="system",state="dead_letter"} 3`)

	// 验证空标签兜底与非法枚举归并至 error
	assert.Contains(t, body, `blade_job_runs_total{job="unknown",result="error",service="unknown"} 1`)
	assert.NotContains(t, body, "dynamic_user_12345")
	assert.Contains(t, body, `blade_job_backlog_items{queue="unknown",service="unknown",state="unknown"} 0`)
	assert.Contains(t, body, `blade_job_duration_seconds_count{job="unknown",service="unknown"} 2`)

	// 验证全局封装与 nil 安全
	var nilCollector *Collector
	assert.NotPanics(t, func() {
		nilCollector.RecordJobRun("svc", "j", JobResultOK, time.Millisecond)
		nilCollector.ObserveJobDuration("svc", "j", time.Millisecond)
		nilCollector.AddJobInFlight("svc", "j", 1)
		nilCollector.SetJobBacklog("svc", "q", "s", 1)
	})

	RecordJobRun("auth", "auth_session_cleanup", JobResultOK, 20*time.Millisecond)
	AddJobInFlight("auth", "auth_session_cleanup", 1)
	AddJobInFlight("auth", "auth_session_cleanup", -1)
	SetJobBacklog("auth", "email_flow", "expired", 7)

	globalRec := httptest.NewRecorder()
	MetricsHandler()(globalRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	globalBody := globalRec.Body.String()
	assert.Contains(t, globalBody, `blade_job_runs_total{job="auth_session_cleanup",result="ok",service="auth"} 1`)
	assert.Contains(t, globalBody, `blade_job_backlog_items{queue="email_flow",service="auth",state="expired"} 7`)
}

func TestMetrics_MQMetrics_RegistrationNormalizationAndExport(t *testing.T) {
	c := NewCollector()

	// 1. 发布计数枚举：ok / error / dropped / fallback，以及 .dlq 主题保留
	c.RecordMQPublish("service-gateway", "blade.audit.api", MQPublishResultOK)
	c.RecordMQPublish("service-gateway", "blade.audit.api", MQPublishResultError)
	c.RecordMQPublish("service-gateway", "blade.audit.api", MQPublishResultDropped)
	c.RecordMQPublish("service-gateway", "blade.audit.api", MQPublishResultFallback)
	c.RecordMQPublish("service-system", "blade.log.error.dlq", MQPublishResultOK)

	// 2. 消费计数与耗时：queue / broadcast / memory 与 ok / retry / dlq / panic / reclaimed
	c.RecordMQConsume("service-system", "blade.audit.api", MQConsumeModeQueue, MQConsumeResultOK, 12*time.Millisecond)
	c.RecordMQConsume("service-system", "blade.audit.api", MQConsumeModeQueue, MQConsumeResultRetry, 8*time.Millisecond)
	c.RecordMQConsume("service-system", "blade.audit.api", MQConsumeModeQueue, MQConsumeResultDLQ, 5*time.Millisecond)
	c.RecordMQConsume("service-system", "blade.audit.api", MQConsumeModeQueue, MQConsumeResultPanic, 3*time.Millisecond)
	c.RecordMQConsume("service-system", "blade.audit.api", MQConsumeModeQueue, MQConsumeResultReclaimed, -1)
	c.RecordMQConsume("service-gateway", "blade.rbac.changed", MQConsumeModeBroadcast, MQConsumeResultOK, 2*time.Millisecond)
	c.RecordMQConsume("service-desk", "blade.notice", MQConsumeModeMemory, MQConsumeResultOK, 1*time.Millisecond)

	// 3. Stream 积压长度与 Pending 数：length / pending
	c.SetMQStreamBacklog("service-system", "blade.audit.api", MQStreamStateLength, 128)
	c.SetMQStreamBacklog("service-system", "blade.audit.api", MQStreamStatePending, 4)

	// 4. 空标签、负数与高基数非法枚举必须安全归一化，严禁泄露动态值
	c.RecordMQPublish("  ", "", "msg_id_1782390182301")
	c.RecordMQConsume("", " ", "tenant_100001", "trace_abc", -5*time.Millisecond)
	c.SetMQStreamBacklog("", "", "user_999", -10)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	c.Handler()(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()

	assert.Contains(t, body, `blade_mq_publish_total{result="ok",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_publish_total{result="error",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_publish_total{result="dropped",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_publish_total{result="fallback",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_publish_total{result="ok",service="service-system",topic="blade.log.error.dlq"} 1`)

	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="ok",service="service-system",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="retry",service="service-system",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="dlq",service="service-system",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="panic",service="service-system",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="reclaimed",service="service-system",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="broadcast",result="ok",service="service-gateway",topic="blade.rbac.changed"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="memory",result="ok",service="service-desk",topic="blade.notice"} 1`)

	// reclaimed 传入 -1 不计入直方图，仅 ok/retry/dlq/panic 共 4 次计入 queue 耗时
	assert.Contains(t, body, `blade_mq_consume_duration_seconds_count{mode="queue",service="service-system",topic="blade.audit.api"} 4`)
	assert.Contains(t, body, `blade_mq_consume_duration_seconds_count{mode="broadcast",service="service-gateway",topic="blade.rbac.changed"} 1`)
	assert.Contains(t, body, `blade_mq_consume_duration_seconds_count{mode="memory",service="service-desk",topic="blade.notice"} 1`)

	assert.Contains(t, body, `blade_mq_stream_backlog{service="service-system",state="length",topic="blade.audit.api"} 128`)
	assert.Contains(t, body, `blade_mq_stream_backlog{service="service-system",state="pending",topic="blade.audit.api"} 4`)

	// 验证空标签兜底与非法枚举归一化，且禁止高基数动态值进入序列
	assert.Contains(t, body, `blade_mq_publish_total{result="error",service="unknown",topic="unknown"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="unknown",result="unknown",service="unknown",topic="unknown"} 1`)
	assert.Contains(t, body, `blade_mq_stream_backlog{service="unknown",state="unknown",topic="unknown"} 0`)
	assert.NotContains(t, body, "msg_id_1782390182301")
	assert.NotContains(t, body, "tenant_100001")
	assert.NotContains(t, body, "trace_abc")
	assert.NotContains(t, body, "user_999")

	// 验证指标元数据的标签名严格限制在低基数白名单内
	families, err := c.Registry.Gather()
	require.NoError(t, err)
	forbiddenLabels := map[string]bool{
		"msg_id": true, "tenant_id": true, "trace_id": true, "user_id": true,
	}
	expectedMQMetrics := map[string][]string{
		"blade_mq_publish_total":            {"service", "topic", "result"},
		"blade_mq_consume_total":            {"service", "topic", "mode", "result"},
		"blade_mq_consume_duration_seconds": {"service", "topic", "mode"},
		"blade_mq_stream_backlog":           {"service", "topic", "state"},
	}
	seenMQMetrics := make(map[string]bool)
	for _, fam := range families {
		wantLabels, isMQ := expectedMQMetrics[fam.GetName()]
		if !isMQ {
			continue
		}
		seenMQMetrics[fam.GetName()] = true
		for _, m := range fam.GetMetric() {
			gotLabels := make([]string, 0, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				assert.False(t, forbiddenLabels[lp.GetName()], "禁止写入高基数标签 %s", lp.GetName())
				gotLabels = append(gotLabels, lp.GetName())
			}
			assert.ElementsMatch(t, wantLabels, gotLabels)
		}
	}
	assert.Len(t, seenMQMetrics, len(expectedMQMetrics))

	// 验证 nil Collector 安全与包级全局辅助函数
	var nilCollector *Collector
	assert.NotPanics(t, func() {
		nilCollector.RecordMQPublish("svc", "topic", MQPublishResultOK)
		nilCollector.RecordMQConsume("svc", "topic", MQConsumeModeQueue, MQConsumeResultOK, time.Millisecond)
		nilCollector.SetMQStreamBacklog("svc", "topic", MQStreamStateLength, 1)
	})

	RecordMQPublish("service-auth", "blade.auth.event", MQPublishResultOK)
	RecordMQConsume("service-auth", "blade.auth.event", MQConsumeModeQueue, MQConsumeResultOK, 6*time.Millisecond)
	SetMQStreamBacklog("service-auth", "blade.auth.event", MQStreamStateLength, 10)

	globalRec := httptest.NewRecorder()
	MetricsHandler()(globalRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	globalBody := globalRec.Body.String()
	assert.Contains(t, globalBody, `blade_mq_publish_total{result="ok",service="service-auth",topic="blade.auth.event"} 1`)
	assert.Contains(t, globalBody, `blade_mq_consume_total{mode="queue",result="ok",service="service-auth",topic="blade.auth.event"} 1`)
	assert.Contains(t, globalBody, `blade_mq_stream_backlog{service="service-auth",state="length",topic="blade.auth.event"} 10`)
}

func TestMetrics_LogPipelineEvents_RegistrationNormalizationAndExport(t *testing.T) {
	c := NewCollector()

	c.RecordLogPipelineEvent("service-gateway", "blade.audit.api", LogPipelineResultQueued)
	c.RecordLogPipelineEvent("service-gateway", "blade.audit.api", LogPipelineResultOK)
	c.RecordLogPipelineEvent("service-gateway", "blade.audit.api", LogPipelineResultDropped)
	c.RecordLogPipelineEvent("service-gateway", "blade.audit.api", LogPipelineResultFallback)
	c.RecordLogPipelineEvent("service-gateway", "blade.audit.api", LogPipelineResultError)
	// 空标签与非法动态结果枚举必须归一化兜底，严禁高基数扩散
	c.RecordLogPipelineEvent("  ", "", "dynamic_trace_998877")

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	c.Handler()(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()

	assert.Contains(t, body, `blade_logpipeline_events_total{result="queued",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_logpipeline_events_total{result="ok",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_logpipeline_events_total{result="dropped",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_logpipeline_events_total{result="fallback",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_logpipeline_events_total{result="error",service="service-gateway",topic="blade.audit.api"} 1`)
	assert.Contains(t, body, `blade_logpipeline_events_total{result="error",service="unknown",topic="unknown"} 1`)
	assert.NotContains(t, body, "dynamic_trace_998877")
	assert.NotContains(t, body, "blade_mq_publish_total")

	// 验证标签名严格限制在 service / topic / result 低基数白名单内
	families, err := c.Registry.Gather()
	require.NoError(t, err)
	found := false
	for _, fam := range families {
		if fam.GetName() != "blade_logpipeline_events_total" {
			continue
		}
		found = true
		for _, m := range fam.GetMetric() {
			gotLabels := make([]string, 0, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				gotLabels = append(gotLabels, lp.GetName())
			}
			assert.ElementsMatch(t, []string{"service", "topic", "result"}, gotLabels)
		}
	}
	assert.True(t, found)

	// 验证 nil Collector 安全与包级全局辅助函数
	var nilCollector *Collector
	assert.NotPanics(t, func() {
		nilCollector.RecordLogPipelineEvent("svc", "topic", LogPipelineResultQueued)
	})

	RecordLogPipelineEvent("service-gateway", "blade.log.error", LogPipelineResultQueued)
	globalRec := httptest.NewRecorder()
	MetricsHandler()(globalRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Contains(t, globalRec.Body.String(), `blade_logpipeline_events_total{result="queued",service="service-gateway",topic="blade.log.error"} 1`)
}

func TestNormalizePath_AntiHighCardinality(t *testing.T) {
	ResetPathNormalizers()
	t.Cleanup(ResetPathNormalizers)

	assert.Equal(t, "/blade-system/user/:id", NormalizePath("/blade-system/user/1782390182301"))
	assert.Equal(t, "/blade-system/dept/:id/detail", NormalizePath("/blade-system/dept/550e8400-e29b-41d4-a716-446655440000/detail"))
	assert.Equal(t, "/blade-system/user/list", NormalizePath("/blade-system/user/list"))
	assert.Equal(t, "/blade-commerce/payment/settings", NormalizePath("/blade-commerce/payment/settings"))
	assert.Equal(t, "/", NormalizePath(""))

	RegisterPathNormalizer(func(rawPath string) (string, bool) {
		const prefix = "/blade-custom/callback/"
		if !strings.HasPrefix(rawPath, prefix) {
			return "", false
		}
		rest := strings.TrimPrefix(rawPath, prefix)
		segs := strings.Split(rest, "/")
		if len(segs) >= 2 && segs[0] != "" && segs[1] != "" {
			return "/blade-custom/callback/:channel/:merchant_id", true
		}
		return "", false
	})

	assert.Equal(t, "/blade-custom/callback/:channel/:merchant_id", NormalizePath("/blade-custom/callback/WECHAT/9007199254740999"))
	assert.Equal(t, "/blade-custom/callback/:channel/:merchant_id", NormalizePath("blade-custom/callback/ALIPAY/random-merchant"))
	assert.Equal(t, "/blade-custom/callback/single", NormalizePath("/blade-custom/callback/single"))

	ResetPathNormalizers()
	assert.Equal(t, "/users/:id/", NormalizePath("users/12345/"))
	assert.Equal(t, "/a//:id", NormalizePath("/a//999"))
	allocs := testing.AllocsPerRun(100, func() {
		if NormalizePath("/blade-system/user/list") != "/blade-system/user/list" {
			t.Fatal("unexpected normalized path")
		}
	})
	assert.Zero(t, allocs, "无自定义路径规则且无动态段时 NormalizePath 应零堆分配")
}

func TestGrafanaDashboard_PromQLMetricsAlignment(t *testing.T) {
	dashboardPath := filepath.Join("..", "..", "deploy", "docker-compose", "grafana", "dashboards", "go-blade-overview.json")
	rawBytes, err := os.ReadFile(dashboardPath)
	require.NoError(t, err, "Grafana 黄金指标大盘文件应存在")

	var dash struct {
		UID    string `json:"uid"`
		Title  string `json:"title"`
		Panels []struct {
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	require.NoError(t, json.Unmarshal(rawBytes, &dash))
	assert.Equal(t, "go-blade-golden-signals", dash.UID)
	require.GreaterOrEqual(t, len(dash.Panels), 6)

	// 采集一次真实 Collector 输出的所有 blade_* 指标名，确保 Grafana 面板中引用的每个 blade_* 指标均真实存在
	c := NewCollector()
	c.RecordHTTP("service-gateway", "GET", "/ping", "200", time.Millisecond)
	c.RecordGRPC("service-system", "/system.v1.SystemService/GetUser", "OK", time.Millisecond)
	c.RecordDB("blade_user", "query", "OK", time.Millisecond)

	rec := httptest.NewRecorder()
	c.Handler()(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	exposedBody := rec.Body.String()

	reMetric := regexp.MustCompile(`blade_[a-z0-9_]+`)
	referenced := reMetric.FindAllString(string(rawBytes), -1)
	require.NotEmpty(t, referenced)
	for _, m := range referenced {
		assert.True(t, strings.Contains(exposedBody, m), "Grafana Dashboard 引用的指标 %s 未在 pkg/metrics 中暴露", m)
	}
}

func TestCollector_RegisterTo_IdempotentAndIsolated(t *testing.T) {
	c1 := NewCollector()
	c2 := NewCollector()

	c1.RecordHTTP("service-gateway", "GET", "/blade-system/user/list", "200", 5*time.Millisecond)
	c1.RecordGRPC("service-system", "/system.v1.UserService/GetUser", "OK", 2*time.Millisecond)
	c1.RecordDB("blade_user", "query", "OK", time.Millisecond)
	c1.RecordSettingsRead("system", "site.title", "cached", "hit")
	c1.RecordSettingsInvalidation("system", "site.title", "ok")
	c1.AddJobInFlight("system", "log_cleanup", 1)
	c1.RecordJobRun("system", "log_cleanup", JobResultOK, 10*time.Millisecond)
	c1.SetJobBacklog("system", "blade_mq_outbox", "pending", 2)
	c1.RecordMQPublish("service-gateway", "blade.audit.api", MQPublishResultOK)
	c1.RecordMQConsume("service-system", "blade.audit.api", MQConsumeModeQueue, MQConsumeResultOK, 3*time.Millisecond)
	c1.SetMQStreamBacklog("service-system", "blade.audit.api", MQStreamStateLength, 5)
	c1.RecordLogPipelineEvent("service-gateway", "blade.audit.api", LogPipelineResultQueued)
	c1.RecordCacheRequest("system:dict", CacheRequestHit)
	c1.RecordCacheLoad("system:dict", CacheLoadOK)
	c1.RecordCacheInvalidation("system:dict", CacheInvalidationModeScopeEpoch, CacheInvalidationResultOK)
	c1.ObserveCacheOperation("system:dict", CacheOperationGet, 2*time.Millisecond)

	targetReg := prometheus.NewRegistry()
	require.NoError(t, c1.RegisterTo(targetReg))
	// 重复注册同一 Collector 必须幂等成功
	require.NoError(t, c1.RegisterTo(targetReg))
	// 再次注册另一 Collector 同名指标亦应触发 AlreadyRegisteredError 并被幂等忽略
	require.NoError(t, c2.RegisterTo(targetReg))

	rec := httptest.NewRecorder()
	promhttp.HandlerFor(targetReg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()

	expectedMetrics := []string{
		"blade_http_requests_total",
		"blade_http_request_duration_seconds",
		"blade_grpc_requests_total",
		"blade_grpc_request_duration_seconds",
		"blade_db_queries_total",
		"blade_db_query_duration_seconds",
		"blade_settings_reads_total",
		"blade_settings_invalidations_total",
		"blade_job_runs_total",
		"blade_job_duration_seconds",
		"blade_job_last_success_timestamp_seconds",
		"blade_job_in_flight",
		"blade_job_backlog_items",
		"blade_mq_publish_total",
		"blade_mq_consume_total",
		"blade_mq_consume_duration_seconds",
		"blade_mq_stream_backlog",
		"blade_logpipeline_events_total",
		"blade_cache_requests_total",
		"blade_cache_loads_total",
		"blade_cache_invalidations_total",
		"blade_cache_operation_duration_seconds",
	}
	for _, metricName := range expectedMetrics {
		assert.Contains(t, body, metricName, "自定义 Registry 应包含全部 22 项指标: %s", metricName)
	}

	// 验证 c2 自身独立的 Registry 未被 c1 的样本污染
	c2Rec := httptest.NewRecorder()
	c2.Handler()(c2Rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.NotContains(t, c2Rec.Body.String(), "/blade-system/user/list")

	// 验证 nil 边界安全返回错误且不 panic
	var nilCollector *Collector
	assert.Error(t, nilCollector.RegisterTo(targetReg))
	assert.Error(t, c1.RegisterTo(nil))
}

func TestRegisterToDefaultPrometheus_ConcurrentIdempotent(t *testing.T) {
	DefaultCollector().RecordHTTP("service-gateway", "GET", "/blade-system/menu/routes", "200", time.Millisecond)

	const workers = 8
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			errs <- RegisterToDefaultPrometheus()
		}()
	}
	for i := 0; i < workers; i++ {
		require.NoError(t, <-errs)
	}

	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "blade_http_requests_total")
}

func TestMetrics_CacheMetrics_RegistrationNormalizationAndExport(t *testing.T) {
	c := NewCollector()

	// 1. 合法白名单枚举写入
	for _, res := range []string{
		CacheRequestHit, CacheRequestNegHit, CacheRequestMiss,
		CacheRequestLocalHit, CacheRequestError, CacheRequestCorrupt,
	} {
		c.RecordCacheRequest("system:dict", res)
	}
	for _, res := range []string{
		CacheLoadOK, CacheLoadNotFound, CacheLoadError,
		CacheLoadPanic, CacheLoadStaleSkip, CacheLoadOversizeSkip,
	} {
		c.RecordCacheLoad("system:dict", res)
	}
	for _, mode := range []string{
		CacheInvalidationModeKey, CacheInvalidationModeScopeEpoch,
		CacheInvalidationModeGlobalEpoch, CacheInvalidationModePrefix,
	} {
		c.RecordCacheInvalidation("system:dict", mode, CacheInvalidationResultOK)
	}
	c.RecordCacheInvalidation("system:dict", CacheInvalidationModeKey, CacheInvalidationResultRetryOK)
	c.RecordCacheInvalidation("system:dict", CacheInvalidationModeKey, CacheInvalidationResultFailed)

	for _, op := range []string{
		CacheOperationGet, CacheOperationSet, CacheOperationLoad, CacheOperationInvalidate,
	} {
		c.ObserveCacheOperation("system:dict", op, 5*time.Millisecond)
	}

	// 2. 非法高基数枚举、空标签与负耗时必须安全归一化，严禁高基数扩散
	c.RecordCacheRequest("  ", "tenant_100001")
	c.RecordCacheLoad("", "user_998877")
	c.RecordCacheInvalidation("  ", "dynamic_mode_123", "dynamic_res_456")
	c.ObserveCacheOperation("", "dynamic_op_789", 10*time.Millisecond)
	c.ObserveCacheOperation("system:dict", CacheOperationGet, -5*time.Millisecond)

	rec := httptest.NewRecorder()
	c.Handler()(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()

	assert.Contains(t, body, `blade_cache_requests_total{namespace="system:dict",result="hit"} 1`)
	assert.Contains(t, body, `blade_cache_requests_total{namespace="system:dict",result="neg_hit"} 1`)
	assert.Contains(t, body, `blade_cache_requests_total{namespace="system:dict",result="miss"} 1`)
	assert.Contains(t, body, `blade_cache_requests_total{namespace="system:dict",result="local_hit"} 1`)
	assert.Contains(t, body, `blade_cache_requests_total{namespace="system:dict",result="error"} 1`)
	assert.Contains(t, body, `blade_cache_requests_total{namespace="system:dict",result="corrupt"} 1`)
	assert.Contains(t, body, `blade_cache_requests_total{namespace="unknown",result="error"} 1`)

	assert.Contains(t, body, `blade_cache_loads_total{namespace="system:dict",result="ok"} 1`)
	assert.Contains(t, body, `blade_cache_loads_total{namespace="system:dict",result="not_found"} 1`)
	assert.Contains(t, body, `blade_cache_loads_total{namespace="system:dict",result="error"} 1`)
	assert.Contains(t, body, `blade_cache_loads_total{namespace="system:dict",result="panic"} 1`)
	assert.Contains(t, body, `blade_cache_loads_total{namespace="system:dict",result="stale_skip"} 1`)
	assert.Contains(t, body, `blade_cache_loads_total{namespace="system:dict",result="oversize_skip"} 1`)
	assert.Contains(t, body, `blade_cache_loads_total{namespace="unknown",result="error"} 1`)

	assert.Contains(t, body, `blade_cache_invalidations_total{mode="key",namespace="system:dict",result="ok"} 1`)
	assert.Contains(t, body, `blade_cache_invalidations_total{mode="scope_epoch",namespace="system:dict",result="ok"} 1`)
	assert.Contains(t, body, `blade_cache_invalidations_total{mode="global_epoch",namespace="system:dict",result="ok"} 1`)
	assert.Contains(t, body, `blade_cache_invalidations_total{mode="prefix",namespace="system:dict",result="ok"} 1`)
	assert.Contains(t, body, `blade_cache_invalidations_total{mode="key",namespace="system:dict",result="retry_ok"} 1`)
	assert.Contains(t, body, `blade_cache_invalidations_total{mode="key",namespace="system:dict",result="failed"} 1`)
	assert.Contains(t, body, `blade_cache_invalidations_total{mode="unknown",namespace="unknown",result="failed"} 1`)

	// 验证负耗时被跳过，get count 仍为 1
	assert.Contains(t, body, `blade_cache_operation_duration_seconds_count{namespace="system:dict",operation="get"} 1`)
	assert.Contains(t, body, `blade_cache_operation_duration_seconds_count{namespace="system:dict",operation="set"} 1`)
	assert.Contains(t, body, `blade_cache_operation_duration_seconds_count{namespace="system:dict",operation="load"} 1`)
	assert.Contains(t, body, `blade_cache_operation_duration_seconds_count{namespace="system:dict",operation="invalidate"} 1`)
	assert.Contains(t, body, `blade_cache_operation_duration_seconds_count{namespace="unknown",operation="unknown"} 1`)

	// 验证动态非法字符串未泄露至监控输出
	for _, forbidden := range []string{"tenant_100001", "user_998877", "dynamic_mode_123", "dynamic_res_456", "dynamic_op_789"} {
		assert.NotContains(t, body, forbidden)
	}

	// 验证标签名白名单
	families, err := c.Registry.Gather()
	require.NoError(t, err)
	expectedCacheMetrics := map[string][]string{
		"blade_cache_requests_total":             {"namespace", "result"},
		"blade_cache_loads_total":                {"namespace", "result"},
		"blade_cache_invalidations_total":        {"namespace", "mode", "result"},
		"blade_cache_operation_duration_seconds": {"namespace", "operation"},
	}
	seen := make(map[string]bool)
	for _, fam := range families {
		wantLabels, ok := expectedCacheMetrics[fam.GetName()]
		if !ok {
			continue
		}
		seen[fam.GetName()] = true
		for _, m := range fam.GetMetric() {
			gotLabels := make([]string, 0, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				gotLabels = append(gotLabels, lp.GetName())
			}
			assert.ElementsMatch(t, wantLabels, gotLabels)
		}
	}
	assert.Len(t, seen, len(expectedCacheMetrics))

	// 验证 nil Collector 安全与包级封装函数
	var nilCollector *Collector
	assert.NotPanics(t, func() {
		nilCollector.RecordCacheRequest("ns", CacheRequestHit)
		nilCollector.RecordCacheLoad("ns", CacheLoadOK)
		nilCollector.RecordCacheInvalidation("ns", CacheInvalidationModeKey, CacheInvalidationResultOK)
		nilCollector.ObserveCacheOperation("ns", CacheOperationGet, time.Millisecond)
	})

	RecordCacheRequest("gateway:perms", CacheRequestHit)
	RecordCacheLoad("gateway:perms", CacheLoadOK)
	RecordCacheInvalidation("gateway:perms", CacheInvalidationModeScopeEpoch, CacheInvalidationResultOK)
	ObserveCacheOperation("gateway:perms", CacheOperationLoad, 3*time.Millisecond)

	globalRec := httptest.NewRecorder()
	MetricsHandler()(globalRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	globalBody := globalRec.Body.String()
	assert.Contains(t, globalBody, `blade_cache_requests_total{namespace="gateway:perms",result="hit"} 1`)
	assert.Contains(t, globalBody, `blade_cache_loads_total{namespace="gateway:perms",result="ok"} 1`)
	assert.Contains(t, globalBody, `blade_cache_invalidations_total{mode="scope_epoch",namespace="gateway:perms",result="ok"} 1`)
	assert.Contains(t, globalBody, `blade_cache_operation_duration_seconds_count{namespace="gateway:perms",operation="load"} 1`)
}
