// Package auditlog 提供敏感字段脱敏与 API 操作审计日志中间件的单元测试。
package auditlog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaskPhone_And_MaskJSON(t *testing.T) {
	assert.Equal(t, "138****5678", MaskPhone("13812345678"))
	assert.Equal(t, "139****0000", MaskPhone(" 13900000000 "))
	assert.Equal(t, "", MaskPhone(""))

	rawPayload := map[string]any{
		"account":       "admin",
		"password":      "PlainSecret123!",
		"old_password":  "OldPass456",
		"newPassword":   "NewPass789",
		"access_token":  "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
		"refreshToken":  "rt-secret-token",
		"captcha_code":  "8421",
		"secret":        "top-secret-key",
		"phone":         "13812345678",
		"mobile":        "15987654321",
		"nested_object": map[string]any{"user_password": "stay_plain_or_mask", "password": "inner_password", "phone": "18611112222"},
	}
	rawBytes, err := json.Marshal(rawPayload)
	require.NoError(t, err)

	maskedStr := MaskJSON(rawBytes)
	var maskedMap map[string]any
	require.NoError(t, json.Unmarshal([]byte(maskedStr), &maskedMap))

	assert.Equal(t, "admin", maskedMap["account"])
	assert.Equal(t, MaskedPlaceholder, maskedMap["password"])
	assert.Equal(t, MaskedPlaceholder, maskedMap["old_password"])
	assert.Equal(t, MaskedPlaceholder, maskedMap["newPassword"])
	assert.Equal(t, MaskedPlaceholder, maskedMap["access_token"])
	assert.Equal(t, MaskedPlaceholder, maskedMap["refreshToken"])
	assert.Equal(t, MaskedPlaceholder, maskedMap["captcha_code"])
	assert.Equal(t, MaskedPlaceholder, maskedMap["secret"])
	assert.Equal(t, "138****5678", maskedMap["phone"])
	assert.Equal(t, "159****4321", maskedMap["mobile"])

	nested := maskedMap["nested_object"].(map[string]any)
	assert.Equal(t, MaskedPlaceholder, nested["password"])
	assert.Equal(t, "186****2222", nested["phone"])

	// 非 JSON 输入安全回退
	nonJSON := MaskJSON([]byte("plain text body"))
	assert.Equal(t, "plain text body", nonJSON)
}

// TestMaskPasswordResetJSON 验证重置凭据及嵌套确认密码统一脱敏。
func TestMaskPasswordResetJSON(t *testing.T) {
	raw := []byte(`{"confirmPassword":"one","nested":{"confirm_password":"two","newPassword":"three","emailCode":"123456","transaction":"four"}}`)
	assert.JSONEq(t, `{"confirmPassword":"******","nested":{"confirm_password":"******","newPassword":"******","emailCode":"******","transaction":"******"}}`, MaskJSON(raw))
}

type chanRecorder chan Entry

func (c chanRecorder) Record(_ context.Context, entry Entry) error {
	c <- entry
	return nil
}

func TestAuditMiddleware_Desensitization_And_BodyPreservation(t *testing.T) {
	tpHolder, err := trace.InitTracer(trace.Config{
		ServiceName: "test-audit-service",
		Sampler:     1.0,
	})
	require.NoError(t, err)
	defer func() { _ = tpHolder.Shutdown(context.Background()) }()

	memRecorder := NewMemoryRecorder(100)
	sinkCh := make(chanRecorder, 1)

	multiRec := NewMultiRecorder(memRecorder, sinkCh)
	auditMW := AuditMiddleware("service-gateway", multiRec)

	var downstreamDecoded map[string]any
	handler := auditMW(func(w http.ResponseWriter, r *http.Request) {
		err := json.NewDecoder(r.Body).Decode(&downstreamDecoded)
		require.NoError(t, err)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"code":200}`)
	})

	reqBody, _ := json.Marshal(map[string]any{
		"account":  "new_user",
		"password": "MyRawPassword999",
		"phone":    "13812345678",
	})

	req := httptest.NewRequest(http.MethodPost, "/blade-system/user/submit?source=admin", bytes.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Forwarded-For", "10.20.30.40")

	ctx := tenant.WithTenant(req.Context(), "100001")
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   9007199254740993,
		Account:  "super_admin",
	})
	ctx, span := trace.StartSpan(ctx, "POST /blade-system/user/submit")
	expectedTraceID := trace.TraceIDFromContext(ctx)

	w := httptest.NewRecorder()
	handler(w, req.WithContext(ctx))
	span.End()

	// 1. 验证下游 Handler 读取到的依然是未经修改的原始密码与手机号
	assert.Equal(t, "MyRawPassword999", downstreamDecoded["password"])
	assert.Equal(t, "13812345678", downstreamDecoded["phone"])

	// 2. 验证未配置可信代理时忽略伪造的 X-Forwarded-For，记录直连对端 IP；配置可信网段后正常解析代理链路。
	entries := memRecorder.Entries()
	require.Len(t, entries, 1)
	entry := entries[0]
	assert.Equal(t, "100001", entry.TenantID)
	assert.Equal(t, "service-gateway", entry.ServiceName)
	assert.Equal(t, int64(9007199254740993), entry.UserID.Int64())
	assert.Equal(t, "super_admin", entry.Account)
	assert.Equal(t, http.MethodPost, entry.Method)
	assert.Equal(t, "/blade-system/user/submit", entry.Path)
	assert.Equal(t, "source=admin", entry.Query)
	assert.Equal(t, http.StatusCreated, entry.StatusCode)
	assert.Equal(t, "192.0.2.1", entry.ClientIP)
	assert.Equal(t, expectedTraceID, entry.TraceID)
	assert.NotContains(t, entry.RequestBody, "MyRawPassword999")
	assert.Contains(t, entry.RequestBody, MaskedPlaceholder)
	assert.Contains(t, entry.RequestBody, "138****5678")

	trustedRec := NewMemoryRecorder(10)
	trustedMW := AuditMiddleware("service-gateway", trustedRec, WithTrustedProxyCIDRs("192.0.2.0/24"))(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	trustedReq := httptest.NewRequest(http.MethodPost, "/blade-system/user/submit", bytes.NewReader([]byte(`{"account":"a"}`)))
	trustedReq.Header.Set("X-Forwarded-For", "10.20.30.40")
	trustedMW(httptest.NewRecorder(), trustedReq)
	require.Len(t, trustedRec.Entries(), 1)
	assert.Equal(t, "10.20.30.40", trustedRec.Entries()[0].ClientIP)

	// 验证 responseRecorder 透传 http.Flusher 与 http.ResponseController.Unwrap()。
	flushedRec := NewMemoryRecorder(10)
	flushedW := httptest.NewRecorder()
	AuditMiddleware("service-gateway", flushedRec)(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		require.NoError(t, rc.Flush())
		_ = rc.SetWriteDeadline(time.Now().Add(time.Second))
		w.WriteHeader(http.StatusOK)
	})(flushedW, httptest.NewRequest(http.MethodPost, "/sse-check", nil))
	assert.True(t, flushedW.Flushed)

	// 3. 验证 MultiRecorder 同步将审计记录分发至下游 Recorder
	select {
	case eventReceived := <-sinkCh:
		assert.Equal(t, entry.Path, eventReceived.Path)
		assert.Equal(t, entry.TraceID, eventReceived.TraceID)
	default:
		t.Fatal("expected audit entry to be dispatched to secondary recorder")
	}
}

func TestMaskIDCard_MaskString_And_RingBufferEviction(t *testing.T) {
	// 1. 身份证号脱敏
	assert.Equal(t, "", MaskIDCard("   "))
	assert.Equal(t, "110101********1234", MaskIDCard("110101199003071234"))
	assert.Equal(t, "110101********123X", MaskIDCard("110101900307123X"))
	assert.Equal(t, "1****5", MaskIDCard("12345"))
	assert.Equal(t, MaskedPlaceholder, MaskPhone("12"))
	assert.Equal(t, "1****4", MaskPhone("1234"))

	// 2. MaskString 按键名脱敏
	assert.Equal(t, MaskedPlaceholder, MaskString("Old_Password", "secret123"))
	assert.Equal(t, "138****5678", MaskString("contact_number", "13812345678"))
	assert.Equal(t, "110101********1234", MaskString("id_card", "110101199003071234"))
	assert.Equal(t, "normal_val", MaskString("username", "normal_val"))

	// 3. MaskJSON 边界：含尾随垃圾字符的非 JSON、超长 UTF-8 截断与数组嵌套
	nonJSONWithSpace := "123456 not a json payload"
	assert.Equal(t, nonJSONWithSpace, MaskJSON([]byte(nonJSONWithSpace)))

	longChinese := bytes.Repeat([]byte("中文测试"), 200) // 800 字符 > 512
	truncated := MaskJSON(longChinese)
	assert.True(t, utf8.ValidString(truncated), "截断后的多字节 UTF-8 字符串必须保持合法编码")
	assert.Contains(t, truncated, "...(truncated)")

	// 4. MemoryRecorder 环形容量上限淘汰验证
	ring := NewMemoryRecorder(3)
	for i := 1; i <= 5; i++ {
		require.NoError(t, ring.Record(context.Background(), Entry{
			Account: "user",
			Path:    string(rune('A' + i - 1)),
		}))
	}
	entries := ring.Entries()
	require.Len(t, entries, 3)
	assert.Equal(t, "C", entries[0].Path)
	assert.Equal(t, "D", entries[1].Path)
	assert.Equal(t, "E", entries[2].Path)
}

func FuzzMaskJSON(f *testing.F) {
	f.Add([]byte(`{"account":"admin","password":"123","phone":"13800138000","id_card":"110101199003071234"}`))
	f.Add([]byte(`[{"secret":"abc"},{"nested":{"refresh_token":"xyz"}}]`))
	f.Add([]byte(`12345 trailing garbage`))
	f.Add([]byte(`invalid json {`))
	f.Add([]byte(``))

	f.Fuzz(func(t *testing.T, raw []byte) {
		assert.NotPanics(t, func() {
			res := MaskJSON(raw)
			if utf8.Valid(raw) {
				assert.True(t, utf8.ValidString(res))
			}
		})
	})
}

func TestNewAsyncMQRecorder(t *testing.T) {
	broker := mq.NewMemoryBroker(mq.Config{
		Driver:      mq.DriverMemory,
		ServiceName: "audit-async-test",
	})
	defer func() { _ = broker.Close(context.Background()) }()

	received := make(chan Entry, 2)
	require.NoError(t, broker.Subscribe(AuditEventTopic, func(_ context.Context, msg mq.Message) error {
		var e Entry
		if err := msg.DecodeJSON(&e); err == nil {
			received <- e
		}
		return nil
	}))

	rec := NewAsyncMQRecorder(broker, AsyncMQOptions{
		BufferSize:  8,
		Workers:     1,
		Fallback:    NewLogRecorder(),
		ServiceName: "service-gateway",
	})
	ctx := tenant.WithTenant(context.Background(), "100001")
	require.NoError(t, rec.Record(ctx, Entry{
		TenantID: "100001",
		Method:   http.MethodPost,
		Path:     "/blade-system/user/submit",
	}))
	require.NoError(t, rec.Close(context.Background()))

	select {
	case got := <-received:
		assert.NotZero(t, got.ID)
		assert.False(t, got.CreatedAt.IsZero())
		assert.Equal(t, time.UTC, got.CreatedAt.Location())
		assert.Equal(t, "100001", got.TenantID)
		assert.Equal(t, "/blade-system/user/submit", got.Path)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async audit entry")
	}
}

func TestMaskRawQuery_DesensitizationAndRuneTruncation(t *testing.T) {
	ResetSensitiveKeys()
	t.Cleanup(ResetSensitiveKeys)

	assert.Equal(t, "", MaskRawQuery(""))
	assert.Equal(t, "source=admin&page=1&size=20", MaskRawQuery("source=admin&page=1&size=20"))

	// 1. 内置敏感键、手机号、身份证号与 URL 编码键
	raw := "source=admin&password=MySecret123&access_token=jwt-abc&Access%5FToken=jwt-encoded&api-key=k-123&phone=13812345678&mobile=%2B8613900001111&id_card=110101199003071234&token=abc=def==&debug"
	masked := MaskRawQuery(raw)
	assert.Equal(t, "source=admin&password=******&access_token=******&Access%5FToken=******&api-key=******&phone=138****5678&mobile=+86****1111&id_card=110101********1234&token=******&debug", masked)
	// 二次脱敏保持幂等（含 +86 国际手机号前缀）
	assert.Equal(t, masked, MaskRawQuery(masked))

	// 2. 实例级 scopedKeys 与数组参数后缀 []
	scopedMasked := MaskRawQuery("card_content=secret-card&downloadUrl=https://cdn/a&contents[]=item1&contents%5B%5D=item2&phone[]=13812345678&keep=ok", "card_content", "download_url", "contents")
	assert.Equal(t, "card_content=******&downloadUrl=******&contents[]=******&contents%5B%5D=******&phone[]=138****5678&keep=ok", scopedMasked)
	// scopedKeys 不污染全局表
	assert.Contains(t, MaskRawQuery("card_content=visible-without-scope"), "visible-without-scope")

	// 3. 全局 RegisterSensitiveKeys
	RegisterSensitiveKeys("custom_secret")
	assert.Equal(t, "custom-secret=******&keep=1", MaskRawQuery("custom-secret=topsecret&keep=1"))

	// 4. 分号参数走私防护与安全保留
	assert.Equal(t, "a=1;password=******", MaskRawQuery("a=1;password=smuggled"))
	assert.Equal(t, "cookie=******", MaskRawQuery("cookie=sid=abc;other=xyz"))
	assert.Equal(t, "phone=138****5678;token=******", MaskRawQuery("phone=13812345678;token=smuggled"))
	assert.Equal(t, "filter=a;b", MaskRawQuery("filter=a;b"))
	assert.Equal(t, "?token=******&page=1", MaskRawQuery("?token=abc&page=1"))

	// 5. 先脱敏再按 MaxQueryLen（1024 rune）UTF-8 安全截断
	longSecretFirst := "token=" + strings.Repeat("S", 2000) + "&page=1"
	assert.Equal(t, "token=******&page=1", MaskRawQuery(longSecretFirst))

	longUTF8 := "keyword=" + strings.Repeat("中文检索", 400) + "&password=tail-secret"
	truncated := MaskRawQuery(longUTF8)
	assert.True(t, utf8.ValidString(truncated))
	assert.Equal(t, MaxQueryLen, utf8.RuneCountInString(truncated))
	assert.NotContains(t, truncated, "tail-secret")
}

func FuzzMaskRawQuery(f *testing.F) {
	f.Add("source=admin&password=123&phone=13812345678&id_card=110101199003071234")
	f.Add("a=1;token=xyz&access%5Ftoken=secret")
	f.Add("keyword=" + strings.Repeat("你好世界", 300))
	f.Add("")

	f.Fuzz(func(t *testing.T, raw string) {
		assert.NotPanics(t, func() {
			out := MaskRawQuery(raw, "card_content")
			assert.LessOrEqual(t, utf8.RuneCountInString(out), MaxQueryLen)
			if utf8.ValidString(raw) {
				assert.True(t, utf8.ValidString(out))
			}
		})
	})
}

func TestMaskRequestBodyWithScopedKeys_And_TruncateRunes(t *testing.T) {
	ResetSensitiveKeys()
	t.Cleanup(ResetSensitiveKeys)

	raw := []byte(`{"card_content":"plain-card","nested":{"apiKey":"k1","custom-token":"ct1"},"ok":"yes"}`)
	masked := MaskRequestBodyWithScopedKeys(raw, "card_content", "custom_token")
	assert.NotContains(t, masked, "plain-card")
	assert.NotContains(t, masked, "k1")
	assert.NotContains(t, masked, "ct1")
	assert.Contains(t, masked, `"ok":"yes"`)

	assert.Equal(t, "你好", TruncateRunes("你好世界", 2))
	assert.Equal(t, "", TruncateRunes("abc", 0))
}

type failingRecorder struct {
	err error
}

func (f failingRecorder) Record(context.Context, Entry) error {
	return f.err
}

func TestAuditMiddleware_QueryMasking_UTC_ResponseRecorderAndPkgLogger(t *testing.T) {
	// 1. 验证 Query 脱敏（含 WithSensitiveKeys）与 CreatedAt UTC 对齐
	memRec := NewMemoryRecorder(10)
	mw := AuditMiddleware(
		"service-gateway",
		memRec,
		WithSensitiveKeys("card_content"),
	)(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":200,"data":"ok"}`))
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/blade-commerce/card/submit?token=secret-jwt&card_content=card-999&phone=13812345678&page=2",
		strings.NewReader(`{"card_content":"body-card-999","name":"normal"}`),
	)
	req.Header.Set("Content-Type", "application/json")
	mw(httptest.NewRecorder(), req)

	entries := memRec.Entries()
	require.Len(t, entries, 1)
	assert.Equal(t, "token=******&card_content=******&phone=138****5678&page=2", entries[0].Query)
	assert.NotContains(t, entries[0].RequestBody, "body-card-999")
	assert.Equal(t, time.UTC, entries[0].CreatedAt.Location())

	// 2. 验证 prepareAuditEntry 补齐零值并将非 UTC 时间归一化为 UTC
	localZone := time.FixedZone("UTC+8", 8*3600)
	eZero := Entry{}
	prepareAuditEntry(&eZero)
	assert.NotZero(t, eZero.ID)
	assert.Equal(t, time.UTC, eZero.CreatedAt.Location())

	eLocal := Entry{CreatedAt: time.Date(2026, 12, 7, 16, 0, 0, 0, localZone)}
	prepareAuditEntry(&eLocal)
	assert.Equal(t, time.UTC, eLocal.CreatedAt.Location())
	assert.Equal(t, 8, eLocal.CreatedAt.Hour())

	// 3. 验证 responseRecorder.Write 仅在 captureResultCode=true（PayloadOmitted）且合理大小 JSON 时解析 code
	normalRec := &responseRecorder{
		StatusWriter:      httputil.NewStatusWriter(httptest.NewRecorder()),
		captureResultCode: false,
	}
	_, err := normalRec.Write([]byte(`{"code":200}`))
	require.NoError(t, err)
	assert.Equal(t, 0, normalRec.resultCode)
	assert.False(t, normalRec.resultCodeParsed)

	omittedRec := &responseRecorder{
		StatusWriter:      httputil.NewStatusWriter(httptest.NewRecorder()),
		captureResultCode: true,
	}
	_, err = omittedRec.Write([]byte(`{"code":201,"msg":"created"}`))
	require.NoError(t, err)
	assert.Equal(t, 201, omittedRec.resultCode)
	assert.True(t, omittedRec.resultCodeParsed)

	oversizedRec := &responseRecorder{
		StatusWriter:      httputil.NewStatusWriter(httptest.NewRecorder()),
		captureResultCode: true,
	}
	bigJSON := []byte(`{"code":200,"pad":"` + strings.Repeat("a", maxResultCodeParseBytes) + `"}`)
	_, err = oversizedRec.Write(bigJSON)
	require.NoError(t, err)
	assert.Equal(t, 0, oversizedRec.resultCode)
	assert.False(t, oversizedRec.resultCodeParsed)

	// 4. 验证 Recorder 写入失败通过 pkg/logger 记录结构化 ERROR
	capture := logger.CaptureForTest(t)
	failMW := AuditMiddleware("service-gateway", failingRecorder{err: errors.New("audit sink down")})(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	failReq := httptest.NewRequest(http.MethodPost, "/blade-system/user/submit", strings.NewReader(`{"name":"alice"}`))
	failReq = failReq.WithContext(trace.WithTraceID(tenant.WithTenant(failReq.Context(), "100001"), "trace-audit-err"))
	failMW(httptest.NewRecorder(), failReq)

	logEntries := capture.Entries()
	require.Len(t, logEntries, 1)
	assert.Equal(t, "ERROR", logEntries[0][logger.FieldLevel])
	assert.Equal(t, "auditlog", logEntries[0][logger.FieldComponent])
	assert.Equal(t, "auditlog.record.failed", logEntries[0][logger.FieldEvent])
	assert.Equal(t, "100001", logEntries[0][logger.FieldTenantID])
	assert.Equal(t, "trace-audit-err", logEntries[0][logger.FieldTraceID])
	assert.Equal(t, "audit sink down", logEntries[0][logger.FieldError])
}
