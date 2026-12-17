//go:build integration

// Package test 验证隔离 MinIO、真实 Redis Streams 和双网关的运行验收。
package test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type runtimeAcceptance struct {
	t      *testing.T
	db     *gorm.DB
	base   string
	client *http.Client
	tenant string
	token  string
}

func newRuntimeAcceptance(t *testing.T, tenantID string, userID int64) *runtimeAcceptance {
	t.Helper()
	require.NotEmpty(t, os.Getenv("BLADE_TEST_GATEWAY_SECOND_URL"), "请运行 integration.go --acceptance")
	db := openRuntimeDatabase(t)
	require.NoError(t, db.Exec("INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,is_deleted) VALUES (?,?,'验收管理','administrator',1,0)", userID+1, tenantID).Error)
	require.NoError(t, db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,role_id,status,is_deleted) VALUES (?,?,?,'fixture','验收管理',?,1,0)", userID, tenantID, fmt.Sprint("acceptance_", userID), fmt.Sprint(userID+1)).Error)
	signer, err := jwt.NewJWTHandler("integration-secret-for-five-services", time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)
	tokens, err := signer.GenerateToken(jwt.TokenPayload{TenantID: tenantID, UserID: userID, RoleName: "administrator"})
	require.NoError(t, err)
	return &runtimeAcceptance{t: t, db: db, base: os.Getenv("BLADE_TEST_GATEWAY_URL"), client: &http.Client{Timeout: 15 * time.Second}, tenant: tenantID, token: tokens.AccessToken}
}

func (a *runtimeAcceptance) raw(method, path, contentType string, body io.Reader) *http.Response {
	a.t.Helper()
	req, err := http.NewRequestWithContext(a.t.Context(), method, a.base+path, body)
	require.NoError(a.t, err)
	req.Header.Set("Blade-Tenant-Id", a.tenant)
	req.Header.Set("Blade-Auth", "bearer "+a.token)
	req.Header.Set("Content-Type", contentType)
	res, err := a.client.Do(req)
	require.NoError(a.t, err)
	return res
}

func (a *runtimeAcceptance) request(method, path string, payload any) response.Response[json.RawMessage] {
	a.t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(a.t, err)
	res := a.raw(method, path, "application/json", bytes.NewReader(body))
	defer res.Body.Close()
	var result response.Response[json.RawMessage]
	require.NoError(a.t, json.NewDecoder(res.Body).Decode(&result), "统一响应解码失败")
	return result
}

// TestIntegration_AcceptanceResources 验证真实 MinIO 原归属、同名哨兵、密钥保留、删除故障反馈和恢复重试。
func TestIntegration_AcceptanceResources(t *testing.T) {
	a := newRuntimeAcceptance(t, "300001", 93001)
	publicMinIO := strings.TrimSpace(os.Getenv("BLADE_TEST_MINIO_URL"))
	configs := make([]string, 0, 2)
	for _, bucket := range []string{"blade-original", "blade-new"} {
		payload := map[string]any{
			"category":    "minio",
			"oss_code":    bucket,
			"endpoint":    "http://minio:9000",
			"access_key":  "blade-test-access",
			"secret_key":  "blade-test-storage-secret",
			"bucket_name": bucket,
		}
		if publicMinIO != "" {
			payload["public_endpoint"] = publicMinIO
		}
		result := a.request(http.MethodPost, "/blade-resource/oss/submit", payload)
		require.True(t, result.Success, result.Msg)
		var data struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(result.Data, &data))
		configs = append(configs, data.ID)
	}
	enable := func(id string) {
		t.Helper()
		result := a.request(http.MethodPost, "/blade-resource/oss/enable", map[string]string{"id": id})
		require.True(t, result.Success, result.Msg)
	}
	enable(configs[0])
	origPayload := []byte("original storage content")
	initRes := a.request(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init", map[string]any{
		"original_filename": "original.txt",
		"size":              len(origPayload),
		"content_type":      "text/plain",
	})
	require.True(t, initRes.Success, initRes.Msg)
	var initData struct {
		Mode            string            `json:"mode"`
		UploadID        string            `json:"upload_id"`
		UploadURL       string            `json:"upload_url"`
		RequiredHeaders map[string]string `json:"required_headers"`
	}
	require.NoError(t, json.Unmarshal(initRes.Data, &initData))
	require.Equal(t, "presigned_put", initData.Mode)
	putReq, err := http.NewRequest(http.MethodPut, initData.UploadURL, bytes.NewReader(origPayload))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(origPayload))
	for k, v := range initData.RequiredHeaders {
		if strings.EqualFold(k, "content-length") {
			continue
		}
		putReq.Header.Set(k, v)
	}
	putResp, err := a.client.Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)

	compRes := a.request(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete", map[string]string{"upload_id": initData.UploadID})
	require.True(t, compRes.Success, compRes.Msg)
	var uploaded struct {
		ID              string `json:"id"`
		Name            string `json:"name"`
		Link            string `json:"link"`
		StorageConfigID string `json:"storage_config_id"`
	}
	require.NoError(t, json.Unmarshal(compRes.Data, &uploaded))
	require.Equal(t, configs[0], uploaded.StorageConfigID)
	enable(configs[1])
	require.Regexp(t, regexp.MustCompile(`^[a-zA-Z0-9/_.-]+$`), uploaded.Name)
	command := "mc alias set test http://minio:9000 blade-test-access blade-test-storage-secret >/dev/null && printf sentinel | mc pipe test/blade-new/" + uploaded.Name
	out, err := runtimeCompose(t, "--profile", "acceptance", "run", "--rm", "--no-deps", "--entrypoint", "/bin/sh", "minio-init", "-c", command).CombinedOutput()
	require.NoError(t, err, string(out))

	presignRes := a.request(http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?attach_id="+uploaded.ID+"&disposition=inline", nil)
	require.True(t, presignRes.Success, presignRes.Msg)
	var presignData struct {
		URL    string `json:"url"`
		Direct bool   `json:"direct"`
	}
	require.NoError(t, json.Unmarshal(presignRes.Data, &presignData))
	require.True(t, presignData.Direct)
	dlResp, err := a.client.Get(presignData.URL)
	require.NoError(t, err)
	content, err := io.ReadAll(dlResp.Body)
	_ = dlResp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, dlResp.StatusCode)
	require.Equal(t, "original storage content", string(content), "切换后应读原存储")

	// 仅把本轮合成附件模拟为历史未绑定记录，不从当前配置猜测原存储。
	require.NoError(t, a.db.Exec("UPDATE blade_attach SET storage_config_id=0, storage_fingerprint='' WHERE id=?", uploaded.ID).Error)
	unbound := a.request(http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?attach_id="+uploaded.ID, nil)
	require.False(t, unbound.Success)
	bound := a.request(http.MethodPost, "/blade-resource/attach/bind-storage", map[string]string{"id": uploaded.ID, "storage_config_id": configs[0]})
	require.True(t, bound.Success, bound.Msg)
	rebound := a.request(http.MethodPost, "/blade-resource/attach/bind-storage", map[string]string{"id": uploaded.ID, "storage_config_id": configs[1]})
	require.False(t, rebound.Success, "存量归属只能显式绑定一次")
	removeConfig := a.request(http.MethodPost, "/blade-resource/oss/remove", map[string]any{"ids": []string{configs[0]}})
	require.False(t, removeConfig.Success, "存在附件引用时不能删除配置")
	require.Error(t, a.db.Exec("UPDATE blade_oss SET active_tenant='300001',status=2 WHERE id=?", configs[0]).Error, "真实数据库唯一约束拒绝同时启用两配置")
	saveKey := func(key string) {
		t.Helper()
		payload := map[string]any{"id": configs[0], "category": "minio", "oss_code": "blade-original", "endpoint": "http://minio:9000", "access_key": "blade-test-access", "secret_key": key, "bucket_name": "blade-original"}
		if publicMinIO != "" {
			payload["public_endpoint"] = publicMinIO
		}
		result := a.request(http.MethodPost, "/blade-resource/oss/submit", payload)
		require.True(t, result.Success, result.Msg)
	}
	saveKey("******")
	list := a.request(http.MethodGet, "/blade-resource/oss/list", nil)
	require.True(t, list.Success, list.Msg)
	require.NotContains(t, string(list.Data), "blade-test-storage-secret")
	saveKey("invalid-test-secret")
	removed := a.request(http.MethodPost, "/blade-resource/attach/remove", map[string]any{"ids": []string{uploaded.ID}})
	require.True(t, removed.Success, removed.Msg)
	require.Contains(t, string(removed.Data), "object_failed")
	var deleted int
	require.NoError(t, a.db.Table("blade_attach").Where("id = ?", uploaded.ID).Pluck("is_deleted", &deleted).Error)
	require.Zero(t, deleted, "对象删除失败不得删除元数据")
	saveKey("blade-test-storage-secret")
	removed = a.request(http.MethodPost, "/blade-resource/attach/remove", map[string]any{"ids": []string{uploaded.ID}})
	require.True(t, removed.Success, removed.Msg)
	require.Contains(t, string(removed.Data), `"state":"deleted"`)
	ctx := tenant.WithTenant(t.Context(), "300001")
	for i, bucket := range []string{"blade-original", "blade-new"} {
		provider, err := oss.NewS3Provider(oss.Config{Endpoint: os.Getenv("BLADE_TEST_MINIO_URL"), AccessKey: "blade-test-access", SecretKey: "blade-test-storage-secret", BucketName: bucket, AllowPrivateEndpoint: true})
		require.NoError(t, err)
		object, err := provider.GetObject(ctx, uploaded.Name)
		if i == 0 {
			require.Error(t, err, "原对象必须物理消失")
		} else {
			require.NoError(t, err)
			data, err := io.ReadAll(object)
			object.Close()
			require.NoError(t, err)
			require.Equal(t, "sentinel", string(data), "新存储同名哨兵必须保留")
		}
	}
	t.Log("真实 MinIO：原存储物理删除、当前存储哨兵保留、删除失败与恢复重试通过")
}

// TestIntegration_AcceptanceNoticeBroadcast 验证独立 Desk 经 Redis Streams 向两个网关广播相同事件且隔离租户。
func TestIntegration_AcceptanceNoticeBroadcast(t *testing.T) {
	a := newRuntimeAcceptance(t, "300002", 94001)
	foreign := newRuntimeAcceptance(t, "300003", 94003)
	open := func(actor *runtimeAcceptance, base string) <-chan string {
		t.Helper()
		copy := *actor
		copy.base = base
		res := copy.raw(http.MethodGet, "/blade-desk/notice/stream", "", nil)
		require.Equal(t, http.StatusOK, res.StatusCode)
		require.Contains(t, res.Header.Get("Content-Type"), "text/event-stream")
		t.Cleanup(func() { _ = res.Body.Close() })
		events := make(chan string, 16)
		go func() {
			defer close(events)
			scanner := bufio.NewScanner(res.Body)
			var frame strings.Builder
			for scanner.Scan() {
				if scanner.Text() == "" {
					if strings.Contains(frame.String(), "event: notice.published") {
						events <- frame.String()
					}
					frame.Reset()
				} else {
					frame.WriteString(scanner.Text() + "\n")
				}
			}
		}()
		return events
	}
	first := open(a, a.base)
	second := open(a, os.Getenv("BLADE_TEST_GATEWAY_SECOND_URL"))
	other := open(foreign, os.Getenv("BLADE_TEST_GATEWAY_SECOND_URL"))
	saved := a.request(http.MethodPost, "/blade-desk/notice/submit", map[string]any{"title": "验收双网关公告", "content": "合成正文", "category": 1, "status": 1})
	require.True(t, saved.Success, saved.Msg)
	var firstFrame string
	for _, events := range []<-chan string{first, second} {
		select {
		case frame := <-events:
			require.Contains(t, frame, "验收双网关公告")
			if firstFrame == "" {
				firstFrame = frame
			} else {
				require.Equal(t, firstFrame, frame, "广播事件ID与负载一致")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("真实跨进程公告广播超时")
		}
	}
	select {
	case <-other:
		t.Fatal("公告泄漏到其他租户")
	case <-time.After(500 * time.Millisecond):
	}
	t.Log("独立 Desk → Redis Streams → 双 Gateway 广播及租户隔离通过")
}
