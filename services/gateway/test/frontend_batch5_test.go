// Package test 验证 Batch 5 的资源管理 HTTP 契约、权限与存量归属入口。
package test

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/sse"
	desktestkit "github.com/go-blade/services/desk/testkit"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
)

// TestGateway_Batch5ResourceContractAndAuthorization 验证分页筛选、逐项删除、掩码及普通用户拒绝。
func TestGateway_Batch5ResourceContractAndAuthorization(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")
	uploadAttach := directUploadAttachViaRPC(t, ctx, g.resource, "batch5.txt", []byte("batch five"), "text/plain")
	var page response.Response[response.IPage[struct {
		ID              string `json:"id"`
		StorageConfigID string `json:"storage_config_id"`
		StorageState    string `json:"storage_state"`
	}]]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodGet, "/blade-resource/attach/list?original_name=batch5&extension=txt", "", ""), &page)
	require.True(t, page.Success)
	require.Len(t, page.Data.Records, 1)
	require.Equal(t, "default", page.Data.Records[0].StorageState)
	require.Equal(t, "0", page.Data.Records[0].StorageConfigID)
	var del response.Response[struct {
		Affected int64 `json:"affected"`
		Results  []struct {
			ID    string `json:"id"`
			State string `json:"state"`
		} `json:"results"`
	}]
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-resource/attach/remove", "application/json", fmt.Sprintf(`{"ids":["%d","12345"]}`, uploadAttach.Id)), &del)
	require.True(t, del.Success)
	require.EqualValues(t, 1, del.Data.Affected)
	require.Equal(t, "deleted", del.Data.Results[0].State)
	require.Equal(t, "not_found", del.Data.Results[1].State)
	var result response.Response[struct {
		ID string `json:"id"`
	}]
	ossConfig := fmt.Sprintf(`{"category":"minio","oss_code":"batch5","endpoint":%q,"access_key":"ak-batch5","secret_key":"synthetic-test-secret","bucket_name":"blade"}`, g.storageEndpoint)
	decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-resource/oss/submit", "application/json", ossConfig), &result)
	require.True(t, result.Success)
	list := g.request(t, "100001", http.MethodGet, "/blade-resource/oss/list", "", "")
	require.NotContains(t, list.Body.String(), "synthetic-test-secret")
	require.Contains(t, list.Body.String(), "******")
	bad := g.request(t, "100001", http.MethodPost, "/blade-resource/attach/bind-storage", "application/json", fmt.Sprintf(`{"id":"%d"}`, uploadAttach.Id))
	require.Contains(t, bad.Body.String(), `"code":400`)
	require.Contains(t, bad.Body.String(), "缺少必填字段")
	require.Contains(t, bad.Body.String(), "storage_config_id")
	// 普通账号没有管理action，不能查询配置/附件、删除或绑定。
	role, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{RoleName: "资源普通用户", RoleAlias: "batch5_viewer", DataScopeType: 1})
	require.NoError(t, err)
	user, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{Account: "batch5_viewer", Name: "资源普通用户", RoleId: snowflake.ID(role.Id).String(), Status: 1})
	require.NoError(t, err)
	token, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: user.Id, RoleName: "batch5_viewer", Account: "batch5_viewer"})
	require.NoError(t, err)
	for _, route := range []struct{ method, path, body string }{
		{http.MethodGet, "/blade-resource/oss/list", ""}, {http.MethodGet, "/blade-resource/attach/list", ""},
		{http.MethodPost, "/blade-resource/oss/enable", `{"id":"1"}`},
		{http.MethodPost, "/blade-resource/attach/remove", `{"ids":["1"]}`},
		{http.MethodPost, "/blade-resource/attach/bind-storage", `{"id":"1","storage_config_id":"0"}`},
	} {
		req := httptest.NewRequest(route.method, route.path, strings.NewReader(route.body))
		req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		req.Header.Set("Blade-Tenant-Id", "100001")
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code, route.path)
	}
}

// TestGateway_Batch5NoticeBroadcast 验证真实 Desk 事务事件到两个网关订阅的广播、消息ID与租户隔离；内存装配不作为跨进程证据。
func TestGateway_Batch5NoticeBroadcast(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")
	desk, err := desktestkit.NewEmbeddedDeskServer(g.db, g.ctx.MQBroker)
	require.NoError(t, err)
	second := svc.NewServiceContext(g.ctx.Config, g.ctx.MQBroker)
	t.Cleanup(second.Close)
	firstClient, cleanup := g.ctx.SSEHub.Register("100001", 1)
	defer cleanup()
	secondClient, cleanup2 := second.SSEHub.Register("100001", 2)
	defer cleanup2()
	foreign, cleanup3 := second.SSEHub.Register("100002", 3)
	defer cleanup3()
	first, err := desk.SaveNotice(ctx, &deskv1.SaveNoticeRequest{Title: "batch5公告", Content: "合成正文", Category: 1, Status: 1})
	require.NoError(t, err)
	var firstID string
	for _, client := range []string{"first", "second"} {
		events := firstClient.Events
		if client == "second" {
			events = secondClient.Events
		}
		select {
		case ev := <-events:
			require.Equal(t, "notice.published", ev.Event)
			require.NotEmpty(t, ev.ID)
			if firstID == "" {
				firstID = ev.ID
			} else {
				require.Equal(t, firstID, ev.ID)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("未收到公告广播")
		}
	}
	_, err = desk.SaveNotice(ctx, &deskv1.SaveNoticeRequest{Id: first.Id, Title: "batch5公告更新", Content: "更新正文", Category: 1, Status: 1})
	require.NoError(t, err)
	select {
	case ev := <-firstClient.Events:
		require.NotEqual(t, firstID, ev.ID, "同一公告更新必须生成新的事件ID")
	case <-time.After(2 * time.Second):
		t.Fatal("未收到公告更新")
	}
	require.Empty(t, foreign.Events)
	c := g.ctx.Config
	disabled := false
	c.SSEEnabled = &disabled
	withoutSSE := svc.NewServiceContext(c, g.ctx.MQBroker)
	require.Nil(t, withoutSSE.SSEHub)
	t.Cleanup(withoutSSE.Close)
}

// TestGateway_Batch5StreamOutlivesOrdinaryTimeout 验证流路由不继承普通请求短超时，不依赖浏览器 Accept 头绕过。
func TestGateway_Batch5StreamOutlivesOrdinaryTimeout(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")
	claims := jwt.FromClaims(ctx)
	token, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: claims.UserID, RoleName: "administrator"})
	require.NoError(t, err)
	c := g.ctx.Config.RestConf
	c.Timeout = 50
	server := rest.MustNewServer(c)
	t.Cleanup(server.Stop)
	handler.RegisterHandlers(server, g.ctx)
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	requestCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, httpServer.URL+"/blade-desk/notice/stream", nil)
	require.NoError(t, err)
	req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
	req.Header.Set("Blade-Tenant-Id", "100001")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	reader := bufio.NewReader(resp.Body)
	readUntil := func(want string) {
		t.Helper()
		for {
			line, err := reader.ReadString('\n')
			require.NoError(t, err)
			if strings.Contains(line, want) {
				return
			}
		}
	}
	readUntil("event: connected")
	// 明确跨过50ms普通请求时限后再发消息，旧实现此时已取消/关闭。
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-requestCtx.Done():
		t.Fatal("等待流事件超时")
	}
	g.ctx.SSEHub.BroadcastToTenant("100001", sse.Event{Event: "notice.published", Data: "after ordinary timeout"})
	readUntil("after ordinary timeout")
}
