// Package test 验证 Desk 定向通知落库、Outbox MQ 跨副本广播、Gateway SSE 精准单播（绝不向普通买家广播）与多运营消红点联动。
package test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/api/events"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	desktestkit "github.com/go-blade/services/desk/testkit"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type sseFrame struct {
	ID    string
	Event string
	Data  string
}

func startSSEFrameReader(t *testing.T, url, token, tenantID string) (<-chan sseFrame, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	require.NoError(t, err)
	req.Header.Set("Blade-Auth", "bearer "+token)
	req.Header.Set(tenant.HeaderTenantID, tenantID)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	frames := make(chan sseFrame, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer resp.Body.Close()
		reader := bufio.NewReader(resp.Body)
		var cur sseFrame
		for {
			line, readErr := reader.ReadString('\n')
			if readErr != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				if cur.Event != "" || cur.Data != "" || cur.ID != "" {
					select {
					case frames <- cur:
					case <-ctx.Done():
						return
					}
					cur = sseFrame{}
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			if v, ok := strings.CutPrefix(line, "id: "); ok {
				cur.ID = v
			} else if v, ok := strings.CutPrefix(line, "event: "); ok {
				cur.Event = v
			} else if v, ok := strings.CutPrefix(line, "data: "); ok {
				if cur.Data != "" {
					cur.Data += "\n"
				}
				cur.Data += v
			}
		}
	}()

	waitConnected := func() {
		select {
		case f := <-frames:
			require.Equal(t, "connected", f.Event)
		case <-time.After(3 * time.Second):
			t.Fatal("等待 SSE connected 帧超时")
		}
	}
	waitConnected()

	cleanup := func() {
		cancel()
		_ = resp.Body.Close()
		<-done
	}
	return frames, cleanup
}

// TestGateway_InboxSSEUnicastAndMultiOperatorResolution 验证：
// 1. Desk SendTargetedNotification 经 Outbox MQ 投递后，Gateway 严格按 recipient_user_id 通过 SSEHub.SendToUser 单播，普通买家绝不收到运营待办帧；
// 2. 运营 A 审批通过（ResolveInboxByBiz）后，同租户运营 B 在不同网关副本上实时收到 inbox.resolved 消红点帧，且不泄露其他接收人列表；
// 3. 个人收件箱 HTTP 接口（list/summary/read/preferences）与订阅偏好开关跨网关正常工作，跨租户伪造事件被拦截。
func TestGateway_InboxSSEUnicastAndMultiOperatorResolution(t *testing.T) {
	g := newRegressionGateway(t)
	_ = regressionTenant(t, g, "100001")
	_ = regressionTenant(t, g, "100002")

	// 装配 Desk 服务端并挂载至 gRPC，同时连接到网关 ServiceContext。
	deskServer, err := desktestkit.NewEmbeddedDeskServer(g.db, g.ctx.MQBroker)
	require.NoError(t, err)
	deskLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deskGRPC := pkgrpc.NewServer()
	deskv1.RegisterDeskServiceServer(deskGRPC, deskServer)
	go func() { _ = deskGRPC.Serve(deskLis) }()
	t.Cleanup(func() { deskGRPC.Stop(); _ = deskLis.Close() })

	deskConn, err := pkgrpc.Dial(deskLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = deskConn.Close() })
	g.ctx.DeskClient = deskv1.NewDeskServiceClient(deskConn)

	// 构造测试用户：运营 A（100001）、运营 B（100001）、普通买家（100001）、外租户运营（100002）。
	ctx100001 := regressionTenant(t, g, "100001")
	ctx100002 := regressionTenant(t, g, "100002")
	opRole, err := g.system.SaveRole(ctx100001, &systemv1.SaveRoleRequest{RoleName: "退款运营", RoleAlias: "refund_operator", DataScopeType: 1})
	require.NoError(t, err)
	buyerRole, err := g.system.SaveRole(ctx100001, &systemv1.SaveRoleRequest{RoleName: "普通买家", RoleAlias: "buyer_member", DataScopeType: 1})
	require.NoError(t, err)
	foreignRole, err := g.system.SaveRole(ctx100002, &systemv1.SaveRoleRequest{RoleName: "外租户运营", RoleAlias: "foreign_op", DataScopeType: 1})
	require.NoError(t, err)

	opA, err := g.system.SaveUser(ctx100001, &systemv1.SaveUserRequest{Account: "sse_op_a", Name: "运营A", RoleId: snowflake.ID(opRole.Id).String(), Status: 1})
	require.NoError(t, err)
	opB, err := g.system.SaveUser(ctx100001, &systemv1.SaveUserRequest{Account: "sse_op_b", Name: "运营B", RoleId: snowflake.ID(opRole.Id).String(), Status: 1})
	require.NoError(t, err)
	buyer, err := g.system.SaveUser(ctx100001, &systemv1.SaveUserRequest{Account: "sse_buyer", Name: "普通买家", RoleId: snowflake.ID(buyerRole.Id).String(), Status: 1})
	require.NoError(t, err)
	foreignOp, err := g.system.SaveUser(ctx100002, &systemv1.SaveUserRequest{Account: "sse_foreign", Name: "外租户运营", RoleId: snowflake.ID(foreignRole.Id).String(), Status: 1})
	require.NoError(t, err)

	tokenFor := func(tid string, uid int64, role string) string {
		tok, genErr := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: tid, UserID: uid, RoleName: role})
		require.NoError(t, genErr)
		return tok.AccessToken
	}
	tokOpA := tokenFor("100001", opA.Id, "refund_operator")
	tokOpB := tokenFor("100001", opB.Id, "refund_operator")
	tokBuyer := tokenFor("100001", buyer.Id, "buyer_member")
	tokForeign := tokenFor("100002", foreignOp.Id, "foreign_op")

	// 启动第二个网关实例（模拟多副本部署，共享 MQBroker），验证跨副本广播单播。
	replicaCtx := svc.NewServiceContext(g.ctx.Config, g.ctx.MQBroker)
	replicaCtx.SystemClient = g.ctx.SystemClient
	replicaCtx.DeskClient = g.ctx.DeskClient
	t.Cleanup(replicaCtx.Close)

	gwServer1 := httptest.NewServer(g.server)
	defer gwServer1.Close()

	replicaRest := rest.MustNewServer(g.ctx.Config.RestConf)
	t.Cleanup(replicaRest.Stop)
	handler.RegisterHandlers(replicaRest, replicaCtx)
	gwServer2 := httptest.NewServer(replicaRest)
	defer gwServer2.Close()

	// 运营 A 与普通买家连网关实例 1；运营 B 与外租户运营连网关实例 2。
	opAFrames, closeOpA := startSSEFrameReader(t, gwServer1.URL+"/blade-desk/notice/stream", tokOpA, "100001")
	defer closeOpA()
	buyerFrames, closeBuyer := startSSEFrameReader(t, gwServer1.URL+"/blade-desk/notice/stream", tokBuyer, "100001")
	defer closeBuyer()
	opBFrames, closeOpB := startSSEFrameReader(t, gwServer2.URL+"/blade-desk/notice/stream", tokOpB, "100001")
	defer closeOpB()
	foreignFrames, closeForeign := startSSEFrameReader(t, gwServer2.URL+"/blade-desk/notice/stream", tokForeign, "100002")
	defer closeForeign()

	// 1. 发送退款待审核通知给运营 A & 运营 B：两人各收到属于自己的 inbox.message，普通买家与外租户用户绝不收到！
	const refundBizID int64 = 9007199254748801
	pushResp, err := deskServer.SendTargetedNotification(tenant.WithTenant(t.Context(), "100001"), &deskv1.SendTargetedNotificationRequest{
		TenantId:         "100001",
		RecipientUserIds: []int64{opA.Id, opB.Id},
		EventType:        "PAYMENT_REFUND_PENDING",
		BizType:          "PAYMENT_REFUND",
		BizId:            refundBizID,
		Title:            "有新的充值退款申请待审核",
		Summary:          "买家提交 800 积分退款申请，请核对消费记录",
		ActionUrl:        fmt.Sprintf("/commerce/orders?tab=refund-review&refund_id=%d", refundBizID),
		ActionStatus:     "OPEN",
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, pushResp.GetDeliveredCount())

	assertInboxMessage := func(frames <-chan sseFrame, expectUID int64, expectBizID int64) {
		t.Helper()
		select {
		case f := <-frames:
			require.Equal(t, "inbox.message", f.Event)
			require.NotContains(t, f.Data, `"recipients"`, "单播帧不得泄露其他接收人列表")
			var payload struct {
				ID              string `json:"id"`
				TenantID        string `json:"tenant_id"`
				RecipientUserID string `json:"recipient_user_id"`
				EventType       string `json:"event_type"`
				BizType         string `json:"biz_type"`
				BizID           string `json:"biz_id"`
				ActionStatus    string `json:"action_status"`
				Title           string `json:"title"`
			}
			require.NoError(t, json.Unmarshal([]byte(f.Data), &payload))
			require.NotEmpty(t, payload.ID)
			require.Equal(t, "100001", payload.TenantID)
			require.Equal(t, strconv.FormatInt(expectUID, 10), payload.RecipientUserID)
			require.Equal(t, "PAYMENT_REFUND_PENDING", payload.EventType)
			require.Equal(t, "PAYMENT_REFUND", payload.BizType)
			require.Equal(t, strconv.FormatInt(expectBizID, 10), payload.BizID)
			require.Equal(t, "OPEN", payload.ActionStatus)
		case <-time.After(3 * time.Second):
			t.Fatalf("用户 %d 未收到 inbox.message 单播帧", expectUID)
		}
	}
	assertInboxMessage(opAFrames, opA.Id, refundBizID)
	assertInboxMessage(opBFrames, opB.Id, refundBizID)

	// 确认普通买家与外租户运营均未收到任何帧。
	select {
	case unexpected := <-buyerFrames:
		t.Fatalf("普通买家绝不应收到运营待办帧，实际收到: %+v", unexpected)
	case unexpected := <-foreignFrames:
		t.Fatalf("外租户用户绝不应收到跨租户帧，实际收到: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}

	// 2. 通过 Gateway HTTP 验证运营 B 未读/待办计数及个人收件箱列表。
	doHTTP := func(baseURL, token, tid, method, path, body string) *http.Response {
		req, reqErr := http.NewRequest(method, baseURL+path, strings.NewReader(body))
		require.NoError(t, reqErr)
		req.Header.Set("Blade-Auth", "bearer "+token)
		req.Header.Set(tenant.HeaderTenantID, tid)
		req.Header.Set("Content-Type", "application/json")
		resp, doErr := http.DefaultClient.Do(req)
		require.NoError(t, doErr)
		return resp
	}
	sumResp := doHTTP(gwServer2.URL, tokOpB, "100001", http.MethodGet, "/blade-desk/inbox/summary", "")
	defer sumResp.Body.Close()
	var sumEnvelope response.Response[struct {
		UnreadCount     string `json:"unread_count"`
		OpenActionCount string `json:"open_action_count"`
	}]
	require.NoError(t, json.NewDecoder(sumResp.Body).Decode(&sumEnvelope))
	require.True(t, sumEnvelope.Success)
	require.Equal(t, "1", sumEnvelope.Data.UnreadCount)
	require.Equal(t, "1", sumEnvelope.Data.OpenActionCount)

	// 3. 运营 A 审批后触发 ResolveInboxByBiz：同租户运营 B 在不同网关实例上实时收到 inbox.resolved！
	resolveResp, err := deskServer.ResolveInboxByBiz(tenant.WithTenant(t.Context(), "100001"), &deskv1.ResolveInboxByBizRequest{
		TenantId:      "100001",
		BizType:       "PAYMENT_REFUND",
		BizId:         refundBizID,
		HandledBy:     opA.Id,
		HandledByName: "运营A",
		HandleResult:  "APPROVED",
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, resolveResp.GetResolvedCount())

	assertInboxResolved := func(frames <-chan sseFrame, label string) {
		t.Helper()
		select {
		case f := <-frames:
			require.Equal(t, "inbox.resolved", f.Event)
			require.NotContains(t, f.Data, `"affected_user_ids"`, "单播帧不得泄露其他运营用户ID列表")
			var payload struct {
				TenantID      string `json:"tenant_id"`
				BizType       string `json:"biz_type"`
				BizID         string `json:"biz_id"`
				HandledBy     string `json:"handled_by"`
				HandledByName string `json:"handled_by_name"`
				HandleResult  string `json:"handle_result"`
			}
			require.NoError(t, json.Unmarshal([]byte(f.Data), &payload))
			require.Equal(t, "100001", payload.TenantID)
			require.Equal(t, "PAYMENT_REFUND", payload.BizType)
			require.Equal(t, strconv.FormatInt(refundBizID, 10), payload.BizID)
			require.Equal(t, strconv.FormatInt(opA.Id, 10), payload.HandledBy)
			require.Equal(t, "运营A", payload.HandledByName)
			require.Equal(t, "APPROVED", payload.HandleResult)
		case <-time.After(3 * time.Second):
			t.Fatalf("%s 未收到 inbox.resolved 消红点帧", label)
		}
	}
	assertInboxResolved(opAFrames, "运营A")
	assertInboxResolved(opBFrames, "运营B")

	select {
	case unexpected := <-buyerFrames:
		t.Fatalf("普通买家绝不应收到 inbox.resolved 帧，实际收到: %+v", unexpected)
	case unexpected := <-foreignFrames:
		t.Fatalf("外租户用户绝不应收到跨租户 inbox.resolved 帧，实际收到: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}

	// 4. 验证 Desk 收件箱归档后待办计数清零，且订阅偏好关闭生效。
	sumAfter := doHTTP(gwServer2.URL, tokOpB, "100001", http.MethodGet, "/blade-desk/inbox/summary", "")
	defer sumAfter.Body.Close()
	require.NoError(t, json.NewDecoder(sumAfter.Body).Decode(&sumEnvelope))
	require.Equal(t, "0", sumEnvelope.Data.UnreadCount)
	require.Equal(t, "0", sumEnvelope.Data.OpenActionCount)

	prefResp := doHTTP(gwServer2.URL, tokOpB, "100001", http.MethodPost, "/blade-desk/inbox/preferences",
		`{"event_type":"PAYMENT_REFUND_PENDING","inbox_enabled":false,"email_enabled":false}`)
	defer prefResp.Body.Close()
	require.Equal(t, http.StatusOK, prefResp.StatusCode)

	const secondBizID int64 = 9007199254748802
	push2, err := deskServer.SendTargetedNotification(tenant.WithTenant(t.Context(), "100001"), &deskv1.SendTargetedNotificationRequest{
		TenantId:         "100001",
		RecipientUserIds: []int64{opA.Id, opB.Id},
		EventType:        "PAYMENT_REFUND_PENDING",
		BizType:          "PAYMENT_REFUND",
		BizId:            secondBizID,
		Title:            "第二笔待审核退款",
		Summary:          "仅开启订阅的运营收到",
		ActionStatus:     "OPEN",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, push2.GetDeliveredCount())
	assertInboxMessage(opAFrames, opA.Id, secondBizID)

	select {
	case unexpected := <-opBFrames:
		t.Fatalf("关闭订阅偏好的运营B不应收到新通知: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}

	// 5. 跨租户伪造 MQ 消息（msg.TenantID != ev.TenantID）必须被网关拦截丢弃。
	require.NoError(t, g.ctx.MQBroker.Publish(tenant.WithTenant(t.Context(), "100002"), events.TopicInboxPushed, events.InboxPushedEvent{
		TenantID:     "100001",
		EventType:    "PAYMENT_REFUND_PENDING",
		BizType:      "PAYMENT_REFUND",
		BizID:        9007199254748803,
		Title:        "伪造租户通知",
		ActionStatus: "OPEN",
		Recipients:   []events.InboxPushedRecipient{{ID: 1, RecipientUserID: events.ID(opA.Id)}},
	}))
	select {
	case unexpected := <-opAFrames:
		t.Fatalf("租户不一致的伪造 MQ 消息必须被丢弃，实际收到: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}

	// 6. 校验仅向买家单播结果通知（PAYMENT_REFUND_RESULT），运营 B 与其他用户均不接收。
	resPush, err := deskServer.SendTargetedNotification(tenant.WithTenant(t.Context(), "100001"), &deskv1.SendTargetedNotificationRequest{
		TenantId:         "100001",
		RecipientUserIds: []int64{buyer.Id},
		EventType:        "PAYMENT_REFUND_RESULT",
		BizType:          "PAYMENT_REFUND",
		BizId:            refundBizID,
		Title:            "您的充值退款申请已审核通过",
		Summary:          "系统正在发起原路退款",
		ActionUrl:        fmt.Sprintf("/commerce/my-assets?recharge_id=%d", refundBizID),
		ActionStatus:     "INFO",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, resPush.GetDeliveredCount())

	select {
	case f := <-buyerFrames:
		require.Equal(t, "inbox.message", f.Event)
		require.Contains(t, f.Data, `"event_type":"PAYMENT_REFUND_RESULT"`)
		require.Contains(t, f.Data, `"action_status":"INFO"`)
	case <-time.After(3 * time.Second):
		t.Fatal("买家未收到定向退款结果通知帧")
	}

	select {
	case unexpected := <-opAFrames:
		t.Fatalf("运营A不应收到买家个人退款结果通知: %+v", unexpected)
	case unexpected := <-opBFrames:
		t.Fatalf("运营B不应收到买家个人退款结果通知: %+v", unexpected)
	case <-time.After(150 * time.Millisecond):
	}
}
