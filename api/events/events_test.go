// Package events 提供跨服务 MQ 领域事件主题常量与 DTO 序列化契约的单元测试。
package events

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestInboxEvents_TopicsAndSerialization(t *testing.T) {
	if TopicRBACChanged != "blade.system.rbac.changed" {
		t.Fatalf("unexpected TopicRBACChanged: %q", TopicRBACChanged)
	}
	if TopicNoticePublished != "blade.desk.notice.published" {
		t.Fatalf("unexpected TopicNoticePublished: %q", TopicNoticePublished)
	}
	if TopicInboxPushed != "blade.desk.inbox.pushed" {
		t.Fatalf("unexpected TopicInboxPushed: %q", TopicInboxPushed)
	}
	if TopicInboxResolved != "blade.desk.inbox.resolved" {
		t.Fatalf("unexpected TopicInboxResolved: %q", TopicInboxResolved)
	}

	pushed := InboxPushedEvent{
		TenantID:     "100001",
		EventType:    "PAYMENT_REFUND_PENDING",
		BizType:      "PAYMENT_REFUND",
		BizID:        ID(900000000000000001),
		Title:        "新的充值退款申请待审核",
		Summary:      "订单 R20261205001 申请退款",
		ActionURL:    "/commerce/orders?tab=refund-review&refund_id=900000000000000001",
		ActionStatus: "OPEN",
		CreateTime:   "2026-12-05T01:00:00Z",
		Recipients: []InboxPushedRecipient{
			{ID: ID(800000000000000001), RecipientUserID: ID(700000000000000001), SyncSeq: 42},
		},
	}

	rawPushed, err := json.Marshal(pushed)
	if err != nil {
		t.Fatalf("marshal InboxPushedEvent failed: %v", err)
	}
	if !strings.Contains(string(rawPushed), `"biz_id":"900000000000000001"`) {
		t.Fatalf("expected string biz_id, got %s", string(rawPushed))
	}
	if !strings.Contains(string(rawPushed), `"recipient_user_id":"700000000000000001"`) {
		t.Fatalf("expected string recipient_user_id, got %s", string(rawPushed))
	}
	if !strings.Contains(string(rawPushed), `"sync_seq":42`) {
		t.Fatalf("expected sync_seq 42, got %s", string(rawPushed))
	}

	var decodedPushed InboxPushedEvent
	if err := json.Unmarshal(rawPushed, &decodedPushed); err != nil {
		t.Fatalf("unmarshal InboxPushedEvent failed: %v", err)
	}
	if !reflect.DeepEqual(pushed, decodedPushed) {
		t.Fatalf("decoded InboxPushedEvent mismatch: got %+v want %+v", decodedPushed, pushed)
	}

	resolved := InboxResolvedEvent{
		TenantID:        "100001",
		BizType:         "PAYMENT_REFUND",
		BizID:           ID(900000000000000001),
		HandledBy:       ID(700000000000000002),
		HandledByName:   "运营A",
		HandledAt:       "2026-12-05T01:05:00Z",
		HandleResult:    "APPROVED",
		AffectedUserIDs: []ID{ID(700000000000000001), ID(700000000000000002)},
		SyncSeqs: map[int64]int64{
			700000000000000001: 43,
			700000000000000002: 44,
		},
	}

	rawResolved, err := json.Marshal(resolved)
	if err != nil {
		t.Fatalf("marshal InboxResolvedEvent failed: %v", err)
	}
	if !strings.Contains(string(rawResolved), `"affected_user_ids":["700000000000000001","700000000000000002"]`) {
		t.Fatalf("expected string affected_user_ids, got %s", string(rawResolved))
	}
	if !strings.Contains(string(rawResolved), `"700000000000000001":43`) {
		t.Fatalf("expected sync_seqs map entry, got %s", string(rawResolved))
	}

	var decodedResolved InboxResolvedEvent
	if err := json.Unmarshal(rawResolved, &decodedResolved); err != nil {
		t.Fatalf("unmarshal InboxResolvedEvent failed: %v", err)
	}
	if !reflect.DeepEqual(resolved, decodedResolved) {
		t.Fatalf("decoded InboxResolvedEvent mismatch: got %+v want %+v", decodedResolved, resolved)
	}
}

func TestRBACAndNoticeEvents_SerializationAndIDEdgeCases(t *testing.T) {
	rbac := RBACChangedEvent{
		TenantID: "000000",
		Action:   "grant_role_menus",
		RoleIDs:  []int64{10, 20},
		UserIDs:  []int64{100},
	}
	rawRBAC, err := json.Marshal(rbac)
	if err != nil {
		t.Fatalf("marshal RBACChangedEvent failed: %v", err)
	}
	var decodedRBAC RBACChangedEvent
	if err := json.Unmarshal(rawRBAC, &decodedRBAC); err != nil {
		t.Fatalf("unmarshal RBACChangedEvent failed: %v", err)
	}
	if !reflect.DeepEqual(rbac, decodedRBAC) {
		t.Fatalf("decoded RBACChangedEvent mismatch: got %+v want %+v", decodedRBAC, rbac)
	}

	notice := NoticePublishedEvent{
		ID:          ID(9007199254740993),
		TenantID:    "000000",
		Title:       "系统维护公告",
		Category:    1,
		ReleaseTime: "2026-12-06 00:00:00",
	}
	rawNotice, err := json.Marshal(notice)
	if err != nil {
		t.Fatalf("marshal NoticePublishedEvent failed: %v", err)
	}
	if !strings.Contains(string(rawNotice), `"id":"9007199254740993"`) {
		t.Fatalf("expected string id, got %s", string(rawNotice))
	}
	var decodedNotice NoticePublishedEvent
	if err := json.Unmarshal(rawNotice, &decodedNotice); err != nil {
		t.Fatalf("unmarshal NoticePublishedEvent failed: %v", err)
	}
	if !reflect.DeepEqual(notice, decodedNotice) {
		t.Fatalf("decoded NoticePublishedEvent mismatch: got %+v want %+v", decodedNotice, notice)
	}

	// 验证数字与空字符串兼容反序列化
	var numNotice NoticePublishedEvent
	if err := json.Unmarshal([]byte(`{"id":12345,"tenant_id":"000000"}`), &numNotice); err != nil {
		t.Fatalf("unmarshal numeric id failed: %v", err)
	}
	if numNotice.ID.Int64() != 12345 || numNotice.ID.String() != "12345" {
		t.Fatalf("unexpected numeric ID: %d", numNotice.ID)
	}

	var emptyNotice NoticePublishedEvent
	if err := json.Unmarshal([]byte(`{"id":""}`), &emptyNotice); err != nil {
		t.Fatalf("unmarshal empty id failed: %v", err)
	}
	if emptyNotice.ID != 0 {
		t.Fatalf("expected 0 for empty id, got %d", emptyNotice.ID)
	}

	if err := json.Unmarshal([]byte(`{"id":true}`), &emptyNotice); err == nil {
		t.Fatal("expected error when unmarshaling boolean into ID")
	}
}

func TestWave1Events_TopicsAndSerialization(t *testing.T) {
	if TopicSessionRevoked != "blade.auth.session.revoked" {
		t.Fatalf("unexpected TopicSessionRevoked: %q", TopicSessionRevoked)
	}
	if TopicNoticeDeleted != "blade.desk.notice.deleted" {
		t.Fatalf("unexpected TopicNoticeDeleted: %q", TopicNoticeDeleted)
	}
	if TopicPaymentUpdated != "blade.commerce.payment.updated" {
		t.Fatalf("unexpected TopicPaymentUpdated: %q", TopicPaymentUpdated)
	}

	revoked := SessionRevokedEvent{
		TenantID:    "100001",
		UserID:      ID(900000000000000010),
		SessionID:   "sess-abc",
		TokenDigest: "0123456789abcdef0123456789abcdef",
		Reason:      "logout",
		RevokedAt:   "2026-12-23T03:00:00.123456789Z",
	}
	rawRevoked, err := json.Marshal(revoked)
	if err != nil {
		t.Fatalf("marshal SessionRevokedEvent failed: %v", err)
	}
	if !strings.Contains(string(rawRevoked), `"user_id":"900000000000000010"`) {
		t.Fatalf("expected string user_id, got %s", string(rawRevoked))
	}
	var decodedRevoked SessionRevokedEvent
	if err := json.Unmarshal(rawRevoked, &decodedRevoked); err != nil {
		t.Fatalf("unmarshal SessionRevokedEvent failed: %v", err)
	}
	if !reflect.DeepEqual(revoked, decodedRevoked) {
		t.Fatalf("decoded SessionRevokedEvent mismatch: got %+v want %+v", decodedRevoked, revoked)
	}

	deleted := NoticeDeletedEvent{
		TenantID:  "100001",
		NoticeIDs: []ID{ID(9007199254740993), ID(9007199254740994)},
		DeletedAt: "2026-12-23T03:01:00Z",
	}
	rawDeleted, err := json.Marshal(deleted)
	if err != nil {
		t.Fatalf("marshal NoticeDeletedEvent failed: %v", err)
	}
	if !strings.Contains(string(rawDeleted), `"notice_ids":["9007199254740993","9007199254740994"]`) {
		t.Fatalf("expected string notice_ids, got %s", string(rawDeleted))
	}
	var decodedDeleted NoticeDeletedEvent
	if err := json.Unmarshal(rawDeleted, &decodedDeleted); err != nil {
		t.Fatalf("unmarshal NoticeDeletedEvent failed: %v", err)
	}
	if !reflect.DeepEqual(deleted, decodedDeleted) {
		t.Fatalf("decoded NoticeDeletedEvent mismatch: got %+v want %+v", decodedDeleted, deleted)
	}

	payment := PaymentUpdatedEvent{
		TenantID:    "100001",
		BuyerID:     ID(700000000000000099),
		BizType:     "DIRECT_PURCHASE",
		BizID:       ID(800000000000000088),
		State:       "COMPLETED",
		CreditState: "",
		OrderID:     ID(800000000000000077),
		UpdatedAt:   "2026-12-23T03:02:00.000000001Z",
	}
	rawPayment, err := json.Marshal(payment)
	if err != nil {
		t.Fatalf("marshal PaymentUpdatedEvent failed: %v", err)
	}
	if !strings.Contains(string(rawPayment), `"buyer_id":"700000000000000099"`) ||
		!strings.Contains(string(rawPayment), `"biz_id":"800000000000000088"`) ||
		!strings.Contains(string(rawPayment), `"order_id":"800000000000000077"`) {
		t.Fatalf("expected string snowflake IDs, got %s", string(rawPayment))
	}
	var decodedPayment PaymentUpdatedEvent
	if err := json.Unmarshal(rawPayment, &decodedPayment); err != nil {
		t.Fatalf("unmarshal PaymentUpdatedEvent failed: %v", err)
	}
	if !reflect.DeepEqual(payment, decodedPayment) {
		t.Fatalf("decoded PaymentUpdatedEvent mismatch: got %+v want %+v", decodedPayment, payment)
	}
}
