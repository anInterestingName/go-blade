// Package server 实现 DeskService gRPC 服务契约。
package server

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/api/events"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/notification"
	"github.com/go-blade/services/desk/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// DeskServer 实现 deskv1.DeskServiceServer 接口契约。
type DeskServer struct {
	deskv1.UnimplementedDeskServiceServer
	svcCtx             *svc.ServiceContext
	notifServer        *notification.NotificationServer
	syncSeqFn          func(tx *gorm.DB, count int) ([]int64, error)
	cleanupWatermarkFn func(tenantID string) int64
}

// NewDeskServer 构造 DeskServer 实例。
func NewDeskServer(svcCtx *svc.ServiceContext) *DeskServer {
	return &DeskServer{
		svcCtx: svcCtx,
	}
}

// SetNotificationServer 挂载统一通知中台实例，供有效公告发布后异步派发 desk.notice.published。
func (s *DeskServer) SetNotificationServer(srv *notification.NotificationServer) {
	if s == nil {
		return
	}
	s.notifServer = srv
}

// ListNotices 分页查询通知公告列表，支持按标题模糊搜索与按分类精确过滤。
func (s *DeskServer) ListNotices(ctx context.Context, req *deskv1.ListNoticesRequest) (*deskv1.ListNoticesResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}

	var reqCurrent, reqSize int64
	if req != nil {
		reqCurrent, reqSize = req.Current, req.Size
	}
	current, size := database.NormalizePage(reqCurrent, reqSize, 10, 100)

	db := s.svcCtx.DB.WithContext(ctx).Model(&model.Notice{}).Where("is_deleted = 0")
	if req != nil {
		if title := strings.TrimSpace(req.Title); title != "" {
			db = db.Where("title LIKE ?", "%"+title+"%")
		}
		if req.Category > 0 {
			db = db.Where("category = ?", req.Category)
		}
	}

	var total int64
	if err := db.Count(&total).Error; err != nil {
		logger.Component("desk.notice").Error(ctx, "count notices failed",
			logger.Event("desk.notice.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count notices failed")
	}

	var notices []model.Notice
	offset := int((current - 1) * size)
	if total > 0 {
		if err := db.Order("id desc").Offset(offset).Limit(int(size)).Find(&notices).Error; err != nil {
			logger.Component("desk.notice").Error(ctx, "query notices failed",
				logger.Event("desk.notice.list.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "query notices failed")
		}
	}

	var watermark *time.Time
	var readIDs map[int64]struct{}
	if len(notices) > 0 {
		if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
			noticeIDs := make([]int64, 0, len(notices))
			for _, n := range notices {
				noticeIDs = append(noticeIDs, n.ID.Int64())
			}
			var rErr error
			watermark, readIDs, rErr = loadNoticeReadState(ctx, s.svcCtx.DB, tenant.FromTenant(ctx), claims.UserID, noticeIDs)
			if rErr != nil {
				logger.Component("desk.notice").Error(ctx, "load notice read state failed",
					logger.Event("desk.notice.read_state.failed"),
					logger.Err(rErr),
				)
				return nil, status.Error(codes.Internal, "query notice read state failed")
			}
		}
	}

	records := make([]*deskv1.NoticeInfo, 0, len(notices))
	for _, n := range notices {
		info := toProtoNotice(n)
		info.IsRead = computeNoticeIsRead(n, watermark, readIDs)
		records = append(records, info)
	}

	return &deskv1.ListNoticesResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetNotice 查询单条通知公告详情。
func (s *DeskServer) GetNotice(ctx context.Context, req *deskv1.GetNoticeRequest) (*deskv1.GetNoticeResponse, error) {
	if req == nil || req.Id <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id must be greater than 0")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}

	var n model.Notice
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&n).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "通知公告不存在", "Announcement not found"))
		}
		logger.Component("desk.notice").Error(ctx, "get notice failed",
			logger.Event("desk.notice.get.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "get notice failed")
	}

	info := toProtoNotice(n)
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		watermark, readIDs, rErr := loadNoticeReadState(ctx, s.svcCtx.DB, tenant.FromTenant(ctx), claims.UserID, []int64{n.ID.Int64()})
		if rErr != nil {
			logger.Component("desk.notice").Error(ctx, "load notice detail read state failed",
				logger.Event("desk.notice.read_state.failed"),
				logger.Err(rErr),
			)
			return nil, status.Error(codes.Internal, "query notice read state failed")
		}
		info.IsRead = computeNoticeIsRead(n, watermark, readIDs)
	}

	return &deskv1.GetNoticeResponse{
		Notice: info,
	}, nil
}

// SaveNotice 新增或编辑通知公告。
func (s *DeskServer) SaveNotice(ctx context.Context, req *deskv1.SaveNoticeRequest) (*deskv1.SaveNoticeResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		return nil, status.Error(codes.InvalidArgument, "title cannot be empty")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}

	category := int(req.Category)
	if category <= 0 {
		category = 1
	}
	noticeStatus := int(req.Status)
	if noticeStatus <= 0 {
		noticeStatus = 1
	}
	releaseTime := strings.TrimSpace(req.ReleaseTime)
	if releaseTime == "" {
		releaseTime = time.Now().Format("2006-01-02 15:04:05")
	}

	if req.Id <= 0 {
		// 新增通知公告（结合 GORM Transactional Outbox 在同一本地事务中原子落盘公告与事件）
		notice := model.Notice{
			ID:          snowflake.NextID(),
			Title:       title,
			Category:    category,
			ReleaseTime: releaseTime,
			Content:     req.Content,
			Status:      noticeStatus,
		}
		if err := s.saveNoticeWithOutbox(ctx, func(tx *gorm.DB) error {
			return tx.Create(&notice).Error
		}, notice.ID, title, int32(category), releaseTime); err != nil {
			logger.Component("desk.notice").Error(ctx, "create notice failed",
				logger.Event("desk.notice.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create notice failed")
		}
		if noticeStatus == 1 {
			s.dispatchNoticePublishedAsync(ctx, notice.ID, title, category)
		}
		return &deskv1.SaveNoticeResponse{
			Id: notice.ID.Int64(),
		}, nil
	}

	// 修改已有通知公告
	var existing model.Notice
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "通知公告不存在", "Announcement not found"))
		}
		logger.Component("desk.notice").Error(ctx, "query notice for update failed",
			logger.Event("desk.notice.update_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query notice failed")
	}

	updates := map[string]any{
		"title":        title,
		"category":     category,
		"release_time": releaseTime,
		"content":      req.Content,
		"status":       noticeStatus,
	}
	if err := s.saveNoticeWithOutbox(ctx, func(tx *gorm.DB) error {
		return tx.Model(&existing).Updates(updates).Error
	}, existing.ID, title, int32(category), releaseTime); err != nil {
		logger.Component("desk.notice").Error(ctx, "update notice failed",
			logger.Event("desk.notice.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update notice failed")
	}
	if noticeStatus == 1 {
		s.dispatchNoticePublishedAsync(ctx, existing.ID, title, category)
	}

	return &deskv1.SaveNoticeResponse{
		Id: existing.ID.Int64(),
	}, nil
}

type deskTableCacheKey struct {
	pool  any
	table string
}

var (
	deskTableCacheMu sync.RWMutex
	deskTableCache   = make(map[deskTableCacheKey]struct{})
)

func deskDBCacheKey(db *gorm.DB) any {
	if db.Config != nil && db.Config.ConnPool != nil && reflect.TypeOf(db.Config.ConnPool).Comparable() {
		return db.Config.ConnPool
	}
	return db
}

// deskHasTable 按数据库连接池/实例缓存表存在性（仅缓存 exists==true，避免污染多 DB 单测与先建服务后建表场景）。
func deskHasTable(db *gorm.DB, dst any, table string) bool {
	if db == nil {
		return false
	}
	m := db.Migrator()
	if m == nil {
		return false
	}
	key := deskTableCacheKey{pool: deskDBCacheKey(db), table: table}
	deskTableCacheMu.RLock()
	_, hit := deskTableCache[key]
	deskTableCacheMu.RUnlock()
	if hit {
		return true
	}
	if !m.HasTable(dst) {
		return false
	}
	deskTableCacheMu.Lock()
	if len(deskTableCache) >= 4096 {
		clear(deskTableCache)
	}
	deskTableCache[key] = struct{}{}
	deskTableCacheMu.Unlock()
	return true
}

// saveNoticeWithOutbox 在同一本地数据库事务中执行公告持久化并写入 `blade_mq_outbox` 本地消息表（若存在表结构），
// 事务提交后立即触发一次 OutboxRelay 扫描投递；若测试环境未建 Outbox 表则回退至直接发布，保障零双写丢失隐患。
func (s *DeskServer) saveNoticeWithOutbox(
	ctx context.Context,
	bizFn func(tx *gorm.DB) error,
	id snowflake.ID,
	title string,
	category int32,
	releaseTime string,
) error {
	tenantID := tenant.FromTenant(ctx)
	ev := events.NoticePublishedEvent{
		ID:          events.ID(id),
		TenantID:    tenantID,
		Title:       title,
		Category:    category,
		ReleaseTime: releaseTime,
	}

	if s.svcCtx.MQBroker != nil && deskHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox") {
		if err := mq.ExecuteInTx(ctx, s.svcCtx.DB, events.TopicNoticePublished, ev, bizFn, mq.WithKey(tenantID)); err != nil {
			return err
		}
		s.flushOutboxOnce(ctx)
		return nil
	}

	if err := s.svcCtx.DB.WithContext(ctx).Transaction(bizFn); err != nil {
		return err
	}
	if s.svcCtx.MQBroker != nil {
		_ = s.svcCtx.MQBroker.Publish(ctx, events.TopicNoticePublished, ev, mq.WithKey(tenantID))
	}
	return nil
}

func (s *DeskServer) dispatchNoticePublishedAsync(ctx context.Context, noticeID snowflake.ID, title string, category int) {
	if s == nil || s.notifServer == nil || noticeID <= 0 {
		return
	}
	tenantID := tenant.FromTenant(ctx)
	now := time.Now().UTC()
	idempKey := fmt.Sprintf("notice_published:%d:%d", noticeID.Int64(), now.UnixMilli())
	req := &notificationv1.DispatchEventRequest{
		TenantId:       tenantID,
		IdempotencyKey: idempKey,
		EventCode:      notification.EventDeskNoticePublished,
		SourceService:  "desk",
		BizType:        "NOTICE",
		BizId:          noticeID.Int64(),
		ActionUrl:      "/desk/notice",
		ActionStatus:   model.InboxActionStatusInfo,
		Audience: &notificationv1.NotificationAudience{
			TenantAll: true,
		},
		Vars: map[string]string{
			"notice_id": noticeID.String(),
			"title":     title,
			"category":  strconv.Itoa(category),
		},
	}
	baseCtx := tenant.WithTenant(context.WithoutCancel(ctx), tenantID)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				logger.Component("desk.notice").Warn(baseCtx, "dispatch desk.notice.published panicked",
					logger.Event("desk.notice.notif_dispatch.panic"),
					logger.String("panic", fmt.Sprint(r)),
				)
			}
		}()
		dispatchCtx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
		defer cancel()
		if _, err := s.notifServer.DispatchEvent(dispatchCtx, req); err != nil {
			logger.Component("desk.notice").Warn(dispatchCtx, "dispatch desk.notice.published failed",
				logger.Event("desk.notice.notif_dispatch.failed"),
				logger.Int64("notice_id", noticeID.Int64()),
				logger.Err(err),
			)
		}
	}()
}

func (s *DeskServer) flushOutboxOnce(ctx context.Context) {
	if s == nil || s.svcCtx == nil {
		return
	}
	s.svcCtx.FlushOutboxOnce(ctx)
}

// DeleteNotices 批量逻辑软删除通知公告（将 is_deleted 置为 1）。
func (s *DeskServer) DeleteNotices(ctx context.Context, req *deskv1.DeleteNoticesRequest) (*deskv1.DeleteNoticesResponse, error) {
	if req == nil || len(req.Ids) == 0 {
		return nil, status.Error(codes.InvalidArgument, "ids cannot be empty")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}

	validIDs := make([]int64, 0, len(req.Ids))
	for _, id := range req.Ids {
		if id > 0 {
			validIDs = append(validIDs, id)
		}
	}
	if len(validIDs) == 0 {
		return nil, status.Error(codes.InvalidArgument, "no valid notice ids provided")
	}

	tenantID := tenant.FromTenant(ctx)
	hasOutbox := s.svcCtx.MQBroker != nil && deskHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	now := time.Now().UTC()
	var deletedIDs []int64
	var affected int64
	var deletedEvent events.NoticeDeletedEvent

	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&model.Notice{}).
			Where("tenant_id = ? AND id IN ? AND is_deleted = 0", tenantID, validIDs).
			Pluck("id", &deletedIDs).Error; err != nil {
			return err
		}
		if len(deletedIDs) == 0 {
			return nil
		}
		res := tx.Model(&model.Notice{}).
			Where("tenant_id = ? AND id IN ? AND is_deleted = 0", tenantID, deletedIDs).
			Update("is_deleted", 1)
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected == 0 {
			return nil
		}

		evIDs := make([]events.ID, 0, len(deletedIDs))
		for _, id := range deletedIDs {
			evIDs = append(evIDs, events.ID(id))
		}
		deletedEvent = events.NoticeDeletedEvent{
			TenantID:  tenantID,
			NoticeIDs: evIDs,
			DeletedAt: now.Format(time.RFC3339Nano),
		}
		if hasOutbox {
			return mq.PublishInTx(ctx, tx, events.TopicNoticeDeleted, deletedEvent, mq.WithKey(tenantID))
		}
		return nil
	})
	if err != nil {
		logger.Component("desk.notice").Error(ctx, "delete notices failed",
			logger.Event("desk.notice.delete.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "delete notices failed")
	}
	if affected > 0 {
		s.dispatchOutboxOrDirect(ctx, hasOutbox, events.TopicNoticeDeleted, deletedEvent, tenantID)
	}

	return &deskv1.DeleteNoticesResponse{
		Affected: affected,
	}, nil
}

func toProtoNotice(n model.Notice) *deskv1.NoticeInfo {
	createTime := ""
	if !n.CreateTime.IsZero() {
		createTime = n.CreateTime.Format("2006-01-02 15:04:05")
	}
	return &deskv1.NoticeInfo{
		Id:          n.ID.Int64(),
		TenantId:    n.TenantID,
		Title:       n.Title,
		Category:    int32(n.Category),
		ReleaseTime: n.ReleaseTime,
		Content:     n.Content,
		Status:      int32(n.Status),
		CreateUser:  n.CreateUser.Int64(),
		CreateDept:  n.CreateDept.Int64(),
		CreateTime:  createTime,
	}
}
