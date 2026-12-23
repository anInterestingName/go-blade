package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// MarkNoticeRead 幂等标记单条通知公告为当前用户已读并返回最新公告未读数。
func (s *DeskServer) MarkNoticeRead(
	ctx context.Context,
	req *deskv1.MarkNoticeReadRequest,
) (*deskv1.MarkNoticeReadResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.NoticeId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "notice_id must be greater than 0")
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	var exists int64
	if err := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.Notice{}).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", req.NoticeId, tenantID).
		Count(&exists).Error; err != nil {
		logger.Component("desk.notice").Error(dbCtx, "check notice existence failed",
			logger.Event("desk.notice.read.check.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "check notice failed")
	}
	if exists == 0 {
		return nil, status.Error(codes.NotFound, i18n.Text(ctx, "通知公告不存在", "Announcement not found"))
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	row := model.NoticeRead{
		ID:         snowflake.NextID(),
		UserID:     snowflake.ID(claims.UserID),
		NoticeID:   snowflake.ID(req.NoticeId),
		ReadTime:   now,
		TenantID:   tenantID,
		CreateUser: snowflake.ID(claims.UserID),
		CreateDept: snowflake.ID(claims.DeptID),
		CreateTime: now,
		UpdateUser: snowflake.ID(claims.UserID),
		UpdateTime: now,
		Status:     1,
		IsDeleted:  0,
	}

	onConflict := clause.OnConflict{
		Columns: []clause.Column{
			{Name: "tenant_id"},
			{Name: "user_id"},
			{Name: "notice_id"},
		},
		DoNothing: true,
	}
	if s.svcCtx.DB.Dialector != nil && s.svcCtx.DB.Dialector.Name() == database.DriverPostgres {
		// 使用字面量 SQL 谓词而非参数化 clause.Eq，确保 pgx 切 generic plan 后仍精确匹配部分唯一索引 uq_notice_read_tenant_user_notice。
		onConflict.TargetWhere = clause.Where{
			Exprs: []clause.Expression{clause.Expr{SQL: "is_deleted = 0"}},
		}
	}

	if err := s.svcCtx.DB.WithContext(dbCtx).Clauses(onConflict).Create(&row).Error; err != nil {
		logger.Component("desk.notice").Error(dbCtx, "mark notice read failed",
			logger.Event("desk.notice.read.mark.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "mark notice read failed")
	}

	unreadCount, err := countUnreadNotices(dbCtx, s.svcCtx.DB, tenantID, claims.UserID)
	if err != nil {
		logger.Component("desk.notice").Error(dbCtx, "count unread notices failed",
			logger.Event("desk.notice.unread_count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count unread notices failed")
	}

	return &deskv1.MarkNoticeReadResponse{
		UnreadCount: unreadCount,
	}, nil
}

// MarkAllNoticesRead 通过 O(1) 水位线更新将当前登录用户全部有效公告标为已读。
func (s *DeskServer) MarkAllNoticesRead(
	ctx context.Context,
	_ *deskv1.MarkAllNoticesReadRequest,
) (*deskv1.MarkAllNoticesReadResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	now := time.Now().UTC().Truncate(time.Millisecond)
	effectiveWatermark := now

	err = s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		if tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres {
			// 水位线同时取 GREATEST(now, COALESCE(MAX(create_time), now))，消除时钟微偏导致的同批已发布公告漏标。
			const upsertPG = `
WITH max_notice AS (
    SELECT COALESCE(MAX(create_time), ?::timestamp(3)) AS max_ct
    FROM blade_notice
    WHERE tenant_id = ? AND status = 1 AND is_deleted = 0
),
target AS (
    SELECT GREATEST(?::timestamp(3), max_ct) AS wm FROM max_notice
)
INSERT INTO blade_notif_user_state (
    id, user_id, notice_read_watermark, quiet_hours_enabled, quiet_start_min, quiet_end_min, timezone,
    tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted
)
SELECT ?, ?, target.wm, false, 1320, 480, 'Asia/Shanghai', ?, ?, ?, ?, ?, ?, 1, 0
FROM target
ON CONFLICT (tenant_id, user_id) WHERE is_deleted = 0
DO UPDATE SET
    notice_read_watermark = GREATEST(
        COALESCE(blade_notif_user_state.notice_read_watermark, EXCLUDED.notice_read_watermark),
        EXCLUDED.notice_read_watermark
    ),
    update_user = EXCLUDED.update_user,
    update_time = EXCLUDED.update_time
RETURNING notice_read_watermark`
			var returned sql.NullTime
			if err := tx.Raw(
				upsertPG,
				now,
				tenantID,
				now,
				snowflake.NextID().Int64(),
				claims.UserID,
				tenantID,
				claims.UserID,
				claims.DeptID,
				now,
				claims.UserID,
				now,
			).Scan(&returned).Error; err != nil {
				return err
			}
			if returned.Valid && !returned.Time.IsZero() {
				effectiveWatermark = returned.Time.UTC()
			}
			return nil
		}

		// 非 PG 路径（SQLite 单测）同步取 GREATEST(now, latest create_time)
		targetWM := now
		var latestNotice model.Notice
		if err := tx.Model(&model.Notice{}).
			Select("create_time").
			Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).
			Order("create_time DESC").
			Limit(1).
			Find(&latestNotice).Error; err != nil {
			return err
		}
		if !latestNotice.CreateTime.IsZero() && latestNotice.CreateTime.UTC().After(targetWM) {
			// SQLite 保留亚毫秒精度，严禁向下 Truncate 导致同毫秒公告仍满足 create_time > watermark。
			targetWM = latestNotice.CreateTime.UTC()
		}
		effectiveWatermark = targetWM

		var existing model.NotifUserState
		findErr := tx.Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", tenantID, claims.UserID).First(&existing).Error
		if errors.Is(findErr, gorm.ErrRecordNotFound) {
			wm := targetWM
			state := model.NotifUserState{
				ID:                  snowflake.NextID(),
				UserID:              snowflake.ID(claims.UserID),
				NoticeReadWatermark: &wm,
				QuietHoursEnabled:   false,
				QuietStartMin:       1320,
				QuietEndMin:         480,
				Timezone:            "Asia/Shanghai",
				TenantID:            tenantID,
				CreateUser:          snowflake.ID(claims.UserID),
				CreateDept:          snowflake.ID(claims.DeptID),
				CreateTime:          now,
				UpdateUser:          snowflake.ID(claims.UserID),
				UpdateTime:          now,
				Status:              1,
				IsDeleted:           0,
			}
			return tx.Create(&state).Error
		}
		if findErr != nil {
			return findErr
		}
		if existing.NoticeReadWatermark != nil && existing.NoticeReadWatermark.After(targetWM) {
			effectiveWatermark = existing.NoticeReadWatermark.UTC()
			return nil
		}
		return tx.Model(&model.NotifUserState{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", existing.ID, tenantID).
			Updates(map[string]any{
				"notice_read_watermark": targetWM,
				"update_user":           snowflake.ID(claims.UserID),
				"update_time":           now,
			}).Error
	})
	if err != nil {
		logger.Component("desk.notice").Error(dbCtx, "mark all notices read failed",
			logger.Event("desk.notice.read_all.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "mark all notices read failed")
	}

	unreadCount, err := countUnreadNotices(dbCtx, s.svcCtx.DB, tenantID, claims.UserID)
	if err != nil {
		logger.Component("desk.notice").Error(dbCtx, "count unread notices after read-all failed",
			logger.Event("desk.notice.unread_count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count unread notices failed")
	}

	return &deskv1.MarkAllNoticesReadResponse{
		UnreadCount: unreadCount,
		Watermark:   effectiveWatermark.Format(time.RFC3339Nano),
	}, nil
}

// GetNoticeUnreadSummary 查询当前登录用户的公告未读数汇总。
func (s *DeskServer) GetNoticeUnreadSummary(
	ctx context.Context,
	_ *deskv1.GetNoticeUnreadSummaryRequest,
) (*deskv1.GetNoticeUnreadSummaryResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	tenantID, claims, err := requireInboxUserIdentity(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, tenantID)

	unreadCount, err := countUnreadNotices(dbCtx, s.svcCtx.DB, tenantID, claims.UserID)
	if err != nil {
		logger.Component("desk.notice").Error(dbCtx, "get notice unread summary failed",
			logger.Event("desk.notice.unread_summary.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "get notice unread summary failed")
	}

	return &deskv1.GetNoticeUnreadSummaryResponse{
		UnreadCount: unreadCount,
	}, nil
}

func loadNoticeReadState(
	ctx context.Context,
	db *gorm.DB,
	tenantID string,
	userID int64,
	noticeIDs []int64,
) (*time.Time, map[int64]struct{}, error) {
	var watermark *time.Time
	if deskHasTable(db, &model.NotifUserState{}, (model.NotifUserState{}).TableName()) {
		var wm sql.NullTime
		if err := db.WithContext(ctx).
			Model(&model.NotifUserState{}).
			Select("notice_read_watermark").
			Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", tenantID, userID).
			Limit(1).
			Scan(&wm).Error; err != nil {
			return nil, nil, err
		}
		if wm.Valid && !wm.Time.IsZero() {
			t := wm.Time.UTC()
			watermark = &t
		}
	}

	readSet := make(map[int64]struct{})
	if len(noticeIDs) > 0 && deskHasTable(db, &model.NoticeRead{}, (model.NoticeRead{}).TableName()) {
		var ids []int64
		if err := db.WithContext(ctx).
			Model(&model.NoticeRead{}).
			Where("tenant_id = ? AND user_id = ? AND is_deleted = 0 AND notice_id IN ?", tenantID, userID, noticeIDs).
			Pluck("notice_id", &ids).Error; err != nil {
			return nil, nil, err
		}
		for _, id := range ids {
			readSet[id] = struct{}{}
		}
	}
	return watermark, readSet, nil
}

func computeNoticeIsRead(n model.Notice, watermark *time.Time, readIDs map[int64]struct{}) bool {
	if watermark != nil && !n.CreateTime.IsZero() && !n.CreateTime.UTC().After(watermark.UTC()) {
		return true
	}
	if len(readIDs) > 0 {
		if _, ok := readIDs[n.ID.Int64()]; ok {
			return true
		}
	}
	return false
}

func countUnreadNotices(ctx context.Context, db *gorm.DB, tenantID string, userID int64) (int64, error) {
	var watermark *time.Time
	if deskHasTable(db, &model.NotifUserState{}, (model.NotifUserState{}).TableName()) {
		var wm sql.NullTime
		if err := db.WithContext(ctx).
			Model(&model.NotifUserState{}).
			Select("notice_read_watermark").
			Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", tenantID, userID).
			Limit(1).
			Scan(&wm).Error; err != nil {
			return 0, err
		}
		if wm.Valid && !wm.Time.IsZero() {
			t := wm.Time.UTC()
			watermark = &t
		}
	}

	query := db.WithContext(ctx).
		Model(&model.Notice{}).
		Where("blade_notice.tenant_id = ? AND blade_notice.status = 1 AND blade_notice.is_deleted = 0", tenantID)
	if watermark != nil && !watermark.IsZero() {
		query = query.Where("blade_notice.create_time > ?", watermark.UTC())
	}
	if deskHasTable(db, &model.NoticeRead{}, (model.NoticeRead{}).TableName()) {
		// 每个子表独立绑定 tenant_id 参数，避免 blade_notice (blade_ci_ai) 与 blade_notice_read ("C") 跨排序规则等值关联报错。
		query = query.Where(
			"NOT EXISTS (SELECT 1 FROM blade_notice_read r WHERE r.tenant_id = ? AND r.user_id = ? AND r.notice_id = blade_notice.id AND r.is_deleted = 0)",
			tenantID, userID,
		)
	}

	var count int64
	if err := query.Count(&count).Error; err != nil {
		return 0, err
	}
	return count, nil
}
