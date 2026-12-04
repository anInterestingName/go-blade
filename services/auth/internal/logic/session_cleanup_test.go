package logic

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/lock"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

func openSessionCleanupSQLiteDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "session_cleanup.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open sqlite db: %v", err)
	}
	if err := db.AutoMigrate(&model.BrowserSession{}, &model.ConsumedSessionCredential{}); err != nil {
		t.Fatalf("migrate browser session tables: %v", err)
	}
	t.Cleanup(func() {
		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})
	return db
}

func seedSessionCleanupFixture(t *testing.T, db *gorm.DB, now time.Time) {
	t.Helper()
	nowUnix := now.Unix()
	makeSession := func(id string, absExp, revokedAt int64) model.BrowserSession {
		return model.BrowserSession{
			ID:                   id,
			OwnerTenant:          "000000",
			UserID:               snowflake.ID(1001),
			FamilyID:             "fam-" + id,
			AuthenticationMethod: "password",
			AuthenticatedAt:      nowUnix - 86400,
			AbsoluteExpiresAt:    absExp,
			LastUsedAt:           nowUnix - 3600,
			Remembered:           true,
			PolicyVersion:        1,
			PasswordDigest:       strings.Repeat("a", 64),
			CredentialDigest:     strings.Repeat("b", 64),
			Version:              1,
			RevokedAt:            revokedAt,
		}
	}

	var sessions []model.BrowserSession
	// 7 条已超过 1 小时缓冲的正常过期会话
	for i := 0; i < 7; i++ {
		sessions = append(sessions, makeSession(fmt.Sprintf("exp-normal-%02d", i), nowUnix-7200-int64(i*60), 0))
	}
	// 2 条已超过 1 小时缓冲的已撤销过期会话
	for i := 0; i < 2; i++ {
		sessions = append(sessions, makeSession(fmt.Sprintf("exp-revoked-%02d", i), nowUnix-4000-int64(i*60), nowUnix-5000))
	}
	// 2 条刚过期但仍在 1 小时安全缓冲期内的会话
	for i := 0; i < 2; i++ {
		sessions = append(sessions, makeSession(fmt.Sprintf("grace-%02d", i), nowUnix-1800+int64(i*60), 0))
	}
	// 3 条未到期的正常活跃会话（必须 100% 保留）
	for i := 0; i < 3; i++ {
		sessions = append(sessions, makeSession(fmt.Sprintf("active-%02d", i), nowUnix+3600+int64(i*60), 0))
	}
	// 3 条未到期的已撤销会话族（revoked_at > 0 且 absolute_expires_at > now，必须 100% 保留）
	for i := 0; i < 3; i++ {
		sessions = append(sessions, makeSession(fmt.Sprintf("unexpired-revoked-%02d", i), nowUnix+7200+int64(i*60), nowUnix-600))
	}
	if err := db.Create(&sessions).Error; err != nil {
		t.Fatalf("seed sessions: %v", err)
	}

	var consumed []model.ConsumedSessionCredential
	// 8 条已超过 1 小时缓冲的过期消费摘要
	for i := 0; i < 8; i++ {
		consumed = append(consumed, model.ConsumedSessionCredential{
			SessionID: fmt.Sprintf("exp-normal-%02d", i%7),
			Digest:    fmt.Sprintf("expired-digest-%02d", i),
			ExpiresAt: nowUnix - 7200 - int64(i*30),
		})
	}
	// 2 条刚过期但仍在缓冲期内的消费摘要
	for i := 0; i < 2; i++ {
		consumed = append(consumed, model.ConsumedSessionCredential{
			SessionID: fmt.Sprintf("grace-%02d", i),
			Digest:    fmt.Sprintf("grace-digest-%02d", i),
			ExpiresAt: nowUnix - 1800 + int64(i*30),
		})
	}
	// 4 条未到期的已消费摘要（必须 100% 保留以检测重放攻击）
	for i := 0; i < 4; i++ {
		consumed = append(consumed, model.ConsumedSessionCredential{
			SessionID: fmt.Sprintf("active-%02d", i%3),
			Digest:    fmt.Sprintf("live-digest-%02d", i),
			ExpiresAt: nowUnix + 3600 + int64(i*60),
		})
	}
	if err := db.Create(&consumed).Error; err != nil {
		t.Fatalf("seed consumed credentials: %v", err)
	}
}

func assertCleanupPreservedIDs(t *testing.T, db *gorm.DB, wantSessionIDs, wantConsumedDigests []string) {
	t.Helper()
	var remainingSessions []string
	if err := db.Model(&model.BrowserSession{}).Order("id ASC").Pluck("id", &remainingSessions).Error; err != nil {
		t.Fatalf("query remaining sessions: %v", err)
	}
	if len(remainingSessions) != len(wantSessionIDs) {
		t.Fatalf("remaining sessions count = %d (%v), want %d (%v)", len(remainingSessions), remainingSessions, len(wantSessionIDs), wantSessionIDs)
	}
	for i := range wantSessionIDs {
		if remainingSessions[i] != wantSessionIDs[i] {
			t.Fatalf("remaining sessions = %v, want %v", remainingSessions, wantSessionIDs)
		}
	}

	var remainingDigests []string
	if err := db.Model(&model.ConsumedSessionCredential{}).Order("digest ASC").Pluck("digest", &remainingDigests).Error; err != nil {
		t.Fatalf("query remaining consumed digests: %v", err)
	}
	if len(remainingDigests) != len(wantConsumedDigests) {
		t.Fatalf("remaining consumed count = %d (%v), want %d (%v)", len(remainingDigests), remainingDigests, len(wantConsumedDigests), wantConsumedDigests)
	}
	for i := range wantConsumedDigests {
		if remainingDigests[i] != wantConsumedDigests[i] {
			t.Fatalf("remaining consumed = %v, want %v", remainingDigests, wantConsumedDigests)
		}
	}
}

func runBatchAndInvariantSuite(t *testing.T, db *gorm.DB) {
	t.Helper()
	now := time.Unix(1_800_000_000, 0).UTC()
	seedSessionCleanupFixture(t, db, now)

	svcCtx := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				BrowserSessionEnabled: true,
				BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
					BatchSize:        3,
					MaxBatchesPerRun: 2, // 每轮最多删除 6 条，触发截断
				},
			},
		},
	}
	cleaner := NewBrowserSessionCleaner(svcCtx)

	// 第 1 轮：受 BatchSize=3 * MaxBatchesPerRun=2 限制，每张表精确删除 6 条并标记 Truncated=true。
	res1, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("round 1 RunOnce failed: %v", err)
	}
	if res1.DeletedSessions != 6 || res1.SessionBatches != 2 || res1.DeletedConsumed != 6 || res1.ConsumedBatches != 2 || !res1.Truncated {
		t.Fatalf("unexpected round 1 result: %+v", res1)
	}

	// 第 2 轮：清理剩余 3 条过期会话与 2 条过期消费摘要，Truncated=false。
	res2, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("round 2 RunOnce failed: %v", err)
	}
	if res2.DeletedSessions != 3 || res2.SessionBatches != 1 || res2.DeletedConsumed != 2 || res2.ConsumedBatches != 1 || res2.Truncated {
		t.Fatalf("unexpected round 2 result: %+v", res2)
	}

	// 安全边界断言：未到期正常会话、未到期已撤销会话、未到期已消费摘要及缓冲期内记录 100% 保留。
	assertCleanupPreservedIDs(
		t,
		db,
		[]string{
			"active-00", "active-01", "active-02",
			"grace-00", "grace-01",
			"unexpired-revoked-00", "unexpired-revoked-01", "unexpired-revoked-02",
		},
		[]string{
			"grace-digest-00", "grace-digest-01",
			"live-digest-00", "live-digest-01", "live-digest-02", "live-digest-03",
		},
	)

	// 第 3 轮：将安全缓冲置为 0，仅清理已过期的缓冲记录，未到期记录仍 100% 保留。
	zero := int64(0)
	svcCtx.Config.Auth.BrowserSessionCleanup.GracePeriodSeconds = &zero
	res3, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("round 3 RunOnce failed: %v", err)
	}
	if res3.DeletedSessions != 2 || res3.DeletedConsumed != 2 || res3.Truncated {
		t.Fatalf("unexpected round 3 result: %+v", res3)
	}
	assertCleanupPreservedIDs(
		t,
		db,
		[]string{
			"active-00", "active-01", "active-02",
			"unexpired-revoked-00", "unexpired-revoked-01", "unexpired-revoked-02",
		},
		[]string{
			"live-digest-00", "live-digest-01", "live-digest-02", "live-digest-03",
		},
	)
}

func TestBrowserSessionCleaner_BatchLoopTruncationAndSecurityInvariants(t *testing.T) {
	if got := (config.BrowserSessionCleanupConfig{BatchSize: 50000}).EffectiveBatchSize(); got != 5000 {
		t.Fatalf("oversized BatchSize should be clamped to 5000, got %d", got)
	}
	db := openSessionCleanupSQLiteDB(t)
	runBatchAndInvariantSuite(t, db)
}

type sqlRecorderLogger struct {
	mu      sync.Mutex
	queries []string
}

func (l *sqlRecorderLogger) LogMode(logger.LogLevel) logger.Interface { return l }
func (l *sqlRecorderLogger) Info(context.Context, string, ...any)     {}
func (l *sqlRecorderLogger) Warn(context.Context, string, ...any)     {}
func (l *sqlRecorderLogger) Error(context.Context, string, ...any)    {}
func (l *sqlRecorderLogger) Trace(_ context.Context, _ time.Time, fc func() (string, int64), _ error) {
	sqlStmt, _ := fc()
	l.mu.Lock()
	l.queries = append(l.queries, sqlStmt)
	l.mu.Unlock()
}

func (l *sqlRecorderLogger) reset() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := append([]string(nil), l.queries...)
	l.queries = nil
	return out
}

func TestBrowserSessionCleaner_LimitOneTruncationProbeNoCountAndExactBoundary(t *testing.T) {
	recorder := &sqlRecorderLogger{}
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "session_cleanup_probe.db")), &gorm.Config{
		Logger: recorder,
	})
	if err != nil {
		t.Fatalf("open sqlite db: %v", err)
	}
	t.Cleanup(func() {
		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})
	if err := db.AutoMigrate(&model.BrowserSession{}, &model.ConsumedSessionCredential{}); err != nil {
		t.Fatalf("migrate browser session tables: %v", err)
	}

	now := time.Unix(1_800_000_000, 0).UTC()
	nowUnix := now.Unix()
	seedExact := func(prefix string, sessionCount, consumedCount int) {
		var sessions []model.BrowserSession
		for i := 0; i < sessionCount; i++ {
			id := fmt.Sprintf("%s-sess-%02d", prefix, i)
			sessions = append(sessions, model.BrowserSession{
				ID:                   id,
				OwnerTenant:          "000000",
				UserID:               snowflake.ID(1001),
				FamilyID:             "fam-" + id,
				AuthenticationMethod: "password",
				AuthenticatedAt:      nowUnix - 86400,
				AbsoluteExpiresAt:    nowUnix - 7200 - int64(i*60),
				LastUsedAt:           nowUnix - 3600,
				Remembered:           true,
				PolicyVersion:        1,
				PasswordDigest:       strings.Repeat("a", 64),
				CredentialDigest:     strings.Repeat("b", 64),
				Version:              1,
			})
		}
		if len(sessions) > 0 {
			if err := db.Create(&sessions).Error; err != nil {
				t.Fatalf("seed sessions (%s): %v", prefix, err)
			}
		}
		var consumed []model.ConsumedSessionCredential
		for i := 0; i < consumedCount; i++ {
			consumed = append(consumed, model.ConsumedSessionCredential{
				SessionID: fmt.Sprintf("%s-sess-%02d", prefix, i),
				Digest:    fmt.Sprintf("%s-digest-%02d", prefix, i),
				ExpiresAt: nowUnix - 7200 - int64(i*60),
			})
		}
		if len(consumed) > 0 {
			if err := db.Create(&consumed).Error; err != nil {
				t.Fatalf("seed consumed (%s): %v", prefix, err)
			}
		}
	}

	assertLimitOneProbeNoCount := func(t *testing.T, queries []string, wantSessionProbe, wantConsumedProbe bool) (string, string) {
		t.Helper()
		var sessionProbeSQL, consumedProbeSQL string
		for _, q := range queries {
			lower := strings.ToLower(strings.TrimSpace(q))
			if strings.Contains(lower, "count(") {
				t.Fatalf("cleanup must not execute aggregate COUNT(*) query, got SQL: %s", q)
			}
			if strings.Contains(lower, "order by absolute_expires_at asc limit 1") && strings.Contains(lower, "blade_auth_browser_session") {
				sessionProbeSQL = q
			}
			if strings.Contains(lower, "order by expires_at asc limit 1") && strings.Contains(lower, "blade_auth_session_consumed") {
				consumedProbeSQL = q
			}
		}
		if (sessionProbeSQL != "") != wantSessionProbe {
			t.Fatalf("session LIMIT 1 probe = %q, want present=%t; queries=%v", sessionProbeSQL, wantSessionProbe, queries)
		}
		if (consumedProbeSQL != "") != wantConsumedProbe {
			t.Fatalf("consumed LIMIT 1 probe = %q, want present=%t; queries=%v", consumedProbeSQL, wantConsumedProbe, queries)
		}
		return sessionProbeSQL, consumedProbeSQL
	}

	svcCtx := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				BrowserSessionEnabled: true,
				BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
					BatchSize:        3,
					MaxBatchesPerRun: 2, // 每轮最多删除 6 条
				},
			},
		},
	}
	cleaner := NewBrowserSessionCleaner(svcCtx)

	// 1. 刚好等于 batchSize * maxBatches（各 6 条）：会执行 LIMIT 1 探测，且返回 Truncated=false，严禁出现 COUNT(*)。
	seedExact("exact", 6, 6)
	recorder.reset()
	resExact, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("exact boundary RunOnce failed: %v", err)
	}
	if resExact.DeletedSessions != 6 || resExact.SessionBatches != 2 || resExact.DeletedConsumed != 6 || resExact.ConsumedBatches != 2 || resExact.Truncated {
		t.Fatalf("exact boundary result = %+v, want 6/2, 6/2, Truncated=false", resExact)
	}
	sessionProbeSQL, consumedProbeSQL := assertLimitOneProbeNoCount(t, recorder.reset(), true, true)

	// 2. 仅会话表超限（7 条会话、2 条已消费）：仅会话表触发 LIMIT 1 探测且 Truncated=true。
	seedExact("sess-over", 7, 2)
	recorder.reset()
	resSessOver, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("session overflow RunOnce failed: %v", err)
	}
	if resSessOver.DeletedSessions != 6 || resSessOver.DeletedConsumed != 2 || !resSessOver.Truncated {
		t.Fatalf("session overflow result = %+v, want 6/2, Truncated=true", resSessOver)
	}
	assertLimitOneProbeNoCount(t, recorder.reset(), true, false)

	// 清理残留的 1 条过期会话，确认下一轮无探测且 Truncated=false。
	recorder.reset()
	resDrain, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("drain RunOnce failed: %v", err)
	}
	if resDrain.DeletedSessions != 1 || resDrain.DeletedConsumed != 0 || resDrain.Truncated {
		t.Fatalf("drain result = %+v, want 1/0, Truncated=false", resDrain)
	}
	assertLimitOneProbeNoCount(t, recorder.reset(), false, false)

	// 3. 仅已消费摘要表超限（2 条会话、7 条已消费）：仅已消费摘要表触发 LIMIT 1 探测且 Truncated=true。
	seedExact("cons-over", 2, 7)
	recorder.reset()
	resConsOver, err := cleaner.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("consumed overflow RunOnce failed: %v", err)
	}
	if resConsOver.DeletedSessions != 2 || resConsOver.DeletedConsumed != 6 || !resConsOver.Truncated {
		t.Fatalf("consumed overflow result = %+v, want 2/6, Truncated=true", resConsOver)
	}
	assertLimitOneProbeNoCount(t, recorder.reset(), false, true)

	// 4. 对 GORM 实际生成的两张表 LIMIT 1 探测 SQL 执行 EXPLAIN QUERY PLAN，确认命中过期时间覆盖索引。
	type planRow struct {
		Detail string
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{name: "sessions probe", sql: sessionProbeSQL},
		{name: "consumed probe", sql: consumedProbeSQL},
	} {
		var rows []planRow
		if err := db.Raw("EXPLAIN QUERY PLAN " + tc.sql).Scan(&rows).Error; err != nil {
			t.Fatalf("%s explain failed (%s): %v", tc.name, tc.sql, err)
		}
		var details []string
		for _, r := range rows {
			details = append(details, r.Detail)
		}
		joined := strings.ToUpper(strings.Join(details, " | "))
		if !strings.Contains(joined, "COVERING INDEX") || strings.Contains(joined, "USE TEMP B-TREE") {
			t.Fatalf("%s expected covering index scan without temp B-tree for %q, got plan: %s", tc.name, tc.sql, joined)
		}
	}
}

func TestBrowserSessionCleaner_ProbeErrorPreservesPartialProgress(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	nowUnix := now.Unix()

	seedOverflow := func(t *testing.T, db *gorm.DB, prefix string) {
		t.Helper()
		var sessions []model.BrowserSession
		var consumed []model.ConsumedSessionCredential
		for i := 0; i < 7; i++ {
			id := fmt.Sprintf("%s-sess-%02d", prefix, i)
			sessions = append(sessions, model.BrowserSession{
				ID:                   id,
				OwnerTenant:          "000000",
				UserID:               snowflake.ID(1001),
				FamilyID:             "fam-" + id,
				AuthenticationMethod: "password",
				AuthenticatedAt:      nowUnix - 86400,
				AbsoluteExpiresAt:    nowUnix - 7200 - int64(i*60),
				LastUsedAt:           nowUnix - 3600,
				Remembered:           true,
				PolicyVersion:        1,
				PasswordDigest:       strings.Repeat("a", 64),
				CredentialDigest:     strings.Repeat("b", 64),
				Version:              1,
			})
			consumed = append(consumed, model.ConsumedSessionCredential{
				SessionID: id,
				Digest:    fmt.Sprintf("%s-digest-%02d", prefix, i),
				ExpiresAt: nowUnix - 7200 - int64(i*60),
			})
		}
		if err := db.Create(&sessions).Error; err != nil {
			t.Fatalf("seed sessions: %v", err)
		}
		if err := db.Create(&consumed).Error; err != nil {
			t.Fatalf("seed consumed: %v", err)
		}
	}

	// 1. 已消费摘要表 LIMIT 1 探测失败时，应返回错误并保留已提交的 6 条/2 批删除进度。
	t.Run("consumed probe error", func(t *testing.T) {
		db := openSessionCleanupSQLiteDB(t)
		seedOverflow(t, db, "cons-err")
		probeErr := errors.New("injected consumed probe failure")
		if err := db.Callback().Query().Before("gorm:query").Register("test:fail_consumed_probe", func(tx *gorm.DB) {
			if tx.Statement == nil || tx.Statement.Table != (model.ConsumedSessionCredential{}).TableName() {
				return
			}
			if limitClause, ok := tx.Statement.Clauses["LIMIT"]; ok {
				if lim, ok := limitClause.Expression.(clause.Limit); ok && lim.Limit != nil && *lim.Limit == 1 {
					_ = tx.AddError(probeErr)
				}
			}
		}); err != nil {
			t.Fatalf("register query callback: %v", err)
		}

		cleaner := NewBrowserSessionCleaner(&svc.ServiceContext{
			DB:           db,
			SessionClock: func() time.Time { return now },
			Config: config.Config{
				Auth: config.AuthConfig{
					BrowserSessionEnabled: true,
					BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
						BatchSize:        3,
						MaxBatchesPerRun: 2,
					},
				},
			},
		})
		res, err := cleaner.RunOnce(context.Background())
		if !errors.Is(err, probeErr) {
			t.Fatalf("expected injected probe error, got err=%v", err)
		}
		if res.DeletedConsumed != 6 || res.ConsumedBatches != 2 || res.DeletedSessions != 0 || res.SessionBatches != 0 {
			t.Fatalf("partial result not preserved on consumed probe error: %+v", res)
		}
	})

	// 2. 会话表 LIMIT 1 探测失败时，应返回错误并保留两张表已提交的删除计数与已消费表的 Truncated 状态。
	t.Run("sessions probe error", func(t *testing.T) {
		db := openSessionCleanupSQLiteDB(t)
		seedOverflow(t, db, "sess-err")
		probeErr := errors.New("injected session probe failure")
		if err := db.Callback().Query().Before("gorm:query").Register("test:fail_session_probe", func(tx *gorm.DB) {
			if tx.Statement == nil || tx.Statement.Table != (model.BrowserSession{}).TableName() {
				return
			}
			if limitClause, ok := tx.Statement.Clauses["LIMIT"]; ok {
				if lim, ok := limitClause.Expression.(clause.Limit); ok && lim.Limit != nil && *lim.Limit == 1 {
					_ = tx.AddError(probeErr)
				}
			}
		}); err != nil {
			t.Fatalf("register query callback: %v", err)
		}

		cleaner := NewBrowserSessionCleaner(&svc.ServiceContext{
			DB:           db,
			SessionClock: func() time.Time { return now },
			Config: config.Config{
				Auth: config.AuthConfig{
					BrowserSessionEnabled: true,
					BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
						BatchSize:        3,
						MaxBatchesPerRun: 2,
					},
				},
			},
		})
		res, err := cleaner.RunOnce(context.Background())
		if !errors.Is(err, probeErr) {
			t.Fatalf("expected injected probe error, got err=%v", err)
		}
		if res.DeletedConsumed != 6 || res.ConsumedBatches != 2 || res.DeletedSessions != 6 || res.SessionBatches != 2 || !res.Truncated {
			t.Fatalf("partial result not preserved on session probe error: %+v", res)
		}
	})
}

func TestBrowserSessionCleaner_SkipWhenNilDBOrDisabled(t *testing.T) {
	// 无 DB 时安全跳过。
	nilSvc := &svc.ServiceContext{}
	res, err := NewBrowserSessionCleaner(nilSvc).RunOnce(context.Background())
	if err != nil || res.DeletedSessions != 0 || res.DeletedConsumed != 0 {
		t.Fatalf("nil DB should skip safely: res=%+v err=%v", res, err)
	}
	if sched, err := StartBrowserSessionCleanupScheduler(context.Background(), nilSvc, nil); err != nil || sched != nil {
		t.Fatalf("nil DB scheduler should return (nil, nil): sched=%v err=%v", sched, err)
	}

	// 显式关闭开关时安全跳过且不删除任何数据。
	db := openSessionCleanupSQLiteDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	seedSessionCleanupFixture(t, db, now)
	disabled := false
	svcCtx := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
					Enabled: &disabled,
				},
			},
		},
	}
	res, err = NewBrowserSessionCleaner(svcCtx).RunOnce(context.Background())
	if err != nil || res.DeletedSessions != 0 || res.DeletedConsumed != 0 {
		t.Fatalf("disabled cleaner should skip safely: res=%+v err=%v", res, err)
	}
	if sched, err := StartBrowserSessionCleanupScheduler(context.Background(), svcCtx, nil); err != nil || sched != nil {
		t.Fatalf("disabled scheduler should return (nil, nil): sched=%v err=%v", sched, err)
	}
	var count int64
	if err := db.Model(&model.BrowserSession{}).Count(&count).Error; err != nil || count != 17 {
		t.Fatalf("disabled cleaner must not touch rows: count=%d err=%v", count, err)
	}
}

func TestBrowserSessionCleanupScheduler_DistributedLockAndLifecycleShutdown(t *testing.T) {
	db := openSessionCleanupSQLiteDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	seedSessionCleanupFixture(t, db, now)

	svcCtx := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				BrowserSessionEnabled: true,
				BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
					IntervalSeconds: 60,
				},
			},
		},
	}

	runtime.GC()
	baselineGoroutines := runtime.NumGoroutine()

	lc := lifecycle.NewManager(5 * time.Second)
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scheduler, err := StartBrowserSessionCleanupScheduler(runCtx, svcCtx, lc)
	if err != nil || scheduler == nil {
		t.Fatalf("start scheduler failed: sched=%v err=%v", scheduler, err)
	}

	// 1. 模拟另一副本已持有分布式锁：本副本 RunOnce 静默跳过，零删除。
	lockKey := job.JobLockKeyPrefix + BrowserSessionCleanupTaskName
	otherReplicaLock, err := lock.Acquire(context.Background(), lockKey, 30*time.Second)
	if err != nil {
		t.Fatalf("acquire peer lock failed: %v", err)
	}
	if err := scheduler.RunOnce(context.Background(), BrowserSessionCleanupTaskName); err != nil {
		_ = otherReplicaLock.Unlock(context.Background())
		t.Fatalf("RunOnce under peer lock should skip without error: %v", err)
	}
	var count int64
	if err := db.Model(&model.BrowserSession{}).Count(&count).Error; err != nil || count != 17 {
		_ = otherReplicaLock.Unlock(context.Background())
		t.Fatalf("expected 0 rows deleted while lock held by peer, got total=%d err=%v", count, err)
	}

	// 2. 释放对端锁后再次触发，成功执行清理。
	if err := otherReplicaLock.Unlock(context.Background()); err != nil {
		t.Fatalf("release peer lock failed: %v", err)
	}
	if err := scheduler.RunOnce(context.Background(), BrowserSessionCleanupTaskName); err != nil {
		t.Fatalf("RunOnce after lock release failed: %v", err)
	}
	if err := db.Model(&model.BrowserSession{}).Count(&count).Error; err != nil || count != 8 {
		t.Fatalf("expected 8 non-expired/grace sessions remaining, got %d (err=%v)", count, err)
	}

	// 3. 经 lifecycle.Manager 优雅停机后，后台调度协程完全退出，无协程泄漏。
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := lc.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("lifecycle shutdown failed: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baselineGoroutines {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baselineGoroutines+1 {
		t.Fatalf("possible goroutine leak after lifecycle shutdown: baseline=%d current=%d", baselineGoroutines, got)
	}
}

func TestBrowserSessionCleaner_PostgreSQLIntegration(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	if dsn == "" {
		t.Skip("set BLADE_TEST_PG_DSN to run PostgreSQL browser session cleanup integration test")
	}
	db, err := database.InitGorm(database.Config{Driver: "postgres", DSN: dsn})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	schema := fmt.Sprintf("blade_session_cleanup_%d", time.Now().UnixNano())
	if err := db.Exec("CREATE SCHEMA " + schema).Error; err != nil {
		t.Fatalf("create temp schema: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Exec("DROP SCHEMA IF EXISTS " + schema + " CASCADE").Error
		if sqlDB, dbErr := db.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})

	// 在临时 schema 内按生产 DDL 建立索引表，验证 PostgreSQL 索引与元组 IN 批量删除 SQL。
	sessionDDL := fmt.Sprintf(`
		CREATE TABLE %s.blade_auth_browser_session (
			id varchar(64) PRIMARY KEY,
			owner_tenant varchar(12) NOT NULL,
			user_id bigint NOT NULL,
			family_id varchar(64) NOT NULL UNIQUE,
			authentication_method varchar(24) NOT NULL,
			authenticated_at bigint NOT NULL,
			absolute_expires_at bigint NOT NULL,
			last_used_at bigint NOT NULL,
			remembered boolean NOT NULL,
			policy_version bigint NOT NULL,
			security_revision bigint NOT NULL,
			tenant_revision bigint NOT NULL,
			email_revision bigint NOT NULL,
			password_digest varchar(64) NOT NULL,
			credential_digest varchar(64) NOT NULL,
			version bigint NOT NULL,
			revoked_at bigint NOT NULL DEFAULT 0
		);
		CREATE INDEX idx_session_expiry_%s ON %s.blade_auth_browser_session (absolute_expires_at);
		CREATE TABLE %s.blade_auth_session_consumed (
			session_id varchar(64) NOT NULL,
			digest varchar(64) NOT NULL,
			expires_at bigint NOT NULL,
			PRIMARY KEY (session_id, digest)
		);
		CREATE INDEX idx_consumed_expiry_%s ON %s.blade_auth_session_consumed (expires_at);
	`, schema, schema, schema, schema, schema, schema)
	if err := db.Exec(sessionDDL).Error; err != nil {
		t.Fatalf("create temp postgres tables: %v", err)
	}

	scopedDSN := dsn
	if strings.Contains(scopedDSN, "?") {
		scopedDSN += "&search_path=" + schema
	} else {
		scopedDSN += "?search_path=" + schema
	}
	scopedDB, err := database.InitGorm(database.Config{Driver: "postgres", DSN: scopedDSN})
	if err != nil {
		t.Fatalf("connect scoped postgres: %v", err)
	}
	t.Cleanup(func() {
		if sqlDB, dbErr := scopedDB.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})

	recorder := &sqlRecorderLogger{}
	recordedDB := scopedDB.Session(&gorm.Session{Logger: recorder})
	runBatchAndInvariantSuite(t, recordedDB)

	queries := recorder.reset()
	var sessionProbeSQL, consumedProbeSQL string
	for _, q := range queries {
		lower := strings.ToLower(strings.TrimSpace(q))
		if strings.Contains(lower, "count(") {
			t.Fatalf("PostgreSQL cleanup must not execute aggregate COUNT(*) query, got SQL: %s", q)
		}
		if strings.Contains(lower, "order by absolute_expires_at asc limit 1") && strings.Contains(lower, "blade_auth_browser_session") {
			sessionProbeSQL = q
		}
		if strings.Contains(lower, "order by expires_at asc limit 1") && strings.Contains(lower, "blade_auth_session_consumed") {
			consumedProbeSQL = q
		}
	}
	if sessionProbeSQL == "" || consumedProbeSQL == "" {
		t.Fatalf("expected both PostgreSQL ORDER BY ... ASC LIMIT 1 probes, got session=%q consumed=%q", sessionProbeSQL, consumedProbeSQL)
	}

	// 构造堆分布倾斜的大表（前 10,000 行活跃 + 尾部 2,500 行过期）并 VACUUM ANALYZE，
	// 验证真实 PostgreSQL 优化器对 GORM 实际探测 SQL 必须选择 Index Only Scan / Index Scan（严禁退化为 Seq Scan 或 Aggregate）。
	if err := scopedDB.Exec(`TRUNCATE TABLE blade_auth_browser_session, blade_auth_session_consumed`).Error; err != nil {
		t.Fatalf("truncate temp postgres tables: %v", err)
	}
	seedSkewSQL := `
		INSERT INTO blade_auth_browser_session (
			id, owner_tenant, user_id, family_id, authentication_method, authenticated_at,
			absolute_expires_at, last_used_at, remembered, policy_version, security_revision,
			tenant_revision, email_revision, password_digest, credential_digest, version, revoked_at
		)
		SELECT 'act-' || g, '000000', g, 'fam-act-' || g, 'password', 1799000000,
			1800100000 + g, 1799900000, true, 1, 1, 1, 1, repeat('a', 64), repeat('b', 64), 1, 0
		FROM generate_series(1, 10000) g;

		INSERT INTO blade_auth_browser_session (
			id, owner_tenant, user_id, family_id, authentication_method, authenticated_at,
			absolute_expires_at, last_used_at, remembered, policy_version, security_revision,
			tenant_revision, email_revision, password_digest, credential_digest, version, revoked_at
		)
		SELECT 'exp-' || g, '000000', g, 'fam-exp-' || g, 'password', 1799000000,
			1799900000 - g, 1799800000, true, 1, 1, 1, 1, repeat('a', 64), repeat('b', 64), 1, 0
		FROM generate_series(1, 2500) g;

		INSERT INTO blade_auth_session_consumed (session_id, digest, expires_at)
		SELECT 'act-' || g, 'dig-act-' || g, 1800100000 + g FROM generate_series(1, 10000) g;

		INSERT INTO blade_auth_session_consumed (session_id, digest, expires_at)
		SELECT 'exp-' || g, 'dig-exp-' || g, 1799900000 - g FROM generate_series(1, 2500) g;
	`
	if err := scopedDB.Exec(seedSkewSQL).Error; err != nil {
		t.Fatalf("seed skewed postgres backlog: %v", err)
	}
	if err := scopedDB.Exec("VACUUM ANALYZE blade_auth_browser_session").Error; err != nil {
		t.Fatalf("vacuum analyze sessions: %v", err)
	}
	if err := scopedDB.Exec("VACUUM ANALYZE blade_auth_session_consumed").Error; err != nil {
		t.Fatalf("vacuum analyze consumed: %v", err)
	}

	for _, tc := range []struct {
		name      string
		sql       string
		wantIndex string
	}{
		{name: "postgres sessions probe", sql: sessionProbeSQL, wantIndex: strings.ToUpper("idx_session_expiry_" + schema)},
		{name: "postgres consumed probe", sql: consumedProbeSQL, wantIndex: strings.ToUpper("idx_consumed_expiry_" + schema)},
	} {
		var planLines []string
		if err := scopedDB.Raw("EXPLAIN (ANALYZE, BUFFERS) "+tc.sql).Pluck("QUERY PLAN", &planLines).Error; err != nil {
			t.Fatalf("%s explain failed (%s): %v", tc.name, tc.sql, err)
		}
		joined := strings.ToUpper(strings.Join(planLines, "\n"))
		if strings.Contains(joined, "SEQ SCAN") || strings.Contains(joined, "AGGREGATE") {
			t.Fatalf("%s must not fall back to Seq Scan or Aggregate for %q, got plan:\n%s", tc.name, tc.sql, joined)
		}
		if !strings.Contains(joined, "INDEX ONLY SCAN") || !strings.Contains(joined, tc.wantIndex) {
			t.Fatalf("%s expected Index Only Scan on %s for %q, got plan:\n%s", tc.name, tc.wantIndex, tc.sql, joined)
		}
	}
}
