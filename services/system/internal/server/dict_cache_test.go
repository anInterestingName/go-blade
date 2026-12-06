// Package server 验证字典组缓存、失效与权威回源。
package server

import (
	"context"
	"crypto/rand"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// TestDictExactGroupCache 验证精确读取、分页、写后失效及故障回源。
func TestDictExactGroupCache(t *testing.T) {
	_, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Dict{}))
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	verifyDictGroupCache(t, db, mr.Addr())
}

func verifyDictGroupCache(t *testing.T, db *gorm.DB, redisAddr string) {
	t.Helper()
	ctx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	secondTenant := tenant.WithTenant(t.Context(), "100002")
	redis := func() *zeroredis.Redis {
		return zeroredis.MustNewRedis(zeroredis.RedisConf{Host: redisAddr, Type: zeroredis.NodeType})
	}
	s := NewSystemServer(&svc.ServiceContext{DB: db, Redis: redis()})
	replica := NewSystemServer(&svc.ServiceContext{DB: db, Redis: redis()})
	code := "Café_" + time.Now().Format("150405.000000000")
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Dict{
		{ID: 801, Code: code, DictKey: "-1", DictValue: "分类", Sort: 0},
		{ID: 802, ParentID: 801, Code: code, DictKey: "01", DictValue: "选项", DictValueEn: "Option", Sort: 1},
		{ID: 803, Code: code, DictValue: "删除", IsDeleted: 1},
		{ID: 804, Code: "Cafe_" + code[len("Café_"):], DictValue: "重音变体"},
		{ID: 805, Code: "café_" + code[len("Café_"):], DictValue: "大小写变体"},
		{ID: 806, Code: code + "_extra", DictValue: "同前缀"},
		{ID: 807, Code: code + "_moved", DictValue: "目标组"},
	}).Error)
	var queries atomic.Int64
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("dict-translation-count", func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_dict" {
			queries.Add(1)
		}
	}))
	read := func(server *SystemServer, ctx context.Context, req *systemv1.ListDictsRequest) *systemv1.ListDictsResponse {
		t.Helper()
		page, err := server.ListDicts(ctx, req)
		require.NoError(t, err)
		return page
	}

	start := time.Now()
	cold := read(s, ctx, &systemv1.ListDictsRequest{Code: " " + code + " ", ExactCode: true, Size: 1})
	t.Logf("cold dictionary SQL=%d elapsed=%s", queries.Load(), time.Since(start))
	require.EqualValues(t, 2, cold.Total)
	require.EqualValues(t, 801, cold.Records[0].Id)
	require.EqualValues(t, 1, queries.Swap(0))
	start = time.Now()
	warm := read(replica, secondTenant, &systemv1.ListDictsRequest{Code: code, ExactCode: true, Size: 1, Current: 2})
	t.Logf("warm dictionary SQL=%d elapsed=%s", queries.Load(), time.Since(start))
	require.EqualValues(t, 2, warm.Total)
	require.Equal(t, "01", warm.Records[0].DictKey)
	require.Equal(t, "Option", warm.Records[0].DictValueEn)
	require.Zero(t, queries.Load())
	filtered := read(s, ctx, &systemv1.ListDictsRequest{Code: code, ExactCode: true, DictValue: "option", ParentId: 801})
	require.EqualValues(t, 1, filtered.Total)
	require.EqualValues(t, 802, filtered.Records[0].Id)
	require.EqualValues(t, 2, queries.Swap(0))
	_, err := s.ListDicts(ctx, &systemv1.ListDictsRequest{Code: "  ", ExactCode: true})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 非平台租户禁止新增、修改、删除全局字典，但可继续读取全局字典快照。
	_, err = s.SaveDict(secondTenant, &systemv1.SaveDictRequest{Code: code, DictKey: "99", DictValue: "Illegal"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.DeleteDicts(secondTenant, &systemv1.DeleteDictsRequest{Ids: []int64{801}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 有子项的删除被拒绝，同组快照仍为热读。
	_, err = s.DeleteDicts(ctx, &systemv1.DeleteDictsRequest{Ids: []int64{801}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	queries.Store(0)
	read(replica, ctx, &systemv1.ListDictsRequest{Code: code, ExactCode: true})
	require.Zero(t, queries.Load())

	_, err = s.SaveDict(ctx, &systemv1.SaveDictRequest{Id: 802, Code: code, ParentId: 801, DictKey: "01", DictValue: "Renamed"})
	require.NoError(t, err)
	require.Equal(t, "Renamed", read(replica, ctx, &systemv1.ListDictsRequest{Code: code, ExactCode: true}).Records[1].DictValue)
	moved := code + "_moved"
	require.EqualValues(t, 1, read(replica, ctx, &systemv1.ListDictsRequest{Code: moved, ExactCode: true}).Total)
	_, err = s.SaveDict(ctx, &systemv1.SaveDictRequest{Id: 802, Code: moved, DictKey: "01", DictValue: "Moved"})
	require.NoError(t, err)
	require.EqualValues(t, 1, read(replica, ctx, &systemv1.ListDictsRequest{Code: code, ExactCode: true}).Total)
	require.EqualValues(t, 2, read(replica, ctx, &systemv1.ListDictsRequest{Code: moved, ExactCode: true}).Total)
	_, err = s.SaveDict(ctx, &systemv1.SaveDictRequest{Code: moved, DictKey: "02", DictValue: "New"})
	require.NoError(t, err)
	require.EqualValues(t, 3, read(replica, ctx, &systemv1.ListDictsRequest{Code: moved, ExactCode: true}).Total)
	deleted, err := s.DeleteDicts(ctx, &systemv1.DeleteDictsRequest{Ids: []int64{802, 807}})
	require.NoError(t, err)
	require.EqualValues(t, 2, deleted.Affected)
	require.EqualValues(t, 1, read(replica, ctx, &systemv1.ListDictsRequest{Code: moved, ExactCode: true}).Total)

	s.dictCache = newDictGroupCache(dictRedisUnavailable{redis()})
	queries.Store(0)
	start = time.Now()
	require.EqualValues(t, 1, read(s, ctx, &systemv1.ListDictsRequest{Code: moved, ExactCode: true}).Total)
	t.Logf("redis unavailable dictionary SQL=%d elapsed=%s", queries.Load(), time.Since(start))
	require.EqualValues(t, 2, queries.Load())
	noCache := NewSystemServer(&svc.ServiceContext{DB: db})
	require.EqualValues(t, 1, read(noCache, ctx, &systemv1.ListDictsRequest{Code: moved, ExactCode: true}).Total)

	rows := make([]model.Dict, maxPageSize+1)
	for i := range rows {
		rows[i].ID = snowflake.ID(20000 + i)
		rows[i].Code, rows[i].DictValue = code+"_large", "选项"
	}
	require.NoError(t, db.WithContext(ctx).CreateInBatches(&rows, 100).Error)
	large := read(replica, ctx, &systemv1.ListDictsRequest{Code: code + "_large", ExactCode: true, Size: maxPageSize, Current: 2})
	require.EqualValues(t, maxPageSize+1, large.Total)
	require.Len(t, large.Records, 1)
}

type dictRedisUnavailable struct{ dictRedisStore }

func (r dictRedisUnavailable) GetCtx(context.Context, string) (string, error) {
	return "", errors.New("test redis read failure")
}

// TestDictCacheRejectsSlowBackfill 验证新版本的读取不等待旧版本加载。
func TestDictCacheRejectsSlowBackfill(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	verifyDictSlowBackfill(t, mr.Addr())
}

func verifyDictSlowBackfill(t *testing.T, redisAddr string) {
	t.Helper()
	makeCache := func() *dictGroupCache {
		return newDictGroupCache(zeroredis.MustNewRedis(zeroredis.RedisConf{Host: redisAddr, Type: zeroredis.NodeType}))
	}
	first, second := makeCache(), makeCache()
	ctx := t.Context()
	code := "slow_backfill_" + rand.Text()
	started, release := make(chan struct{}), make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		_, err := first.read(ctx, code, func(loadCtx context.Context) ([]model.Dict, error) {
			close(started)
			select {
			case <-release:
				return []model.Dict{{DictValue: "stale"}}, nil
			case <-loadCtx.Done():
				return nil, loadCtx.Err()
			}
		})
		finished <- err
	}()
	select {
	case <-started:
	case err := <-finished:
		t.Fatalf("loader did not start: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("loader did not start before timeout")
	}
	base := dictGroupKey(code)
	oldVersion, err := first.redis.GetCtx(ctx, base+":generation")
	require.NoError(t, err)
	second.invalidate(ctx, code)
	rows, err := second.read(ctx, code, func(context.Context) ([]model.Dict, error) {
		return []model.Dict{{DictValue: "current"}}, nil
	})
	require.NoError(t, err)
	require.Equal(t, "current", rows[0].DictValue)
	close(release)
	require.NoError(t, <-finished)
	raw, err := first.redis.GetCtx(ctx, base+":snapshot:"+oldVersion)
	require.NoError(t, err)
	require.Empty(t, raw)
	rows, err = first.read(ctx, code, func(context.Context) ([]model.Dict, error) {
		return nil, errors.New("expected cache hit")
	})
	require.NoError(t, err)
	require.Equal(t, "current", rows[0].DictValue)
}

// TestDictCacheCoalescesColdReads 验证同时读取同一组只执行一次快照加载。
func TestDictCacheCoalescesColdReads(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	redis := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
	groupCache := newDictGroupCache(redis)
	var loads atomic.Int64
	release, start := make(chan struct{}), make(chan struct{})
	results := make(chan error, 8)
	for range cap(results) {
		go func() {
			<-start
			rows, err := groupCache.read(t.Context(), "cold_group", func(loadCtx context.Context) ([]model.Dict, error) {
				loads.Add(1)
				select {
				case <-release:
					return []model.Dict{{DictValue: "current"}}, nil
				case <-loadCtx.Done():
					return nil, loadCtx.Err()
				}
			})
			if err == nil && (len(rows) != 1 || rows[0].DictValue != "current") {
				err = errors.New("incorrect snapshot")
			}
			results <- err
		}()
	}
	close(start)
	require.Eventually(t, func() bool { return loads.Load() >= 1 }, 2*time.Second, time.Millisecond)
	close(release)
	for range cap(results) {
		require.NoError(t, <-results)
	}
	require.EqualValues(t, 1, loads.Load())
}
