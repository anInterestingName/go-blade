//go:build integration

// Package server 验证真实数据库的业务事务、并发竞争与故障恢复。
package server

import (
	"fmt"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
)

func exerciseConcurrentRedemption(t *testing.T, newServer func(*testing.T) *Server) {
	for _, tc := range []struct {
		name, points, remaining string
		cards, failure          int
		replay                  bool
	}{
		{name: "最后一张卡", points: "160", remaining: "150", cards: 1, failure: xerr.CommerceStockInsufficient},
		{name: "最后一笔积分", points: "10", remaining: "0", cards: 16, failure: xerr.CommercePointsInsufficient},
		{name: "同一请求重放", points: "10", remaining: "0", cards: 1, replay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newServer(t)
			_, _, sku := seed(t, s, "CARD", tc.cards)
			fund(t, s, 8, tc.points, "concurrent_fund01")
			base := redeemRequest(t, s, sku, "concurrent_key01")
			var wg sync.WaitGroup
			var mu sync.Mutex
			successes := []string{}
			var failures []error
			start := make(chan struct{})
			for j := 0; j < 16; j++ {
				wg.Add(1)
				go func(j int) {
					defer wg.Done()
					<-start
					r := cloneRedeem(base)
					if !tc.replay {
						r.RequestId = fmt.Sprintf("concurrent_%05d", j)
					}
					o, e := s.Redeem(actor(8), r)
					mu.Lock()
					defer mu.Unlock()
					if e == nil {
						successes = append(successes, o.Order.Id)
					} else {
						failures = append(failures, e)
					}
				}(j)
			}
			close(start)
			wg.Wait()
			if tc.replay {
				if len(successes) != 16 {
					t.Fatalf("replay successes=%d failures=%v", len(successes), failures)
				}
				for _, id := range successes {
					if id != successes[0] {
						t.Fatal("multiple replay orders")
					}
				}
			} else {
				if len(successes) != 1 {
					t.Fatalf("competition successes=%d failures=%v", len(successes), failures)
				}
				for _, err := range failures {
					wantCode(t, err, tc.failure)
				}
			}
			a, e := s.GetMyAsset(actor(8), &v1.Empty{})
			must(t, e)
			if a.Available != tc.remaining || a.LockVersion != "2" {
				t.Fatal("negative or duplicate debit")
			}
			rows, e := s.ListMyOrders(actor(8), &v1.OrderListRequest{})
			must(t, e)
			if rows.Total != 1 {
				t.Fatal("duplicate orders")
			}
		})
	}
}

// TestMySQLCommerceCConcurrentManualAndReverse 验证并发开户、扣减及整笔冲正最多一次。
func exerciseConcurrentLedger(t *testing.T, s *Server) {
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for j := 0; j < 16; j++ {
		wg.Add(1)
		go func(j int) {
			defer wg.Done()
			_, e := s.AdjustPoints(actor(7), &v1.AdjustPointsRequest{OwnerId: "8", AssetType: "POINTS", Delta: "10", Reason: "synthetic concurrent", RequestId: fmt.Sprintf("manual_credit_%03d", j)})
			errs <- e
		}(j)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		must(t, e)
	}
	a, e := s.GetMyAsset(actor(8), &v1.Empty{})
	must(t, e)
	if a.Available != "160" {
		t.Fatal("lost concurrent credit")
	}
	entry := fund(t, s, 8, "-150", "manual_large_debit")
	successes := make(chan bool, 16)
	for j := 0; j < 16; j++ {
		wg.Add(1)
		go func(j int) {
			defer wg.Done()
			_, e := s.ReverseEntry(actor(7), &v1.ReverseEntryRequest{EntryId: entry.Id, Reason: "concurrent reversal", RequestId: fmt.Sprintf("reverse_entry_%03d", j)})
			successes <- e == nil
		}(j)
	}
	wg.Wait()
	close(successes)
	n := 0
	for ok := range successes {
		if ok {
			n++
		}
	}
	if n != 1 {
		t.Fatal("reversal duplicated")
	}
	a, e = s.GetMyAsset(actor(8), &v1.Empty{})
	must(t, e)
	if a.Available != "160" {
		t.Fatal("reversal balance")
	}
}

func exerciseHistoricalLedger(t *testing.T, s *Server) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	credit := fund(t, s, 8, "9223372036854775807", "historical_credit")
	debit := fund(t, s, 8, "-9007199254740993", "historical_debit1")
	must(t, s.db.Exec("UPDATE blade_commerce_asset_account SET create_time = ? WHERE tenant_id = ? AND id = ?", now.Add(-3*time.Hour), "shop", credit.AccountId).Error)
	must(t, s.db.Exec("UPDATE blade_commerce_asset_entry SET create_time = ? WHERE tenant_id = ? AND id = ?", now.Add(-2*time.Hour), "shop", credit.Id).Error)
	must(t, s.db.Exec("UPDATE blade_commerce_asset_entry SET create_time = ? WHERE tenant_id = ? AND id = ?", now.Add(-time.Hour), "shop", debit.Id).Error)
	result, err := s.Reconcile(actor(7), &v1.ReconcileRequest{
		AccountId: credit.AccountId,
		FromTime:  now.Add(-3 * time.Hour).Format(time.RFC3339Nano),
		ToTime:    now.Add(-90 * time.Minute).Format(time.RFC3339Nano),
	})
	must(t, err)
	if len(result.Records) != 0 || result.Truncated || result.ScannedRoots != 1 {
		t.Fatalf("historical reconciliation returned a difference: %v", result)
	}
}

func exerciseReadOnlySnapshot(t *testing.T, s *Server) {
	_, _, sku := seed(t, s, "CARD", 0)
	rows := make([]string, 5000)
	for j := range rows {
		rows[j] = fmt.Sprintf("synthetic-max-batch-%05d", j)
	}
	pre, e := s.PreviewCards(actor(7), &v1.PreviewCardsRequest{SkuId: sku, Contents: rows, SourceName: "synthetic max batch"})
	must(t, e)
	if !pre.Valid {
		t.Fatal("max batch preview")
	}
	batch, e := s.ImportCards(actor(7), &v1.ImportCardsRequest{SkuId: sku, Contents: rows, SourceName: "synthetic max batch", PreviewDigest: pre.PreviewDigest, RequestId: "max_batch_import1"})
	must(t, e)
	if batch.CardCount != 5000 {
		t.Fatal("max batch size")
	}
	fund(t, s, 8, "1000", "snapshot_fund_001")
	request := redeemRequest(t, s, sku, "snapshot_order_01")
	done := make(chan error, 1)
	go func() {
		for j := 0; j < 20; j++ {
			r := cloneRedeem(request)
			r.RequestId = fmt.Sprintf("snapshot_order_%03d", j)
			if _, e := s.Redeem(actor(8), r); e != nil {
				done <- e
				return
			}
		}
		done <- nil
	}()
	for j := 0; j < 8; j++ {
		out, e := s.Reconcile(actor(7), &v1.ReconcileRequest{FromTime: time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), ToTime: time.Now().UTC().Add(100 * time.Millisecond).Format(time.RFC3339Nano)})
		must(t, e)
		if len(out.Records) > 0 || out.Truncated {
			t.Fatal("concurrent false finding")
		}
	}
	must(t, <-done)
}
