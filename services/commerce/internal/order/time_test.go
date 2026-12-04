// Package order 验证UTC半开查询区间的参数边界。
package order

import "testing"

// TestUTCTimeRange 验证Z和零偏移UTC等价，拒绝倒序、空窗口及非UTC。
func TestUTCTimeRange(t *testing.T) {
	if _, _, e := Times("2026-11-18T00:00:00Z", "2026-11-18T01:00:00+00:00"); e != nil {
		t.Fatal(e)
	}
	for _, p := range [][2]string{{"invalid", ""}, {"2026-11-18T01:00:00+08:00", ""}, {"2026-11-18T01:00:00Z", "2026-11-18T01:00:00Z"}, {"2026-11-18T02:00:00Z", "2026-11-18T01:00:00Z"}} {
		if _, _, e := Times(p[0], p[1]); e == nil {
			t.Fatal("invalid window accepted")
		}
	}
}
