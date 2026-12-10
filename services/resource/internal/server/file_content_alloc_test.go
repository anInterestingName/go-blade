//go:build !race

package server

import (
	"bytes"
	"math"
	"testing"

	"github.com/go-blade/pkg/oss"
	"github.com/stretchr/testify/require"
)

// TestReadBoundedWithHint_ExactSizeHintAllocs 在非 -race 模式下验证已知 sizeHint 仅发生单次目标切片分配。
func TestReadBoundedWithHint_ExactSizeHintAllocs(t *testing.T) {
	payload := bytes.Repeat([]byte("A"), 256*1024)
	r := bytes.NewReader(payload)
	minAllocs := math.MaxFloat64
	for range 3 {
		allocs := testing.AllocsPerRun(10, func() {
			r.Reset(payload)
			got, err := readBoundedWithHint(r, oss.DefaultMaxFileSize, int64(len(payload)), false)
			if err != nil || len(got) != len(payload) || cap(got) != len(payload) {
				t.Fatalf("unexpected read result: len=%d cap=%d err=%v", len(got), cap(got), err)
			}
		})
		if allocs < minAllocs {
			minAllocs = allocs
		}
	}
	require.LessOrEqual(t, minAllocs, float64(2), "expected single buffer allocation for exact sizeHint, got min %.1f allocs", minAllocs)
}
