package snowflake

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseStrictID(t *testing.T) {
	validCases := []struct {
		raw  string
		want ID
	}{
		{"1", ID(1)},
		{"1782390182301", ID(1782390182301)},
		{"9223372036854775807", ID(9223372036854775807)},
	}
	for _, tc := range validCases {
		got, err := ParseStrictID(tc.raw)
		require.NoError(t, err, tc.raw)
		require.Equal(t, tc.want, got)
	}

	invalidCases := []string{
		"",
		" ",
		"0",
		"-1",
		"01",
		"00123",
		"+123",
		" 123",
		"123 ",
		"abc",
		"12.3",
		"9223372036854775808", // int64 overflow
	}
	for _, raw := range invalidCases {
		got, err := ParseStrictID(raw)
		require.ErrorIs(t, err, ErrInvalidID, "raw=%q", raw)
		require.Zero(t, got)
	}
}

func TestParseIDList(t *testing.T) {
	// 空串与纯空白返回空列表不报错
	ids, err := ParseIDList("")
	require.NoError(t, err)
	require.Empty(t, ids)

	ids, err = ParseIDList("   ")
	require.NoError(t, err)
	require.Empty(t, ids)

	// 默认严格模式：裁剪逗号两侧空白，拒绝前导零/空分段/负数/溢出
	ids, err = ParseIDList("101, 202 , 101")
	require.NoError(t, err)
	require.Equal(t, []ID{101, 202, 101}, ids)
	require.Equal(t, []int64{101, 202, 101}, IDsToInt64(ids))

	for _, bad := range []string{"101,,202", "101,0202", "101,-1", "101,0", "101,abc", "101,9223372036854775808", ","} {
		_, err = ParseIDList(bad)
		require.ErrorIs(t, err, ErrInvalidID, "bad=%q", bad)
	}

	// WithDedup 保持首次出现顺序去重
	ids, err = ParseIDList("20, 10, 20, 30, 10", WithDedup())
	require.NoError(t, err)
	require.Equal(t, []ID{20, 10, 30}, ids)

	// WithSkipEmpty 跳过空白分段，但仍拒绝非空非法项
	ids, err = ParseIDList(" 1, , 2, 1 , ", WithSkipEmpty(), WithDedup())
	require.NoError(t, err)
	require.Equal(t, []ID{1, 2}, ids)
	_, err = ParseIDList("1,,02", WithSkipEmpty())
	require.ErrorIs(t, err, ErrInvalidID)

	// WithSkipInvalid 跳过空白及非法段
	ids, err = ParseIDList("10, 010, , -5, abc, 20, 10", WithSkipInvalid(), WithDedup())
	require.NoError(t, err)
	require.Equal(t, []ID{10, 20}, ids)
}
