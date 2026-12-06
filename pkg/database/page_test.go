package database

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizePage(t *testing.T) {
	c, s := NormalizePage(0, 0, 20, 100)
	require.Equal(t, int64(1), c)
	require.Equal(t, int64(20), s)

	c, s = NormalizePage(-5, -1, 10, 500)
	require.Equal(t, int64(1), c)
	require.Equal(t, int64(10), s)

	c, s = NormalizePage(3, 999, 10, 500)
	require.Equal(t, int64(3), c)
	require.Equal(t, int64(500), s)

	// maxSize <= 0 表示不设上限
	c, s = NormalizePage(2, 1200, 10, 0)
	require.Equal(t, int64(2), c)
	require.Equal(t, int64(1200), s)

	// defaultSize 异常时安全兜底
	c, s = NormalizePage(1, 0, 0, 50)
	require.Equal(t, int64(1), c)
	require.Equal(t, int64(10), s)
}

func TestValidatePage(t *testing.T) {
	c, s, err := ValidatePage(2, 20, 100)
	require.NoError(t, err)
	require.Equal(t, int64(2), c)
	require.Equal(t, int64(20), s)

	for _, tc := range [][3]int64{
		{0, 20, 100},
		{-1, 20, 100},
		{1, 0, 100},
		{1, -10, 100},
		{1, 101, 100},
	} {
		_, _, err = ValidatePage(tc[0], tc[1], tc[2])
		require.ErrorIs(t, err, ErrInvalidPage, "case=%v", tc)
	}

	// ValidatePageWithDefault 对 0 应用默认值，但对负数和超限仍严格拒绝
	c, s, err = ValidatePageWithDefault(0, 0, 20, 100)
	require.NoError(t, err)
	require.Equal(t, int64(1), c)
	require.Equal(t, int64(20), s)

	for _, tc := range [][4]int64{
		{-1, 10, 20, 100},
		{1, -1, 20, 100},
		{1, 101, 20, 100},
	} {
		_, _, err = ValidatePageWithDefault(tc[0], tc[1], tc[2], tc[3])
		require.ErrorIs(t, err, ErrInvalidPage, "case=%v", tc)
	}
}
