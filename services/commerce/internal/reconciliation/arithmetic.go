// Package reconciliation 使用大整数核对损坏账本的历史净额，避免诊断逻辑自身溢出。
package reconciliation

import "math/big"

func historicalEqual(current int64, later string, expected int64) bool {
	net, ok := new(big.Int).SetString(later, 10)
	if !ok {
		return false
	}
	v := new(big.Int).Sub(big.NewInt(current), net)
	return v.Cmp(big.NewInt(expected)) == 0
}
