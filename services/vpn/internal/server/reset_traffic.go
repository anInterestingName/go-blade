package server

import (
	"context"
	"time"

	"github.com/go-blade/services/vpn/internal/marzban"
)

const (
	resetNone    int16 = 0
	resetPending int16 = 1
	resetDone    int16 = 2
)

// prepareResetFields 根据远端用量与历史累计用量计算两阶段重置状态和基线偏移。
func prepareResetFields(snapshot marzban.AccountSnapshot) (int16, int64, bool) {
	if snapshot.UsedBytes == nil || snapshot.LifetimeUsedBytes == nil ||
		*snapshot.UsedBytes < 0 || *snapshot.LifetimeUsedBytes < *snapshot.UsedBytes {
		return resetNone, 0, false
	}
	if *snapshot.UsedBytes == 0 {
		return resetDone, *snapshot.LifetimeUsedBytes, true
	}
	return resetPending, *snapshot.LifetimeUsedBytes - *snapshot.UsedBytes, true
}

// isResetApplied 通过 lifetime_used_traffic - used_traffic 判断远端 /reset 是否已生效。
func isResetApplied(snapshot marzban.AccountSnapshot, preOffset int64) (bool, error) {
	if snapshot.UsedBytes == nil || snapshot.LifetimeUsedBytes == nil ||
		*snapshot.UsedBytes < 0 || *snapshot.LifetimeUsedBytes < *snapshot.UsedBytes {
		return false, marzban.ErrResponse
	}
	curOffset := *snapshot.LifetimeUsedBytes - *snapshot.UsedBytes
	return curOffset > preOffset, nil
}

// executeResetTraffic 执行或回查两阶段幂等流量重置；若远端已重置，严禁重复调用 /reset。
func (s *Server) executeResetTraffic(
	ctx context.Context,
	row *subscription,
	panel Panel,
	writer AccountWriter,
	account accountBinding,
	snapOpt *marzban.AccountSnapshot,
) (*marzban.AccountSnapshot, error) {
	if row.ResetState != resetPending {
		return snapOpt, nil
	}
	if snapOpt == nil {
		snap, err := panel.Account(ctx, account.Username)
		if err != nil {
			return nil, err
		}
		if snap.Username != account.Username || snap.CreatedAt != account.RemoteCreatedAt {
			return nil, marzban.ErrNotFound
		}
		snapOpt = &snap
	}
	applied, err := isResetApplied(*snapOpt, row.ResetPreOffset)
	if err != nil {
		return nil, err
	}
	if !applied {
		resetSnap, resetErr := writer.ResetAccountUsage(ctx, account.Username, account.RemoteCreatedAt)
		if resetErr != nil {
			return nil, resetErr
		}
		snapOpt = &resetSnap
	}
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	res := subscriptionRows(save, s.db).Where("id = ? AND lease_token = ? AND reset_state = ?", row.ID, row.LeaseToken, resetPending).
		Updates(map[string]any{"reset_state": resetDone, "update_user": 0, "update_time": time.Now().UTC()})
	if res.Error != nil {
		return nil, res.Error
	}
	if res.RowsAffected != 1 {
		return nil, marzban.ErrUnavailable
	}
	row.ResetState = resetDone
	s.invalidateSubLinksForAccount(save, row.TenantID, account.PanelKey, account.ID)
	return snapOpt, nil
}
