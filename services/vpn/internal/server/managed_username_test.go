package server

import (
	"context"
	"database/sql/driver"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type stubBusinessAccess func(context.Context, *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error)

func (f stubBusinessAccess) ResolveBusinessAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	return f(ctx, req)
}

func TestManagedUsernameFormat(t *testing.T) {
	require.Equal(t, "staratlas-1", managedUsername(snowflake.ID(1)))
	require.Equal(t, "staratlas-1y2p0ij32e8e7", managedUsername(snowflake.ID(math.MaxInt64)))

	ids := []snowflake.ID{
		snowflake.ID(1),
		snowflake.ID(2132645516728139776),
		snowflake.ID(math.MaxInt64),
		snowflake.NextID(),
	}
	for _, id := range ids {
		uname := managedUsername(id)
		require.True(t, strings.HasPrefix(uname, "staratlas-"), "username=%s", uname)
		require.LessOrEqual(t, len(uname), 23, "username=%s", uname)
		require.LessOrEqual(t, len(uname), 32, "username=%s", uname)
		require.Equal(t, strings.ToLower(uname), uname, "must stay lowercase for blade_ci_ai: %s", uname)
		require.True(t, marzban.ValidUsername(uname), "must satisfy marzban.ValidUsername: %s", uname)

		decoded, err := strconv.ParseInt(strings.TrimPrefix(uname, "staratlas-"), 36, 64)
		require.NoError(t, err)
		require.Equal(t, id.Int64(), decoded)

		require.True(t, managedUsernamePattern.MatchString(uname))
		require.True(t, managedUsernamePattern.MatchString(strings.ToUpper(uname)))
	}

	for _, match := range []string{
		"staratlas-1",
		"staratlas-2k9f8x1m7q3a",
		"STARATLAS-1Y2P0IJ32E8E7",
		"bladevpn_1",
		"bladevpn_2132645516728139776",
		"BLADEVPN_123",
	} {
		require.True(t, managedUsernamePattern.MatchString(match), "expected match for %s", match)
	}

	for _, nonMatch := range []string{
		"alice",
		"new_hk",
		"staratlas-",
		"staratlas-user_name",
		"staratlas-12345678901234", // 14 位超出 int64 base36 上限
		"bladevpn_abc",
		"bladevpn_12345678901234567890", // 20 位
	} {
		require.False(t, managedUsernamePattern.MatchString(nonMatch), "unexpected match for %s", nonMatch)
	}
}

func TestSubscriptionUsernameAndLegacyFallback(t *testing.T) {
	subID := snowflake.ID(2132645516728139776)
	row := subscription{
		ID:              subID,
		PanelKey:        panelKey,
		Protocol:        "vless",
		CreationMarker:  "blade-sub:marker",
		RemoteCreatedAt: "2026-12-01T00:00:00Z",
		QuotaBytes:      1024,
		ExpiresAt:       1800000000,
		TenantID:        "shop",
		OwnerUserID:     22,
		Status:          subscriptionConfirming,
	}
	require.Equal(t, managedUsername(subID), row.username())
	require.Equal(t, legacyManagedUsername(subID), row.legacyUsername())

	t.Run("命中新格式仅查询一次", func(t *testing.T) {
		var seen []string
		writer := stubWorkerWriter{
			findFn: func(_ context.Context, username, marker, protocol string, _ marzban.AccountChange) (marzban.AccountSnapshot, error) {
				seen = append(seen, username)
				return marzban.AccountSnapshot{Username: username, CreatedAt: row.RemoteCreatedAt}, nil
			},
		}
		gotName, snap, err := findSubscriptionCreatedAccount(t.Context(), writer, row, marzban.AccountChange{QuotaBytes: &row.QuotaBytes})
		require.NoError(t, err)
		require.Equal(t, row.username(), gotName)
		require.Equal(t, row.username(), snap.Username)
		require.Equal(t, []string{row.username()}, seen)
	})

	t.Run("新格式NotFound时回退查询旧格式", func(t *testing.T) {
		var seen []string
		writer := stubWorkerWriter{
			findFn: func(_ context.Context, username, _, _ string, _ marzban.AccountChange) (marzban.AccountSnapshot, error) {
				seen = append(seen, username)
				if username == row.username() {
					return marzban.AccountSnapshot{}, marzban.ErrNotFound
				}
				return marzban.AccountSnapshot{Username: username, CreatedAt: row.RemoteCreatedAt}, nil
			},
		}
		gotName, snap, err := findSubscriptionCreatedAccount(t.Context(), writer, row, marzban.AccountChange{QuotaBytes: &row.QuotaBytes})
		require.NoError(t, err)
		require.Equal(t, row.legacyUsername(), gotName)
		require.Equal(t, row.legacyUsername(), snap.Username)
		require.Equal(t, []string{row.username(), row.legacyUsername()}, seen)
	})

	t.Run("非NotFound错误直接返回不触发回退查询", func(t *testing.T) {
		for _, wantErr := range []error{marzban.ErrUnavailable, marzban.ErrWriteConflict, marzban.ErrResponse} {
			var seen []string
			writer := stubWorkerWriter{
				findFn: func(_ context.Context, username, _, _ string, _ marzban.AccountChange) (marzban.AccountSnapshot, error) {
					seen = append(seen, username)
					return marzban.AccountSnapshot{}, wantErr
				},
			}
			_, _, err := findSubscriptionCreatedAccount(t.Context(), writer, row, marzban.AccountChange{QuotaBytes: &row.QuotaBytes})
			require.ErrorIs(t, err, wantErr)
			require.Equal(t, []string{row.username()}, seen)
		}
	})

	t.Run("confirmSubscription按真实远端用户名写入绑定", func(t *testing.T) {
		runConfirmCase := func(t *testing.T, legacy bool) {
			t.Helper()
			wantUsername := row.username()
			if legacy {
				wantUsername = row.legacyUsername()
			}
			var insertedArgs []driver.NamedValue
			db := openVPNStubDB(t, &vpnStubSQLHandler{
				onExec: func(query string, args []driver.NamedValue) (driver.Result, error) {
					if strings.Contains(query, "blade_vpn_account") {
						insertedArgs = append([]driver.NamedValue(nil), args...)
					}
					return driver.RowsAffected(1), nil
				},
			})
			srv := New(nil, stubWorkerPanel{}, db)
			var changedUsername string
			mismatchExpiry := row.ExpiresAt - 60
			writer := stubWorkerWriter{
				findFn: func(_ context.Context, username, _, _ string, _ marzban.AccountChange) (marzban.AccountSnapshot, error) {
					if legacy && username == row.username() {
						return marzban.AccountSnapshot{}, marzban.ErrNotFound
					}
					return marzban.AccountSnapshot{
						Username:   username,
						CreatedAt:  row.RemoteCreatedAt,
						QuotaBytes: &row.QuotaBytes,
						ExpiresAt:  &mismatchExpiry,
					}, nil
				},
				changeFn: func(_ context.Context, username, _ string, _ marzban.AccountChange) (marzban.AccountSnapshot, error) {
					changedUsername = username
					return marzban.AccountSnapshot{
						Username:  username,
						CreatedAt: row.RemoteCreatedAt,
						ExpiresAt: &row.ExpiresAt,
					}, nil
				},
			}
			ctx := tenant.WithTenant(t.Context(), row.TenantID)
			require.NoError(t, srv.confirmSubscription(ctx, row, writer))
			require.Equal(t, wantUsername, changedUsername)

			var persisted bool
			for _, arg := range insertedArgs {
				if s, ok := arg.Value.(string); ok && s == wantUsername {
					persisted = true
					break
				}
			}
			require.True(t, persisted, "expected blade_vpn_account insert to contain username=%s, args=%v", wantUsername, insertedArgs)
		}

		t.Run("新订阅写入staratlas-base36", func(t *testing.T) {
			runConfirmCase(t, false)
		})
		t.Run("在途旧订阅回退写入bladevpn_id", func(t *testing.T) {
			runConfirmCase(t, true)
		})
	})
}

func TestSubmitAccountChangeCreateGeneratesManagedUsername(t *testing.T) {
	var insertedBindingArgs []driver.NamedValue
	db := openVPNStubDB(t, &vpnStubSQLHandler{
		onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
			if strings.Contains(strings.ToLower(query), "count(*)") {
				return &vpnStubRows{
					cols: []string{"count"},
					data: [][]driver.Value{{int64(0)}},
				}, nil
			}
			return &vpnStubRows{}, nil
		},
		onExec: func(query string, args []driver.NamedValue) (driver.Result, error) {
			if strings.Contains(query, "blade_vpn_account") && !strings.Contains(query, "blade_vpn_account_operation") {
				insertedBindingArgs = append([]driver.NamedValue(nil), args...)
			}
			return driver.RowsAffected(1), nil
		},
	})

	access := stubBusinessAccess(func(_ context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		return &systemv1.ResolveBusinessAccessResponse{
			Allowed:         true,
			UserId:          7,
			DeptId:          22,
			AllData:         true,
			TargetUserValid: req.GetTargetUserId() == 50,
			TargetDeptId:    34,
		}, nil
	})

	var createdUsername string
	used := int64(0)
	lifetime := int64(0)
	writer := stubWorkerWriter{
		createFn: func(_ context.Context, username, marker, protocol string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
			createdUsername = username
			require.Equal(t, "vless", protocol)
			require.True(t, strings.HasPrefix(marker, "blade-op:"))
			return marzban.AccountSnapshot{
				Username:          username,
				CreatedAt:         time.Now().UTC().Format(time.RFC3339Nano),
				Status:            "active",
				UsedBytes:         &used,
				LifetimeUsedBytes: &lifetime,
				QuotaBytes:        change.QuotaBytes,
				ExpiresAt:         change.ExpiresAt,
			}, nil
		},
	}

	srv := New(access, stubWorkerPanel{}, db)
	srv.EnableAccountManagement(writer, "vless")
	srv.SetRuntimeSettings(stubOperatorSettingReader{
		fn: func(_ context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
			if def.Key != v1.KeyAccountManualWriteEnabled || mode != settings.ReadAuthoritative {
				return settings.BoolResult{}, settings.ErrInvalidDefinition
			}
			return settings.BoolResult{Key: def.Key, Value: true, Source: settings.SourceExplicit, Version: 1}, nil
		},
	})

	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   7,
		DeptID:   22,
	})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, "100001", rpc.MetadataUserID, "7"))

	quota := int64(1024)
	zero := int64(0)
	op, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId:   "create-managed-username-req",
		Action:      "create",
		OwnerUserId: 50,
		QuotaBytes:  &quota,
		ExpiresAt:   &zero,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", op.GetState())

	wantUsername := managedUsername(snowflake.ID(op.GetAccountId()))
	require.Equal(t, wantUsername, createdUsername)
	require.True(t, strings.HasPrefix(createdUsername, "staratlas-"))
	require.True(t, marzban.ValidUsername(createdUsername))

	var persisted bool
	for _, arg := range insertedBindingArgs {
		if s, ok := arg.Value.(string); ok && s == wantUsername {
			persisted = true
			break
		}
	}
	require.True(t, persisted, "expected blade_vpn_account insert to contain username=%s, args=%v", wantUsername, insertedBindingArgs)
}
