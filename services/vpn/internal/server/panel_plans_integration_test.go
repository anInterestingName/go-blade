//go:build integration

package server

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/vpn/internal/config"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func bindingFixtureAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
	user := jwt.FromClaims(ctx)
	if req.GetTargetTenantId() == "inactive" || (user.UserID == 8 && req.GetPermission() == v1.PermissionPanelPlanEdit) {
		return nil, status.Error(codes.PermissionDenied, "fixture denied")
	}
	return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: user.UserID, DeptId: 88}, nil
}

func bindingFixtureServer(db *gorm.DB) *Server {
	s := New(inventoryAccess(bindingFixtureAccess), nil, db)
	s.panels = &panelRegistry{
		config: config.PanelStoreConfig{AllowedOrigins: []string{"https://hk.example.test", "https://east.example.test"}},
		keys:   panelKeyring{active: 1, keys: map[int][]byte{1: bytes.Repeat([]byte{3}, 32)}},
		lookup: func(_ context.Context, host string) ([]netip.Addr, error) {
			switch host {
			case "hk.example.test", "east.example.test":
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			default:
				return nil, errors.New("unexpected host lookup: " + host)
			}
		},
		cache: make(map[snowflake.ID]panelClientEntry),
	}
	return s
}

func bindingDDL(t *testing.T, db *gorm.DB) string {
	t.Helper()
	conn, err := db.DB()
	checkErr(t, err)
	var name, ddl string
	checkErr(t, conn.QueryRowContext(t.Context(), "SHOW CREATE TABLE blade_vpn_panel_plan").Scan(&name, &ddl))
	var grants int
	checkErr(t, conn.QueryRowContext(t.Context(), `SELECT count(*) FROM blade_menu m JOIN blade_role_menu r ON m.id=r.menu_id
		WHERE m.action IN ('vpn:panel:plan-view','vpn:panel:plan-edit') AND r.role_id=1123598816738675201`).Scan(&grants))
	if grants != 2 {
		t.Fatalf("套餐绑定权限数量 %d", grants)
	}
	return ddl
}

func bindingTestPlan(t *testing.T, ctx context.Context, s *Server, code, pool string) *v1.PlanView {
	t.Helper()
	draft, err := s.CreatePlan(ctx, &v1.CreatePlanRequest{
		Code: code, Terms: &v1.PlanTerms{Name: code, DurationDays: 30, QuotaBytes: 1000, PoolKey: pool},
	})
	checkErr(t, err)
	published, err := publishLegacyPlanFixture(s, ctx, &v1.PlanRevisionRequest{Id: draft.Id, Revision: draft.Revision})
	checkErr(t, err)
	return published
}

func assertProvisioningPanels(t *testing.T, ctx context.Context, s *Server, versionID, planID int64, keys ...string) {
	t.Helper()
	result, err := s.ListProvisioningPanels(ctx, &v1.ProvisioningPanelsRequest{PlanId: planID, VersionId: versionID})
	checkErr(t, err)
	if len(result.GetPanels()) != len(keys) {
		t.Fatalf("面板候选 %v，期望 %v", result.GetPanels(), keys)
	}
	for i, panel := range result.GetPanels() {
		if panel.GetKey() != keys[i] {
			t.Fatalf("面板候选 %v，期望 %v", result.GetPanels(), keys)
		}
	}
}
