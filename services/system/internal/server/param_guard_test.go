// Package server 验证通用参数保留前缀防护及受管配置原子持久化和事务回滚语义。
package server

import (
	"errors"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func TestLegacyParamProtectionAgainstManagedKeys(t *testing.T) {
	s, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Param{}, &model.SettingAudit{}))

	ctx1 := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 7, DeptID: 12})
	ctx2 := jwt.WithClaims(tenant.WithTenant(t.Context(), "100002"), &jwt.BladeClaims{TenantID: "100002", UserID: 8, DeptID: 13})

	// 1. 普通参数 CRUD 正常
	normalResp, err := s.SaveParam(ctx1, &systemv1.SaveParamRequest{
		ParamName:  "站点标题",
		ParamKey:   "site.title",
		ParamValue: "Saber",
		Remark:     "普通参数",
	})
	require.NoError(t, err)
	require.Greater(t, normalResp.Id, int64(0))

	// 2. 阻止以大小写/空白变体新增保留键
	for _, reservedKey := range []string{
		"settings.vpn.subscription.operator_grant_enabled",
		"SETTINGS.vpn.subscription.operator_grant_enabled",
		"  \tSettings.demo.flag ",
		"\nsettings.x",
	} {
		_, err = s.SaveParam(ctx1, &systemv1.SaveParamRequest{
			ParamName:  "绕过尝试",
			ParamKey:   reservedKey,
			ParamValue: "false",
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err), "key=%q", reservedKey)
	}

	// 3. 阻止把已有普通参数改名为保留键
	_, err = s.SaveParam(ctx1, &systemv1.SaveParamRequest{
		Id:         normalResp.Id,
		ParamName:  "尝试改名",
		ParamKey:   " \tSETTINGS.hijack ",
		ParamValue: "false",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 阻止跨租户修改普通参数
	_, err = s.SaveParam(ctx2, &systemv1.SaveParamRequest{
		Id:         normalResp.Id,
		ParamName:  "跨租户篡改",
		ParamKey:   "site.title",
		ParamValue: "hacked",
	})
	require.Equal(t, codes.NotFound, status.Code(err))

	// 5. 通过受管存储写入一条受管参数
	store := newGormManagedSettingStore(db)
	written, err := store.Update(ctx1, "100001", settingsActor{UserID: 7, DeptID: 12, Account: "admin"}, vpnv1.OperatorGrantEnabled, false, 0)
	require.NoError(t, err)
	require.True(t, written.Changed)
	require.Equal(t, int64(1), written.Record.Version)

	var managed model.Param
	require.NoError(t, db.WithContext(ctx1).Where("param_key = ?", vpnv1.OperatorGrantEnabled.StorageKey()).Take(&managed).Error)

	// 6. ListParams 过滤受管键，普通参数照常返回
	listed, err := s.ListParams(ctx1, &systemv1.ListParamsRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, int64(1), listed.Total)
	require.Len(t, listed.Records, 1)
	require.Equal(t, "site.title", listed.Records[0].ParamKey)

	listedFiltered, err := s.ListParams(ctx1, &systemv1.ListParamsRequest{Current: 1, Size: 20, ParamKey: "settings."})
	require.NoError(t, err)
	require.Equal(t, int64(0), listedFiltered.Total)
	require.Empty(t, listedFiltered.Records)

	// 7. 阻止通过旧 SaveParam 直接更新或改名受管键
	_, err = s.SaveParam(ctx1, &systemv1.SaveParamRequest{
		Id:         managed.ID.Int64(),
		ParamName:  "直接更新受管键",
		ParamKey:   vpnv1.OperatorGrantEnabled.StorageKey(),
		ParamValue: "true",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = s.SaveParam(ctx1, &systemv1.SaveParamRequest{
		Id:         managed.ID.Int64(),
		ParamName:  "尝试脱壳改名",
		ParamKey:   "normal.escaped",
		ParamValue: "true",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 8. DeleteParams：单独删受管 ID 或混传 [普通 ID, 受管 ID] 均整批拒绝，普通参数不被误删
	_, err = s.DeleteParams(ctx1, &systemv1.DeleteParamsRequest{Ids: []int64{managed.ID.Int64()}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = s.DeleteParams(ctx1, &systemv1.DeleteParamsRequest{Ids: []int64{normalResp.Id, managed.ID.Int64()}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 跨租户删除不影响租户 100001
	delCross, err := s.DeleteParams(ctx2, &systemv1.DeleteParamsRequest{Ids: []int64{normalResp.Id, managed.ID.Int64()}})
	require.NoError(t, err)
	require.Equal(t, int64(0), delCross.Affected)

	// 仅传普通 ID 可正常删除
	delOK, err := s.DeleteParams(ctx1, &systemv1.DeleteParamsRequest{Ids: []int64{normalResp.Id}})
	require.NoError(t, err)
	require.Equal(t, int64(1), delOK.Affected)

	// 确认受管参数依然完好无损
	readBack, err := store.Read(ctx1, "100001", vpnv1.OperatorGrantEnabled)
	require.NoError(t, err)
	require.False(t, readBack.Value)
	require.Equal(t, int64(1), readBack.Version)
}

func TestManagedSettingStore_VersionAuditAndRollback(t *testing.T) {
	_, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Param{}, &model.SettingAudit{}))

	store := newGormManagedSettingStore(db)
	ctx := tenant.WithTenant(t.Context(), "100001")

	// 1. 缺省读取
	defRes, err := store.Read(ctx, "100001", vpnv1.OperatorGrantEnabled)
	require.NoError(t, err)
	require.Equal(t, settings.SourceDefault, defRes.Source)
	require.True(t, defRes.Value)
	require.Equal(t, int64(0), defRes.Version)

	// 2. 期望版本不匹配（非 0 创建）失败
	_, err = store.Update(ctx, "100001", settingsActor{UserID: 7, DeptID: 10, Account: "op1"}, vpnv1.OperatorGrantEnabled, false, 1)
	bizCode, _, isBiz := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, isBiz)
	require.Equal(t, xerr.SettingsConflict, bizCode)

	// 3. 首次保存成功（v0 -> v1）
	res1, err := store.Update(ctx, "100001", settingsActor{UserID: 7, DeptID: 10, Account: "op1", TraceID: "tr-1"}, vpnv1.OperatorGrantEnabled, false, 0)
	require.NoError(t, err)
	require.True(t, res1.Changed)
	require.Equal(t, int64(1), res1.Record.Version)
	require.False(t, res1.Record.Value)

	// 4. 重复提交同值同版本不产生无效递增和假审计
	resSame, err := store.Update(ctx, "100001", settingsActor{UserID: 7, DeptID: 10, Account: "op1"}, vpnv1.OperatorGrantEnabled, false, 1)
	require.NoError(t, err)
	require.False(t, resSame.Changed)
	require.Equal(t, int64(1), resSame.Record.Version)

	// 5. 过期版本被拒绝
	_, err = store.Update(ctx, "100001", settingsActor{UserID: 8, DeptID: 11, Account: "op2"}, vpnv1.OperatorGrantEnabled, true, 0)
	bizCode, _, isBiz = xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, isBiz)
	require.Equal(t, xerr.SettingsConflict, bizCode)

	// 6. 审计写入失败时整事务回滚，不修改 blade_param 值和版本
	store.beforeAuditHook = func(*gorm.DB) error {
		return errors.New("simulated audit failure")
	}
	_, err = store.Update(ctx, "100001", settingsActor{UserID: 8, DeptID: 11, Account: "op2"}, vpnv1.OperatorGrantEnabled, true, 1)
	require.Error(t, err)
	store.beforeAuditHook = nil

	afterRollback, err := store.Read(ctx, "100001", vpnv1.OperatorGrantEnabled)
	require.NoError(t, err)
	require.False(t, afterRollback.Value)
	require.Equal(t, int64(1), afterRollback.Version)

	// 7. 正常更新（v1 -> v2）保留 create_user/create_dept 且刷新 update_user
	res2, err := store.Update(ctx, "100001", settingsActor{UserID: 9, DeptID: 20, Account: "op3", TraceID: "tr-2"}, vpnv1.OperatorGrantEnabled, true, 1)
	require.NoError(t, err)
	require.True(t, res2.Changed)
	require.Equal(t, int64(2), res2.Record.Version)

	var row model.Param
	require.NoError(t, db.WithContext(ctx).Where("param_key = ?", vpnv1.OperatorGrantEnabled.StorageKey()).Take(&row).Error)
	require.Equal(t, int64(7), row.CreateUser.Int64())
	require.Equal(t, int64(10), row.CreateDept.Int64())
	require.Equal(t, int64(9), row.UpdateUser.Int64())

	var audits []model.SettingAudit
	require.NoError(t, db.WithContext(ctx).Where("tenant_id = ? AND setting_key = ?", "100001", vpnv1.KeyOperatorGrantEnabled).Order("after_version asc").Find(&audits).Error)
	require.Len(t, audits, 2)
	require.Equal(t, "default", audits[0].BeforeSource)
	require.Equal(t, "true", audits[0].BeforeValue)
	require.Equal(t, "false", audits[0].AfterValue)
	require.Equal(t, int64(7), audits[0].OperatorUserID.Int64())
	require.Equal(t, "explicit", audits[1].BeforeSource)
	require.Equal(t, "false", audits[1].BeforeValue)
	require.Equal(t, "true", audits[1].AfterValue)
	require.Equal(t, int64(9), audits[1].OperatorUserID.Int64())

	// 确保 SystemServer 使用 svc.ServiceContext 编译期无未引用导入
	_ = svc.ServiceContext{}
}
