// Package servicefulfillment 实现商城本地交付及内网业务履约适配。
package servicefulfillment

import (
	"context"
	"fmt"
	"slices"
	"strings"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var fulfillmentSettingsLogger = logger.Component("commerce.servicefulfillment.settings")

// SettingsReader 读取交付方销售所需的租户受管设置。
type SettingsReader interface {
	// GetBool 以受信用户上下文读取指定设置。
	GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error)
}

// Provider 是经部署注册的统一履约客户端。
type Provider struct {
	// Config 定义稳定路由和租户授权。
	Config config.FulfillmentProvider
	// Client 负责鉴权透传和契约校验。
	Client *fulfillment.Client
	// Settings 提供已接入运行时控制的交付方销售状态。
	Settings SettingsReader
}

// Providers 按不可变的部署注册标识解析交付方。
type Providers map[string]Provider

// DialProviders 启动时创建交付方连接，关闭时由商城统一释放资源。
// 所有履约交付方统一使用 Hydra OAuth2 机器 JWT 鉴权，不再区分交付方代码或回退静态凭证。
func DialProviders(configs map[string]config.FulfillmentProvider) (Providers, []*grpc.ClientConn, error) {
	providers := make(Providers, len(configs))
	connections := make([]*grpc.ClientConn, 0, len(configs))
	for code, provider := range configs {
		client, conn, err := fulfillment.DialOAuth(provider.RPC, provider.TenantIDs)
		if err != nil {
			return nil, connections, fmt.Errorf("commerce fulfillment: %w", err)
		}
		connections = append(connections, conn)
		providers[code] = Provider{Config: provider, Client: client}
	}
	return providers, connections, nil
}

func (p Providers) resolve(ctx context.Context, code string) (Provider, error) {
	entry, ok := p[code]
	if !ok || !slices.Contains(entry.Config.TenantIDs, tenant.FromTenant(ctx)) {
		return Provider{}, domain.Fail(xerr.CommerceNotFound)
	}
	if entry.Client == nil {
		return Provider{}, domain.Fail(xerr.CommerceUnavailable)
	}
	return entry, nil
}

// RequireSales 权威核验交易或上架所需的销售状态。
func (p Providers) RequireSales(ctx context.Context, code string) error {
	enabled, err := p.salesEnabled(ctx, code, settings.ReadAuthoritative)
	if err != nil {
		return err
	}
	if !enabled {
		return domain.Fail(xerr.CommerceNotSaleable)
	}
	return nil
}

func (p Providers) salesEnabled(ctx context.Context, code string, mode settings.ReadMode) (bool, error) {
	entry, ok := p[code]
	if !ok || !slices.Contains(entry.Config.TenantIDs, tenant.FromTenant(ctx)) {
		return false, nil
	}
	if entry.Client == nil {
		return false, domain.Fail(xerr.CommerceUnavailable)
	}
	if code != config.VPNProviderCode {
		return entry.Config.SalesEnabled, nil
	}
	if entry.Settings == nil {
		fulfillmentSettingsLogger.Error(ctx, "VPN 销售开关读取器未配置",
			logger.Event("commerce.settings.vpn_sales.reader_missing"),
			logger.String(logger.FieldTenantID, tenant.FromTenant(ctx)),
		)
		return false, domain.Fail(xerr.CommerceUnavailable)
	}
	res, err := entry.Settings.GetBool(ctx, cv1.FulfillmentVPNSalesEnabled, mode)
	if err != nil {
		fulfillmentSettingsLogger.Error(ctx, "读取商城运行时受管设置失败",
			logger.Event("commerce.settings.read_failed"),
			logger.String("setting_key", cv1.FulfillmentVPNSalesEnabled.Key),
			logger.String(logger.FieldTenantID, tenant.FromTenant(ctx)),
			logger.Err(err),
		)
		return false, domain.Fail(xerr.CommerceUnavailable)
	}
	return res.Value, nil
}

// List 返回当前授权租户可选的交付方，隐藏目标与凭证。
func (p Providers) List(ctx context.Context) *cv1.FulfillmentProviders {
	out := &cv1.FulfillmentProviders{}
	for code, entry := range p {
		if slices.Contains(entry.Config.TenantIDs, tenant.FromTenant(ctx)) {
			enabled, _ := p.salesEnabled(ctx, code, settings.ReadCached)
			out.Records = append(out.Records, &cv1.FulfillmentProvider{Code: code, Name: entry.Config.Name, SalesEnabled: enabled})
		}
	}
	slices.SortFunc(out.Records, func(a, b *cv1.FulfillmentProvider) int { return strings.Compare(a.Code, b.Code) })
	return out
}

// ListVersions 核验分页和交付方返回的安全展示值。
func (p Providers) ListVersions(ctx context.Context, req *cv1.FulfillmentVersionsRequest) (*v1.ListEntitlementVersionsResponse, error) {
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	entry, err := p.resolve(ctx, req.GetProviderCode())
	if err != nil {
		return nil, err
	}
	out, err := entry.Client.ListEntitlementVersions(ctx, current, size)
	if err != nil {
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
	return out, nil
}

// VerifyVersion 在写事务外校验一个明确的已发布权益版本。
func (p Providers) VerifyVersion(ctx context.Context, code, id string) (*v1.EntitlementVersion, error) {
	return p.verifyVersion(ctx, code, id, false)
}

// PreviewVPNPurchase 通过专用履约客户端查询登录买家的 VPN 套餐资格。
func (p Providers) PreviewVPNPurchase(ctx context.Context, buyerID, productID, versionID string, quantity int32) (*v1.PurchasePreview, error) {
	if quantity != 1 {
		return nil, domain.Invalid()
	}
	entry, err := p.resolve(ctx, config.VPNProviderCode)
	if err != nil {
		return nil, err
	}
	out, err := entry.Client.PreviewPurchase(ctx, &v1.PreviewPurchaseRequest{
		BuyerId: buyerID, ProductId: productID, VersionId: versionID, Quantity: quantity,
	})
	if err != nil {
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
	return out, nil
}

// PreviewVPNPurchaseBatch 批量查询登录买家对多个 VPN (product_id, version_id) 的购买资格，自动按 100 项分批。
func (p Providers) PreviewVPNPurchaseBatch(ctx context.Context, buyerID string, items []*v1.PreviewPurchaseBatchItem) ([]*v1.PreviewPurchaseBatchResult, error) {
	if len(items) == 0 {
		return nil, nil
	}
	entry, err := p.resolve(ctx, config.VPNProviderCode)
	if err != nil {
		return nil, err
	}
	results := make([]*v1.PreviewPurchaseBatchResult, 0, len(items))
	for start := 0; start < len(items); start += 100 {
		end := min(start+100, len(items))
		out, err := entry.Client.PreviewPurchaseBatch(ctx, &v1.PreviewPurchaseBatchRequest{
			BuyerId: buyerID,
			Items:   items[start:end],
		})
		if err != nil {
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
		results = append(results, out.GetResults()...)
	}
	return results, nil
}

// CancelVPNFulfillment 请求 VPN 交付方按履约标识取消未生效续期、预约降级或可撤销订单。
func (p Providers) CancelVPNFulfillment(ctx context.Context, fulfillmentID, orderID, buyerID, reason string) (*v1.CancelFulfillmentResult, error) {
	entry, err := p.resolve(ctx, config.VPNProviderCode)
	if err != nil {
		return nil, err
	}
	out, err := entry.Client.CancelFulfillment(ctx, &v1.CancelFulfillmentRequest{
		FulfillmentId: fulfillmentID,
		OrderId:       orderID,
		BuyerId:       buyerID,
		Reason:        reason,
	})
	switch status.Code(err) {
	case codes.OK:
		return out, nil
	case codes.NotFound:
		return nil, domain.Fail(xerr.CommerceNotFound)
	case codes.InvalidArgument:
		return nil, domain.Invalid()
	default:
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
}

// GetBuyerVPNFulfillmentActions 批量查询买家 VPN 履约记录的当前生命周期类型与可取消状态。
func (p Providers) GetBuyerVPNFulfillmentActions(ctx context.Context, buyerID string, fulfillmentIDs []string) (*v1.GetBuyerFulfillmentActionsResponse, error) {
	if len(fulfillmentIDs) == 0 {
		return &v1.GetBuyerFulfillmentActionsResponse{}, nil
	}
	entry, err := p.resolve(ctx, config.VPNProviderCode)
	if err != nil {
		return nil, err
	}
	combined := &v1.GetBuyerFulfillmentActionsResponse{}
	for start := 0; start < len(fulfillmentIDs); start += 100 {
		end := min(start+100, len(fulfillmentIDs))
		out, err := entry.Client.GetBuyerFulfillmentActions(ctx, &v1.GetBuyerFulfillmentActionsRequest{
			BuyerId:        buyerID,
			FulfillmentIds: fulfillmentIDs[start:end],
		})
		if err != nil {
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
		combined.Actions = append(combined.Actions, out.GetActions()...)
	}
	return combined, nil
}

// VerifyDraftVersion 校验草稿绑定所需的版本归属及面板资格。
func (p Providers) VerifyDraftVersion(ctx context.Context, code, id string) (*v1.EntitlementVersion, error) {
	return p.verifyVersion(ctx, code, id, code == config.VPNProviderCode)
}

func (p Providers) verifyVersion(ctx context.Context, code, id string, draft bool) (*v1.EntitlementVersion, error) {
	if err := fulfillment.ValidateVersionRef(id); err != nil {
		return nil, domain.Invalid()
	}
	entry, err := p.resolve(ctx, code)
	if err != nil {
		return nil, err
	}
	lookup := entry.Client.GetEntitlementVersion
	if draft {
		lookup = entry.Client.GetDraftEntitlementVersion
	}
	out, err := lookup(ctx, id)
	switch status.Code(err) {
	case codes.NotFound, codes.FailedPrecondition:
		return nil, domain.Fail(xerr.CommerceNotSaleable)
	case codes.OK:
		return out, nil
	default:
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
}
