// Package fulfillment 提供通用内网履约客户端及交付方接入能力。
package fulfillment

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/snowflake"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// Processing 表示交付方已受理并正在处理。
	Processing = v1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING
	// Uncertain 表示交付方仍需核实副作用。
	Uncertain = v1.FulfillmentStatus_FULFILLMENT_STATUS_UNCERTAIN
	// Delivered 表示交付方已确认交付。
	Delivered = v1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED
	// NotDelivered 表示交付方已确认未产生交付副作用。
	NotDelivered = v1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED

	// CancelStatusCancelling 表示取消履约正在异步回退中。
	CancelStatusCancelling = v1.CancelStatus_CANCELLING
	// CancelStatusCancelled 表示取消履约已确认完成。
	CancelStatusCancelled = v1.CancelStatus_CANCELLED
	// CancelStatusRejected 表示取消履约被业务规则拒绝。
	CancelStatusRejected = v1.CancelStatus_REJECTED
)

var (
	referencePattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	failurePattern   = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)
)

// ParseID 解析规范十进制雪花标识；无效标识返回零。
func ParseID(raw string) int64 {
	id, err := snowflake.ParseStrictID(raw)
	if err != nil {
		return 0
	}
	return id.Int64()
}

// Page 应用履约目录的默认分页并核验取值。
func Page(current, size int32) (int32, int32, error) {
	if current == 0 {
		current = 1
	}
	if size == 0 {
		size = 20
	}
	if current < 1 || size < 1 || size > 100 {
		return 0, 0, status.Error(codes.InvalidArgument, "履约版本分页无效")
	}
	return current, size, nil
}

func checkSubmit(req *v1.SubmitFulfillmentRequest) error {
	if ParseID(req.GetFulfillmentId()) == 0 || ParseID(req.GetBuyerId()) == 0 || ParseID(req.GetOrderId()) == 0 ||
		!referencePattern.MatchString(req.GetVersionId()) || !validOptionalID(req.GetProductId()) {
		return status.Error(codes.InvalidArgument, "履约标识无效")
	}
	if terms := req.GetPurchaseTerms(); terms != nil && !validTerms(terms, req.GetProductId()) {
		return status.Error(codes.InvalidArgument, "购买约定无效")
	}
	return nil
}

func checkLookup(req *v1.GetFulfillmentRequest) error {
	if ParseID(req.GetFulfillmentId()) == 0 || ParseID(req.GetBuyerId()) == 0 {
		return status.Error(codes.InvalidArgument, "履约标识无效")
	}
	return nil
}

func checkPurchaseRequest(req *v1.PreviewPurchaseRequest) error {
	if ParseID(req.GetBuyerId()) == 0 || !validOptionalID(req.GetProductId()) || req.GetQuantity() < 1 || req.GetQuantity() > 100 {
		return status.Error(codes.InvalidArgument, "买家标识或购买数量无效")
	}
	return ValidateVersionRef(req.GetVersionId())
}

func checkPurchaseBatchRequest(req *v1.PreviewPurchaseBatchRequest) error {
	if ParseID(req.GetBuyerId()) == 0 || len(req.GetItems()) > 100 {
		return status.Error(codes.InvalidArgument, "买家标识或批量预检项数量无效")
	}
	for _, item := range req.GetItems() {
		if !validOptionalID(item.GetProductId()) || item.GetQuantity() < 1 || item.GetQuantity() > 100 {
			return status.Error(codes.InvalidArgument, "商品标识或购买数量无效")
		}
		if err := ValidateVersionRef(item.GetVersionId()); err != nil {
			return err
		}
	}
	return nil
}

func validOptionalID(id string) bool { return id == "" || ParseID(id) != 0 }

func validReservation(period *v1.Reservation) bool {
	return period.GetStartsAt() > 0 && period.GetExpiresAt() > period.GetStartsAt()
}

func validUpgradeTerms(u *v1.UpgradeTerms) bool {
	if u == nil || ParseID(u.GetSourceSubscriptionId()) == 0 {
		return false
	}
	if so := u.GetSourceOrderId(); so != "" && so != "0" && ParseID(so) == 0 {
		return false
	}
	return u.GetSourceTier() >= 0 && u.GetTargetTier() > u.GetSourceTier() &&
		u.GetSourceStartsAt() > 0 && u.GetSourceExpiresAt() > u.GetSourceStartsAt() &&
		u.GetSourceQuotaBytes() >= 0 && u.GetSourceUsedBytes() >= 0 && u.GetPreviewedAt() > 0
}

func validDowngradeTerms(d *v1.DowngradeTerms) bool {
	if d == nil || ParseID(d.GetSourceSubscriptionId()) == 0 {
		return false
	}
	return d.GetTargetTier() >= 0 && d.GetSourceTier() > d.GetTargetTier() &&
		d.GetStartsAt() > 0 && d.GetExpiresAt() > d.GetStartsAt()
}

func validTerms(terms *v1.PurchaseTerms, productID string) bool {
	period, direct := terms.GetPeriod(), terms.GetDirectRenewal()
	upgrade, downgrade := terms.GetUpgrade(), terms.GetDowngrade()
	switch terms.GetAction() {
	case "activate":
		return period == nil && direct == nil && upgrade == nil && downgrade == nil
	case "renew":
		if upgrade != nil || downgrade != nil {
			return false
		}
		if direct == nil {
			return validReservation(period)
		}
		return period == nil && ParseID(productID) != 0 && ParseID(direct.GetSubscriptionId()) != 0 &&
			direct.GetPreviousExpiresAt() > 0 && direct.GetExpiresAt() > direct.GetPreviousExpiresAt()
	case "upgrade":
		return period == nil && direct == nil && downgrade == nil && validUpgradeTerms(upgrade)
	case "downgrade":
		return period == nil && direct == nil && upgrade == nil && validDowngradeTerms(downgrade)
	default:
		return false
	}
}

func checkPurchasePreview(out *v1.PurchasePreview, req *v1.PreviewPurchaseRequest) (*v1.PurchasePreview, error) {
	if out.GetPendingDowngradeStartsAt() < 0 || !validOptionalID(out.GetPendingDowngradeOrderId()) {
		return nil, status.Error(codes.Unavailable, "购买预览无法核实")
	}
	for _, oid := range out.GetPendingRenewalOrderIds() {
		if ParseID(oid) == 0 {
			return nil, status.Error(codes.Unavailable, "购买预览无法核实")
		}
	}
	version := out.GetVersion()
	validDetails := false
	if version != nil && out.GetDurationDays() > 0 && out.GetQuotaBytes() >= 0 {
		_, err := checkVersion(version, req.GetVersionId())
		validDetails = err == nil
	}
	if out.GetTerms() == nil && failurePattern.MatchString(out.GetReason()) && out.GetCommittedUntil() >= 0 &&
		(version == nil && out.GetDurationDays() == 0 && out.GetQuotaBytes() == 0 || validDetails) {
		return out, nil
	}
	terms := out.GetTerms()
	if validTerms(terms, req.GetProductId()) && out.GetReason() == "" && validDetails {
		switch {
		case terms.GetDirectRenewal() != nil:
			direct := terms.GetDirectRenewal()
			if direct.GetPreviousExpiresAt() == out.GetCommittedUntil() &&
				direct.GetExpiresAt()-direct.GetPreviousExpiresAt() == int64(out.GetDurationDays())*86400 {
				return out, nil
			}
		case terms.GetUpgrade() != nil:
			up := terms.GetUpgrade()
			if (out.GetTargetTier() == 0 || out.GetTargetTier() == up.GetTargetTier()) &&
				(out.GetCurrentTier() == 0 || out.GetCurrentTier() == up.GetSourceTier()) {
				return out, nil
			}
		case terms.GetDowngrade() != nil:
			down := terms.GetDowngrade()
			if (out.GetTargetTier() == 0 || out.GetTargetTier() == down.GetTargetTier()) &&
				(out.GetCurrentTier() == 0 || out.GetCurrentTier() == down.GetSourceTier()) &&
				down.GetStartsAt() >= out.GetCommittedUntil() &&
				down.GetExpiresAt()-down.GetStartsAt() == int64(out.GetDurationDays())*86400 {
				return out, nil
			}
		case terms.GetPeriod() != nil:
			if terms.GetPeriod().GetStartsAt() == out.GetCommittedUntil() {
				return out, nil
			}
		default:
			return out, nil
		}
	}
	return nil, status.Error(codes.Unavailable, "购买预览无法核实")
}

func purchaseBatchItemKey(productID, versionID string) string {
	return productID + "\x00" + versionID
}

func checkPurchaseBatchResponse(out *v1.PreviewPurchaseBatchResponse, req *v1.PreviewPurchaseBatchRequest) (*v1.PreviewPurchaseBatchResponse, error) {
	results := out.GetResults()
	if len(results) > len(req.GetItems()) {
		return nil, status.Error(codes.Unavailable, "批量购买预览响应数量无效")
	}
	allowed := make(map[string]*v1.PreviewPurchaseBatchItem, len(req.GetItems()))
	remaining := make(map[string]int, len(req.GetItems()))
	for _, item := range req.GetItems() {
		key := purchaseBatchItemKey(item.GetProductId(), item.GetVersionId())
		allowed[key] = item
		remaining[key]++
	}
	for _, res := range results {
		key := purchaseBatchItemKey(res.GetProductId(), res.GetVersionId())
		item, ok := allowed[key]
		if !ok || remaining[key] <= 0 {
			return nil, status.Error(codes.Unavailable, "批量购买预览项无法核实")
		}
		remaining[key]--
		if res.GetReason() != "" && !failurePattern.MatchString(res.GetReason()) {
			return nil, status.Error(codes.Unavailable, "批量购买预览原因无法核实")
		}
		if preview := res.GetPreview(); preview != nil {
			checked, err := checkPurchasePreview(preview, &v1.PreviewPurchaseRequest{
				BuyerId:   req.GetBuyerId(),
				ProductId: res.GetProductId(),
				VersionId: res.GetVersionId(),
				Quantity:  item.GetQuantity(),
			})
			if err != nil {
				return nil, err
			}
			previewReason := checked.GetReason()
			if res.GetEligible() && (previewReason != "" || res.GetReason() != "") {
				return nil, status.Error(codes.Unavailable, "批量购买预览资格与原因不一致")
			}
			if !res.GetEligible() && previewReason == "" && res.GetReason() == "" {
				return nil, status.Error(codes.Unavailable, "批量购买预览缺少阻止原因")
			}
			if res.GetReason() != "" && previewReason != "" && res.GetReason() != previewReason {
				return nil, status.Error(codes.Unavailable, "批量购买预览阻止原因不一致")
			}
			continue
		}
		if res.GetEligible() || res.GetReason() == "" {
			return nil, status.Error(codes.Unavailable, "批量购买预览结果无法核实")
		}
	}
	return out, nil
}

func checkSubmitResult(out *v1.FulfillmentResult, req *v1.SubmitFulfillmentRequest) (*v1.FulfillmentResult, error) {
	if direct := req.GetPurchaseTerms().GetDirectRenewal(); direct != nil {
		if out.GetReservation() != nil || out.GetStatus() == Delivered &&
			(out.GetResourceId() != direct.GetSubscriptionId() || out.GetRenewedExpiresAt() != direct.GetExpiresAt()) {
			return nil, status.Error(codes.Unavailable, "直接续期结果与购买约定不一致")
		}
	}
	if up := req.GetPurchaseTerms().GetUpgrade(); up != nil {
		if out.GetReservation() != nil {
			return nil, status.Error(codes.Unavailable, "升级结果与购买约定不一致")
		}
		if ct := out.GetChangeType(); ct != "" && ct != "upgrade" {
			return nil, status.Error(codes.Unavailable, "升级结果与购买约定不一致")
		}
		if out.GetStatus() == Delivered {
			if ParseID(out.GetResourceId()) == 0 ||
				(out.GetSupersededSubscriptionId() != "" && out.GetSupersededSubscriptionId() != up.GetSourceSubscriptionId()) {
				return nil, status.Error(codes.Unavailable, "升级结果与购买约定不一致")
			}
		}
	}
	if down := req.GetPurchaseTerms().GetDowngrade(); down != nil {
		if ct := out.GetChangeType(); ct != "" && ct != "downgrade" {
			return nil, status.Error(codes.Unavailable, "降级结果与购买约定不一致")
		}
		if out.GetStatus() == Delivered && ParseID(out.GetResourceId()) == 0 {
			return nil, status.Error(codes.Unavailable, "降级结果与购买约定不一致")
		}
	}
	return checkResult(out, req.GetFulfillmentId())
}

// ValidateVersionRef 核验交付方定义的权益版本引用格式。
func ValidateVersionRef(id string) error {
	if !referencePattern.MatchString(id) {
		return status.Error(codes.InvalidArgument, "权益版本引用无效")
	}
	return nil
}

func checkResult(out *v1.FulfillmentResult, id string) (*v1.FulfillmentResult, error) {
	if out.GetReservation() != nil && (!validReservation(out.GetReservation()) || out.GetStatus() != Processing) {
		return nil, status.Error(codes.Unavailable, "履约预约无法核实")
	}
	if out.GetRenewedExpiresAt() != 0 && (out.GetRenewedExpiresAt() < 0 || out.GetStatus() != Delivered ||
		ParseID(out.GetResourceId()) == 0 || out.GetReservation() != nil) {
		return nil, status.Error(codes.Unavailable, "续期结果无法核实")
	}
	switch out.GetChangeType() {
	case "", "activate", "renew", "upgrade", "downgrade":
	default:
		return nil, status.Error(codes.Unavailable, "履约变更类型无法核实")
	}
	if out.GetSupersededSubscriptionId() != "" && (out.GetStatus() != Delivered || ParseID(out.GetSupersededSubscriptionId()) == 0) {
		return nil, status.Error(codes.Unavailable, "履约被替代订阅无法核实")
	}
	if out.GetCancelState() != "" && !referencePattern.MatchString(out.GetCancelState()) {
		return nil, status.Error(codes.Unavailable, "履约取消状态无法核实")
	}
	if out.GetFulfillmentId() == id {
		switch out.GetStatus() {
		case Processing, Uncertain:
			if out.GetResourceId() == "" && out.GetFailureCode() == "" {
				return out, nil
			}
		case Delivered:
			if (out.GetResourceId() == "" || referencePattern.MatchString(out.GetResourceId())) && out.GetFailureCode() == "" {
				return out, nil
			}
		case NotDelivered:
			if out.GetResourceId() == "" && failurePattern.MatchString(out.GetFailureCode()) {
				return out, nil
			}
		}
	}
	return nil, status.Error(codes.Unavailable, "履约结果无法核实")
}

func checkVersion(out *v1.EntitlementVersion, id string) (*v1.EntitlementVersion, error) {
	if out.GetVersionId() != id || !validVersion(out) {
		return nil, status.Error(codes.Unavailable, "权益版本响应无效")
	}
	return out, nil
}

func checkPage(out *v1.ListEntitlementVersionsResponse, current, size int32) (*v1.ListEntitlementVersionsResponse, error) {
	if out.GetCurrent() != current || out.GetSize() != size || len(out.GetRecords()) > int(size) ||
		out.GetTotal() < int64(len(out.GetRecords())) {
		return nil, status.Error(codes.Unavailable, "权益版本分页响应无效")
	}
	seen := make(map[string]struct{}, len(out.GetRecords()))
	for _, version := range out.GetRecords() {
		if !validVersion(version) {
			return nil, status.Error(codes.Unavailable, "权益版本响应无效")
		}
		if _, ok := seen[version.VersionId]; ok {
			return nil, status.Error(codes.Unavailable, "权益版本分页包含重复版本")
		}
		seen[version.VersionId] = struct{}{}
	}
	return out, nil
}

func checkCancelRequest(req *v1.CancelFulfillmentRequest) error {
	if ParseID(req.GetFulfillmentId()) == 0 || ParseID(req.GetOrderId()) == 0 || ParseID(req.GetBuyerId()) == 0 {
		return status.Error(codes.InvalidArgument, "取消履约标识无效")
	}
	if reason := req.GetReason(); reason != "" && !displayText(reason, 200) {
		return status.Error(codes.InvalidArgument, "取消原因无效")
	}
	return nil
}

func checkCancelResult(out *v1.CancelFulfillmentResult, fulfillmentID string) (*v1.CancelFulfillmentResult, error) {
	if out.GetFulfillmentId() != fulfillmentID || out.GetRefundedExpiresAt() < 0 {
		return nil, status.Error(codes.Unavailable, "取消履约结果无法核实")
	}
	if out.GetCancelAction() != "" && !failurePattern.MatchString(out.GetCancelAction()) {
		return nil, status.Error(codes.Unavailable, "取消履约动作无法核实")
	}
	switch out.GetStatus() {
	case CancelStatusCancelling, CancelStatusCancelled:
		if out.GetFailureCode() == "" {
			return out, nil
		}
	case CancelStatusRejected:
		if failurePattern.MatchString(out.GetFailureCode()) {
			return out, nil
		}
	}
	return nil, status.Error(codes.Unavailable, "取消履约状态无法核实")
}

func checkBuyerActionsRequest(req *v1.GetBuyerFulfillmentActionsRequest) error {
	if ParseID(req.GetBuyerId()) == 0 || len(req.GetFulfillmentIds()) > 100 {
		return status.Error(codes.InvalidArgument, "买家履约动作查询参数无效")
	}
	seen := make(map[string]struct{}, len(req.GetFulfillmentIds()))
	for _, fid := range req.GetFulfillmentIds() {
		if ParseID(fid) == 0 {
			return status.Error(codes.InvalidArgument, "履约标识无效")
		}
		if _, dup := seen[fid]; dup {
			return status.Error(codes.InvalidArgument, "履约标识重复")
		}
		seen[fid] = struct{}{}
	}
	return nil
}

func checkBuyerActionsResponse(out *v1.GetBuyerFulfillmentActionsResponse, req *v1.GetBuyerFulfillmentActionsRequest) (*v1.GetBuyerFulfillmentActionsResponse, error) {
	actions := out.GetActions()
	if len(actions) > len(req.GetFulfillmentIds()) {
		return nil, status.Error(codes.Unavailable, "买家履约动作响应数量无效")
	}
	allowed := make(map[string]struct{}, len(req.GetFulfillmentIds()))
	for _, fid := range req.GetFulfillmentIds() {
		allowed[fid] = struct{}{}
	}
	seen := make(map[string]struct{}, len(actions))
	for _, act := range actions {
		fid := act.GetFulfillmentId()
		if _, ok := allowed[fid]; !ok {
			return nil, status.Error(codes.Unavailable, "买家履约动作标识无法核实")
		}
		if _, dup := seen[fid]; dup {
			return nil, status.Error(codes.Unavailable, "买家履约动作包含重复记录")
		}
		seen[fid] = struct{}{}
		if act.GetStartsAt() < 0 || act.GetExpiresAt() < 0 {
			return nil, status.Error(codes.Unavailable, "买家履约周期无法核实")
		}
		if ct := act.GetChangeType(); ct != "" && !referencePattern.MatchString(ct) {
			return nil, status.Error(codes.Unavailable, "买家履约变更类型无法核实")
		}
		if ca := act.GetCancelAction(); ca != "" && !failurePattern.MatchString(ca) {
			return nil, status.Error(codes.Unavailable, "买家履约取消动作无法核实")
		}
		if cbr := act.GetCancelBlockedReason(); cbr != "" && !failurePattern.MatchString(cbr) {
			return nil, status.Error(codes.Unavailable, "买家履约阻断原因无法核实")
		}
		if cs := act.GetCancelState(); cs != "" && !referencePattern.MatchString(cs) {
			return nil, status.Error(codes.Unavailable, "买家履约取消状态无法核实")
		}
	}
	return out, nil
}

func validVersion(v *v1.EntitlementVersion) bool {
	if !referencePattern.MatchString(v.GetVersionId()) || !displayText(v.GetTitle(), 200) || v.GetMaxQuantity() < 1 || v.GetMaxQuantity() > 100 || v.GetTier() < 0 || len(v.GetDisplayItems()) > 12 {
		return false
	}
	for _, item := range v.DisplayItems {
		if !displayText(item.GetLabel(), 40) || !displayText(item.GetValue(), 200) {
			return false
		}
	}
	for _, name := range v.GetNodeNames() {
		if !displayText(name, 255) {
			return false
		}
	}
	return true
}

func displayText(text string, max int) bool {
	return strings.TrimSpace(text) != "" && utf8.ValidString(text) &&
		utf8.RuneCountInString(text) <= max && !strings.ContainsFunc(text, unicode.IsControl)
}
