package notification

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"gorm.io/gorm"
)

const (
	// SuppressPreferenceOff 表示用户偏好已关闭对应通道。
	SuppressPreferenceOff = "PREFERENCE_OFF"
	// SuppressQuietHours 表示命中用户免打扰时段。
	SuppressQuietHours = "QUIET_HOURS"
	// SuppressRateLimited 表示命中频控限流策略。
	SuppressRateLimited = "RATE_LIMITED"
	// SuppressChannelUnavailable 表示用户无邮箱或租户未启用邮件通道。
	SuppressChannelUnavailable = "CHANNEL_UNAVAILABLE"

	// DefaultQuietStartMin 默认免打扰开始分钟数（22:00）。
	DefaultQuietStartMin int16 = 1320
	// DefaultQuietEndMin 默认免打扰结束分钟数（08:00）。
	DefaultQuietEndMin int16 = 480
	// DefaultQuietTimezone 默认 IANA 时区。
	DefaultQuietTimezone = "Asia/Shanghai"
)

// IsValidDigestMode 校验邮件摘要聚合模式是否合法。
func IsValidDigestMode(mode string) bool {
	return mode == model.NotifEmailDigestImmediate ||
		mode == model.NotifEmailDigest5M ||
		mode == model.NotifEmailDigest1H
}

// NormalizeDigestMode 规范化邮件摘要聚合模式（空串默认 IMMEDIATE）。
func NormalizeDigestMode(raw string) string {
	m := strings.ToUpper(strings.TrimSpace(raw))
	if m == "" {
		return model.NotifEmailDigestImmediate
	}
	return m
}

// ValidateQuietHours 校验免打扰时段分钟数与 IANA 时区；非法时返回 48714 (NotifQuietHoursInvalid)。
func ValidateQuietHours(enabled bool, startMin, endMin int32, timezone string) (string, error) {
	if startMin < 0 || startMin > 1439 || endMin < 0 || endMin > 1439 {
		return "", xerr.NewCodeError(xerr.NotifQuietHoursInvalid, "免打扰起止分钟数必须在 0–1439 之间")
	}
	if enabled && startMin == endMin {
		return "", xerr.NewCodeError(xerr.NotifQuietHoursInvalid, "启用免打扰时起止时间不能相同")
	}
	tz := strings.TrimSpace(timezone)
	if tz == "" {
		tz = DefaultQuietTimezone
	}
	if _, err := time.LoadLocation(tz); err != nil {
		return "", xerr.NewCodeError(xerr.NotifQuietHoursInvalid, "非法 IANA 时区标识: "+tz)
	}
	return tz, nil
}

// IsInQuietHours 按指定 IANA 时区判断时刻 now 是否落入免打扰窗口（支持跨午夜如 22:00-08:00）。
func IsInQuietHours(now time.Time, startMin, endMin int16, timezone string) bool {
	if startMin == endMin {
		return false
	}
	tz := strings.TrimSpace(timezone)
	if tz == "" {
		tz = DefaultQuietTimezone
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return false
	}
	local := now.In(loc)
	cur := int16(local.Hour()*60 + local.Minute())
	if startMin < endMin {
		return cur >= startMin && cur < endMin
	}
	// 跨午夜窗口（例如 22:00 -> 08:00）
	return cur >= startMin || cur < endMin
}

// EvaluateRule 评估指定用户 × 事件 × 通道的投递规则（强触达白名单、个人偏好、免打扰时段与聚合模式）。
// 强触达事件（mandatory=true）站内信永远放行且不可通过偏好或免打扰屏蔽；邮件通道仍受偏好与免打扰约束。
func EvaluateRule(
	ctx context.Context,
	db *gorm.DB,
	tenantID string,
	userID int64,
	eventCode, channel string,
	now time.Time,
) (allow bool, suppressReason string, digestMode string) {
	def, hasDef := LookupEvent(eventCode)
	mandatory := hasDef && def.Mandatory

	if channel == ChannelInbox {
		if mandatory {
			return true, "", ""
		}
		if db == nil || userID <= 0 || !hasDef {
			return true, "", ""
		}
		prefKey := def.LegacyEventType
		if prefKey == "" {
			prefKey = eventCode
		}
		var pref model.NotificationPreference
		err := db.WithContext(ctx).
			Select("inbox_enabled").
			Where("tenant_id = ? AND user_id = ? AND event_type = ? AND is_deleted = 0",
				tenantID, userID, prefKey).
			First(&pref).Error
		if err == nil && !pref.InboxEnabled {
			return false, SuppressPreferenceOff, ""
		}
		return true, "", ""
	}

	if channel == ChannelEmail {
		if db == nil || userID <= 0 || !hasDef || !slices.Contains(def.DefaultChannels, ChannelEmail) {
			return false, SuppressPreferenceOff, model.NotifEmailDigestImmediate
		}
		prefKey := def.LegacyEventType
		if prefKey == "" {
			prefKey = eventCode
		}
		var pref model.NotificationPreference
		err := db.WithContext(ctx).
			Select("email_enabled, email_digest_mode").
			Where("tenant_id = ? AND user_id = ? AND event_type = ? AND is_deleted = 0",
				tenantID, userID, prefKey).
			First(&pref).Error
		if err != nil {
			// 历史映射事件无偏好记录时邮件默认关闭；无 LegacyEventType 的强触达安全事件按 DefaultChannels 默认放行（仍遵循免打扰）。
			if !(mandatory && def.LegacyEventType == "") {
				return false, SuppressPreferenceOff, model.NotifEmailDigestImmediate
			}
			digestMode = model.NotifEmailDigestImmediate
		} else {
			if !pref.EmailEnabled {
				return false, SuppressPreferenceOff, model.NotifEmailDigestImmediate
			}
			digestMode = NormalizeDigestMode(pref.EmailDigestMode)
			if !IsValidDigestMode(digestMode) {
				digestMode = model.NotifEmailDigestImmediate
			}
		}
		// 仅查询免打扰列，避免触及可空 notice_read_watermark。
		var qh struct {
			QuietHoursEnabled bool
			QuietStartMin     int16
			QuietEndMin       int16
			Timezone          string
		}
		qhErr := db.WithContext(ctx).
			Model(&model.NotifUserState{}).
			Select("quiet_hours_enabled, quiet_start_min, quiet_end_min, timezone").
			Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", tenantID, userID).
			Take(&qh).Error
		if qhErr == nil && qh.QuietHoursEnabled && IsInQuietHours(now, qh.QuietStartMin, qh.QuietEndMin, qh.Timezone) {
			return false, SuppressQuietHours, digestMode
		}
		return true, "", digestMode
	}

	return true, "", ""
}
