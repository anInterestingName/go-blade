package marzban

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
)

var (
	// ErrUnsafeChange 表示面板记录不足以确认变更安全。
	ErrUnsafeChange = errors.New("当前面板配置无法安全修改")
	// ErrWriteRejected 表示写请求未发送或面板已明确拒绝。
	ErrWriteRejected = errors.New("面板拒绝写入")
	// ErrWriteNotSent 表示获取或校验写入凭据失败，写请求未生效。
	ErrWriteNotSent = errors.New("获取写入凭据失败")
	// ErrWriteConflict 表示创建目标名已占用且需要核对归属。
	ErrWriteConflict = errors.New("同名面板账户已存在")
	// ErrRemoteIdentityMismatch 表示远端面板账户创建时间与本地登记不一致，禁止执行破坏性操作。
	ErrRemoteIdentityMismatch = errors.New("面板账户远端身份标识不一致")
	// ErrInboundMismatch 表示回读到的完整入站集合与目标不一致。
	ErrInboundMismatch = errors.New("面板账户入站授权与目标不一致")
)

// AccountChange 保存用户要求改变的字段，nil 表示保留现值。
type AccountChange struct {
	Enabled    *bool
	QuotaBytes *int64
	ExpiresAt  *int64
	// PreviousExpiry 限制到期写入前读取到的原期限。
	PreviousExpiry *int64
	// DisableAutomaticReset 由 VPN 套餐周期接管流量计数时关闭面板自动重置。
	DisableAutomaticReset bool
	// Inbounds 指定每个协议的完整入站集合。nil 沿用原授权。
	Inbounds map[string][]string
}

// Matches 判断所请求字段是否已经配置，兼容上游将 0 存为 null。
func (change AccountChange) Matches(snapshot AccountSnapshot) bool {
	return (change.Enabled == nil || (*change.Enabled && snapshot.Status == "active") ||
		(!*change.Enabled && snapshot.Status == "disabled")) &&
		matchesLimit(change.QuotaBytes, snapshot.QuotaBytes) &&
		matchesLimit(change.ExpiresAt, snapshot.ExpiresAt) &&
		change.inboundsMatch(snapshot) &&
		(!change.DisableAutomaticReset || snapshot.ResetStrategy == "no_reset")
}

func (change AccountChange) inboundsMatch(snapshot AccountSnapshot) bool {
	return change.Inbounds == nil || maps.EqualFunc(change.Inbounds, snapshot.Inbounds, sameInboundTags)
}

func sameInboundTags(expected, actual []string) bool {
	if len(expected) != len(actual) {
		return false
	}
	return slices.Equal(slices.Sorted(slices.Values(expected)), slices.Sorted(slices.Values(actual)))
}

func matchesLimit(desired, actual *int64) bool {
	if desired == nil {
		return true
	}
	if actual == nil {
		return *desired == 0
	}
	return *desired == *actual
}

type writableAccount struct {
	AccountSnapshot
	NextPlan  json.RawMessage            `json:"next_plan"`
	Note      string                     `json:"note"`
	Protocols map[string]json.RawMessage `json:"proxies"`
}

func (c *Client) inspectAccount(ctx context.Context, username string) (writableAccount, error) {
	var result writableAccount
	if !ValidUsername(username) {
		return result, ErrResponse
	}
	if err := c.get(ctx, "/api/user/"+url.PathEscape(username), "/api/user/:username", &result); err != nil {
		return result, err
	}
	if result.Username != username || !result.normalize() {
		return writableAccount{}, ErrResponse
	}
	return result, nil
}

// CreateAccount 提交一次受控创建并核对面板返回的操作标记及所请求字段。
func (c *Client) CreateAccount(ctx context.Context, username, marker, protocol string, change AccountChange) (AccountSnapshot, error) {
	if !ValidUsername(username) || marker == "" || protocol == "" {
		return AccountSnapshot{}, ErrWriteRejected
	}
	if change.Inbounds != nil && (len(change.Inbounds) != 1 || len(change.Inbounds[protocol]) == 0) {
		return AccountSnapshot{}, ErrWriteRejected
	}
	body := struct {
		Username   string                       `json:"username"`
		Note       string                       `json:"note"`
		Proxies    map[string]map[string]string `json:"proxies"`
		QuotaBytes *int64                       `json:"data_limit"`
		ExpiresAt  *int64                       `json:"expire"`
		Inbounds   map[string][]string          `json:"inbounds,omitempty"`
	}{
		Username: username, Note: marker, Proxies: map[string]map[string]string{protocol: {}},
		QuotaBytes: change.QuotaBytes, ExpiresAt: change.ExpiresAt, Inbounds: change.Inbounds,
	}
	result, err := c.writeAccount(ctx, http.MethodPost, "/api/user", "/api/user", body)
	if err != nil {
		return AccountSnapshot{}, err
	}
	return verifyCreated(result, username, marker, protocol, change)
}

// FindCreatedAccount 核实冲突或超时后远端账户是否与本次操作一致。
func (c *Client) FindCreatedAccount(ctx context.Context, username, marker, protocol string, change AccountChange) (AccountSnapshot, error) {
	result, err := c.inspectAccount(ctx, username)
	if err != nil {
		return AccountSnapshot{}, err
	}
	return verifyCreated(result, username, marker, protocol, change)
}

func verifyCreated(result writableAccount, username, marker, protocol string, change AccountChange) (AccountSnapshot, error) {
	if result.Username != username || marker == "" || result.Note != marker {
		return AccountSnapshot{}, ErrWriteConflict
	}
	if len(result.Protocols) != 1 || len(result.Protocols[protocol]) == 0 {
		return AccountSnapshot{}, ErrResponse
	}
	if !change.inboundsMatch(result.AccountSnapshot) {
		return AccountSnapshot{}, ErrInboundMismatch
	}
	if !change.Matches(result.AccountSnapshot) {
		return AccountSnapshot{}, ErrResponse
	}
	return result.AccountSnapshot, nil
}

// ChangeAccount 对现有账户执行一次仅含指定字段的变更。
func (c *Client) ChangeAccount(ctx context.Context, username, createdAt string, change AccountChange) (AccountSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	snapshot, err := c.inspectAccount(ctx, username)
	if err != nil {
		return AccountSnapshot{}, errors.Join(ErrUnsafeChange, err)
	}
	if snapshot.CreatedAt != createdAt || !bytes.Equal(bytes.TrimSpace(snapshot.NextPlan), []byte("null")) {
		return AccountSnapshot{}, ErrUnsafeChange
	}
	if change.Inbounds != nil {
		if len(change.Inbounds) != 1 || len(snapshot.Protocols) != 1 {
			return AccountSnapshot{}, ErrUnsafeChange
		}
		for protocol, tags := range change.Inbounds {
			if len(tags) == 0 || len(snapshot.Protocols[protocol]) == 0 {
				return AccountSnapshot{}, ErrUnsafeChange
			}
		}
	}
	body := struct {
		Status        string              `json:"status,omitempty"`
		QuotaBytes    *int64              `json:"data_limit,omitempty"`
		ExpiresAt     *int64              `json:"expire,omitempty"`
		ResetStrategy string              `json:"data_limit_reset_strategy,omitempty"`
		Inbounds      map[string][]string `json:"inbounds,omitempty"`
	}{QuotaBytes: change.QuotaBytes, ExpiresAt: change.ExpiresAt, Inbounds: change.Inbounds}
	if change.DisableAutomaticReset {
		if snapshot.Status == "on_hold" {
			return AccountSnapshot{}, ErrUnsafeChange
		}
		body.ResetStrategy = "no_reset"
	}
	if change.Enabled != nil {
		body.Status = "disabled"
		if snapshot.Status == "on_hold" {
			return AccountSnapshot{}, ErrUnsafeChange
		}
		if *change.Enabled {
			effectiveExpiry := snapshot.ExpiresAt
			if change.ExpiresAt != nil {
				effectiveExpiry = change.ExpiresAt
			}
			effectiveQuota := snapshot.QuotaBytes
			if change.QuotaBytes != nil {
				effectiveQuota = change.QuotaBytes
			}
			allowedStatus := snapshot.Status == "active" ||
				snapshot.Status == "disabled" ||
				(snapshot.Status == "expired" && effectiveExpiry != nil) ||
				(snapshot.Status == "limited" && effectiveQuota != nil)
			if !allowedStatus ||
				(effectiveExpiry != nil && *effectiveExpiry > 0 && *effectiveExpiry <= c.now().Unix()) ||
				(effectiveQuota != nil && *effectiveQuota > 0 && snapshot.UsedBytes != nil && *snapshot.UsedBytes >= *effectiveQuota) {
				return AccountSnapshot{}, ErrUnsafeChange
			}
			body.Status = "active"
		}
	}
	if change.Matches(snapshot.AccountSnapshot) {
		return snapshot.AccountSnapshot, nil
	}
	if change.PreviousExpiry != nil && !matchesLimit(change.PreviousExpiry, snapshot.ExpiresAt) {
		return AccountSnapshot{}, ErrUnsafeChange
	}
	result, err := c.writeAccount(ctx, http.MethodPut, "/api/user/"+url.PathEscape(username), "/api/user/:username", body)
	if err != nil {
		return AccountSnapshot{}, err
	}
	if result.Username != username || result.CreatedAt != createdAt {
		return AccountSnapshot{}, ErrResponse
	}
	if !change.inboundsMatch(result.AccountSnapshot) {
		return AccountSnapshot{}, ErrInboundMismatch
	}
	if !change.Matches(result.AccountSnapshot) {
		return AccountSnapshot{}, ErrResponse
	}
	return result.AccountSnapshot, nil
}

// ResetAccountUsage 重置远端账户当前周期已用流量（保留 lifetime_used_traffic）。
func (c *Client) ResetAccountUsage(ctx context.Context, username, createdAt string) (AccountSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	snapshot, err := c.inspectAccount(ctx, username)
	if err != nil {
		return AccountSnapshot{}, errors.Join(ErrUnsafeChange, err)
	}
	if snapshot.CreatedAt != createdAt || snapshot.Status == "on_hold" || !bytes.Equal(bytes.TrimSpace(snapshot.NextPlan), []byte("null")) {
		return AccountSnapshot{}, ErrUnsafeChange
	}
	result, err := c.writeAccount(ctx, http.MethodPost, "/api/user/"+url.PathEscape(username)+"/reset", "/api/user/:username/reset", nil)
	if err != nil {
		return AccountSnapshot{}, err
	}
	if result.Username != username || result.CreatedAt != createdAt {
		return AccountSnapshot{}, ErrResponse
	}
	return result.AccountSnapshot, nil
}

// RevokeSubscription 先核验远端账户 created_at 与 next_plan == null，再调用 Marzban revoke_sub 吊销旧订阅链接。
// 返回脱敏快照，严禁读取或记录 subscription_url 明文。
func (c *Client) RevokeSubscription(ctx context.Context, username, expectedCreatedAt string) (AccountSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if !ValidUsername(username) || expectedCreatedAt == "" {
		return AccountSnapshot{}, ErrUnsafeChange
	}
	snapshot, err := c.inspectAccount(ctx, username)
	if err != nil {
		return AccountSnapshot{}, errors.Join(ErrUnsafeChange, err)
	}
	if snapshot.CreatedAt != expectedCreatedAt {
		return AccountSnapshot{}, ErrRemoteIdentityMismatch
	}
	if !bytes.Equal(bytes.TrimSpace(snapshot.NextPlan), []byte("null")) {
		return AccountSnapshot{}, ErrUnsafeChange
	}
	result, err := c.writeAccount(ctx, http.MethodPost, "/api/user/"+url.PathEscape(username)+"/revoke_sub", "/api/user/:username/revoke_sub", nil)
	if err != nil {
		return AccountSnapshot{}, err
	}
	if result.Username != username || result.CreatedAt != expectedCreatedAt {
		return AccountSnapshot{}, ErrResponse
	}
	return result.AccountSnapshot, nil
}

// DeleteAccount 先核验远端账户 created_at，再调用 DELETE /api/user/{username} 删除远端账户。
// 若远端返回 404（ErrNotFound），视为已删除并幂等返回成功；
// 若远端存在但 created_at 与本地登记不一致，直接返回 ErrRemoteIdentityMismatch 且严禁发送 DELETE 请求。
func (c *Client) DeleteAccount(ctx context.Context, username, expectedCreatedAt string) error {
	_, err := c.DeleteAccountOutcome(ctx, username, expectedCreatedAt)
	return err
}

// DeleteAccountOutcome 执行远端账户安全删除并返回远端处置结果（"deleted" | "not_found" | "identity_mismatch_skipped"）。
func (c *Client) DeleteAccountOutcome(ctx context.Context, username, expectedCreatedAt string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if !ValidUsername(username) || expectedCreatedAt == "" {
		return "", ErrUnsafeChange
	}
	snapshot, err := c.inspectAccount(ctx, username)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return "not_found", nil
		}
		return "", errors.Join(ErrUnsafeChange, err)
	}
	if snapshot.CreatedAt != expectedCreatedAt {
		return "identity_mismatch_skipped", ErrRemoteIdentityMismatch
	}
	for attempt := range 2 {
		token, err := c.accessToken(ctx)
		if err != nil {
			return "", errors.Join(ErrWriteRejected, ErrWriteNotSent)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.origin+"/api/user/"+url.PathEscape(username), nil)
		if err != nil {
			return "", ErrWriteRejected
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Authorization", "Bearer "+token.value)
		resp, err := c.http.DoWithRoute(req, "/api/user/:username")
		if err != nil {
			return "", ErrUnavailable
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxBody))
		_ = resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusOK, http.StatusNoContent:
			return "deleted", nil
		case http.StatusNotFound:
			return "not_found", nil
		case http.StatusUnauthorized:
			if invErr := c.invalidate(ctx, token); invErr != nil || attempt == 1 {
				return "", errors.Join(ErrWriteRejected, ErrWriteNotSent)
			}
			continue
		case http.StatusBadRequest, http.StatusForbidden, http.StatusUnprocessableEntity:
			return "", ErrWriteRejected
		default:
			return "", ErrUnavailable
		}
	}
	return "", errors.Join(ErrWriteRejected, ErrWriteNotSent)
}

func (c *Client) writeAccount(ctx context.Context, method, path, route string, body any) (writableAccount, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var result writableAccount
	token, err := c.accessToken(ctx)
	if err != nil {
		return result, errors.Join(ErrWriteRejected, ErrWriteNotSent)
	}
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return result, ErrWriteRejected
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.origin+path, bodyReader)
	if err != nil {
		return result, ErrWriteRejected
	}
	req.GetBody = nil
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+token.value)
	resp, err := c.http.DoWithRoute(req, route)
	if err != nil {
		return result, ErrUnavailable
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated:
		if err := readJSON(resp.Body, &result); err != nil {
			return result, err
		}
		if !result.normalize() {
			return result, ErrResponse
		}
		return result, nil
	case http.StatusConflict:
		return result, ErrWriteConflict
	case http.StatusUnauthorized:
		_ = c.invalidate(ctx, token)
		return result, errors.Join(ErrWriteRejected, ErrWriteNotSent)
	case http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusUnprocessableEntity:
		return result, ErrWriteRejected
	default:
		return result, ErrUnavailable
	}
}
