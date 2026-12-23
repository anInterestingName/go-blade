package marzban

import (
	"context"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	usernamePattern       = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_@.-]{1,30}[A-Za-z0-9_]$`)
	usernameSearchPattern = regexp.MustCompile(`^[A-Za-z0-9_@.-]{0,32}$`)
)

// ValidUsername 校验允许作为远端账户路径或精确筛选条件的用户名。
func ValidUsername(username string) bool { return usernamePattern.MatchString(username) }

// ValidUsernameSearch 校验用户名片段，空值用于读取首批候选。
func ValidUsernameSearch(keyword string) bool { return usernameSearchPattern.MatchString(keyword) }

// AccountSnapshot 保存账户标识、状态、用量、累计用量、配额、到期时间和重置策略。
type AccountSnapshot struct {
	Username          string `json:"username"`
	Status            string `json:"status"`
	UsedBytes         *int64 `json:"used_traffic"`
	LifetimeUsedBytes *int64 `json:"lifetime_used_traffic"`
	QuotaBytes        *int64 `json:"data_limit"`
	ExpiresAt         *int64 `json:"expire"`
	// ResetStrategy 是面板当前流量计数器的自动重置策略。
	ResetStrategy string              `json:"data_limit_reset_strategy"`
	CreatedAt     string              `json:"created_at"`
	Inbounds      map[string][]string `json:"inbounds"`
}

func (a *AccountSnapshot) normalize() bool {
	created, err := time.Parse(time.RFC3339Nano, a.CreatedAt)
	if err != nil {
		created, err = time.Parse("2006-01-02T15:04:05", a.CreatedAt)
		if err != nil {
			return false
		}
	}
	a.CreatedAt = created.UTC().Format(time.RFC3339Nano)
	switch a.Status {
	case "active", "disabled", "limited", "expired", "on_hold":
		return a.UsedBytes != nil && *a.UsedBytes >= 0 &&
			(a.LifetimeUsedBytes == nil || (*a.LifetimeUsedBytes >= 0 && *a.LifetimeUsedBytes >= *a.UsedBytes)) &&
			(a.QuotaBytes == nil || *a.QuotaBytes >= 0) &&
			(a.ExpiresAt == nil || *a.ExpiresAt >= 0)
	default:
		return false
	}
}

// Account 从固定面板读取精确匹配的账户。
func (c *Client) Account(ctx context.Context, username string) (AccountSnapshot, error) {
	var out AccountSnapshot
	if !ValidUsername(username) {
		return out, ErrResponse
	}
	if err := c.get(ctx, "/api/user/"+url.PathEscape(username), "/api/user/:username", &out); err != nil {
		return out, err
	}
	if out.Username != username || !out.normalize() {
		return AccountSnapshot{}, ErrResponse
	}
	return out, nil
}

const (
	accountBatchSize      = 50
	maxAccountBatchURLLen = 2400
)

// Accounts 分批查询当前本地授权页中的账户，忽略上游总数和额外账户。
func (c *Client) Accounts(ctx context.Context, usernames []string) (map[string]AccountSnapshot, error) {
	out := make(map[string]AccountSnapshot, len(usernames))
	if len(usernames) == 0 {
		return out, nil
	}
	batches, err := accountUsernameBatches(usernames)
	if err != nil {
		return nil, err
	}
	for _, batch := range batches {
		if ctx.Err() != nil {
			return nil, ErrUnavailable
		}
		q := url.Values{"limit": {strconv.Itoa(len(batch))}}
		wanted := make(map[string]bool, len(batch))
		for _, username := range batch {
			q.Add("username", username)
			wanted[username] = true
		}
		var body struct {
			Users []AccountSnapshot `json:"users"`
		}
		if err := c.get(ctx, "/api/users?"+q.Encode(), "/api/users", &body); err != nil {
			return nil, err
		}
		if body.Users == nil {
			return nil, ErrResponse
		}
		for _, account := range body.Users {
			if !wanted[account.Username] {
				continue
			}
			if _, exists := out[account.Username]; exists || !account.normalize() {
				return nil, ErrResponse
			}
			out[account.Username] = account
		}
	}
	return out, nil
}

func accountUsernameBatches(usernames []string) ([][]string, error) {
	const baseURLLen = len("/api/users?limit=50")
	seen := make(map[string]struct{}, len(usernames))
	batches := make([][]string, 0, (len(usernames)+accountBatchSize-1)/accountBatchSize)
	var batch []string
	queryLen := 0
	for _, username := range usernames {
		if !ValidUsername(username) {
			return nil, ErrResponse
		}
		if _, dup := seen[username]; dup {
			continue
		}
		seen[username] = struct{}{}
		paramLen := len("&username=") + len(url.QueryEscape(username))
		if len(batch) >= accountBatchSize || (len(batch) > 0 && baseURLLen+queryLen+paramLen > maxAccountBatchURLLen) {
			batches = append(batches, batch)
			batch = nil
			queryLen = 0
		}
		batch = append(batch, username)
		queryLen += paramLen
	}
	if len(batch) > 0 {
		batches = append(batches, batch)
	}
	return batches, nil
}

// SearchUsernames 读取一批可见的面板用户名，并按用户名再次匹配关键词。
func (c *Client) SearchUsernames(ctx context.Context, keyword string, offset int32) ([]string, *int32, error) {
	const limit = 20
	if !ValidUsernameSearch(keyword) || offset < 0 {
		return nil, nil, ErrResponse
	}
	params := url.Values{"offset": {strconv.FormatInt(int64(offset), 10)}, "limit": {strconv.Itoa(limit)}, "sort": {"username"}}
	if keyword != "" {
		params.Set("search", keyword)
	}
	var page struct {
		Users []struct {
			Username string `json:"username"`
		} `json:"users"`
		Total *int64 `json:"total"`
	}
	if err := c.get(ctx, "/api/users?"+params.Encode(), "/api/users", &page); err != nil {
		return nil, nil, err
	}
	if page.Users == nil || len(page.Users) > limit || page.Total == nil || *page.Total < 0 {
		return nil, nil, ErrResponse
	}
	keyword = strings.ToLower(keyword)
	names := make([]string, 0, len(page.Users))
	for _, row := range page.Users {
		if ValidUsername(row.Username) && strings.Contains(strings.ToLower(row.Username), keyword) {
			names = append(names, row.Username)
		}
	}
	next := int64(offset) + int64(len(page.Users))
	if len(page.Users) > 0 && next < *page.Total && next <= math.MaxInt32 {
		value := int32(next)
		return names, &value, nil
	}
	return names, nil, nil
}

// AccountUsage 汇总该账户默认近期窗口的节点用量，省略节点名和拓扑。
func (c *Client) AccountUsage(ctx context.Context, username, createdAt string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	account, err := c.Account(ctx, username)
	if err != nil {
		return 0, err
	}
	if account.CreatedAt != createdAt {
		return 0, ErrNotFound
	}
	var body struct {
		Username string `json:"username"`
		Usages   []struct {
			UsedBytes *int64 `json:"used_traffic"`
		} `json:"usages"`
	}
	if err := c.get(ctx, "/api/user/"+url.PathEscape(username)+"/usage", "/api/user/:username/usage", &body); err != nil {
		return 0, err
	}
	if body.Username != username || body.Usages == nil {
		return 0, ErrResponse
	}
	var total int64
	for _, usage := range body.Usages {
		if usage.UsedBytes == nil || *usage.UsedBytes < 0 || *usage.UsedBytes > math.MaxInt64-total {
			return 0, ErrResponse
		}
		total += *usage.UsedBytes
	}
	return total, nil
}
