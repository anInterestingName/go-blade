package marzban

import (
	"context"
	"net/url"
	"strings"
)

// SubscriptionURL 只在单独授权的调用中读取指定账户的原生客户端链接。
func (c *Client) SubscriptionURL(ctx context.Context, username, createdAt string) (string, error) {
	if !ValidUsername(username) {
		return "", ErrNotFound
	}
	var out struct {
		AccountSnapshot
		SubscriptionURL string `json:"subscription_url"`
	}
	if err := c.get(ctx, "/api/user/"+url.PathEscape(username), "/api/user/:username", &out); err != nil {
		return "", err
	}
	if out.Username != username || !out.normalize() || out.CreatedAt != createdAt {
		return "", ErrNotFound
	}
	if out.Status != "active" || out.SubscriptionURL == "" || len(out.SubscriptionURL) > 4096 ||
		strings.ContainsAny(out.SubscriptionURL, "\\ \r\n\t") {
		return "", ErrResponse
	}
	link, err := url.Parse(out.SubscriptionURL)
	if err != nil || link.Opaque != "" || link.User != nil || link.Fragment != "" {
		return "", ErrResponse
	}
	if !link.IsAbs() {
		if link.Host != "" || !strings.HasPrefix(link.Path, "/") || strings.HasPrefix(out.SubscriptionURL, "//") {
			return "", ErrResponse
		}
		base, err := url.Parse(c.origin)
		if err != nil {
			return "", ErrResponse
		}
		link = base.ResolveReference(link)
	}
	if link.Scheme != "https" || link.Hostname() == "" || link.Path == "" || link.Path == "/" {
		return "", ErrResponse
	}
	return link.String(), nil
}
