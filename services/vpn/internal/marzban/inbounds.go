// Package marzban 提供受管 Marzban 面板的客户端。
package marzban

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Inbound 保存目录需要的入站元数据。
type Inbound struct {
	Tag       string `json:"tag"`
	Protocol  string `json:"protocol"`
	Transport string `json:"network"`
	Security  string `json:"tls"`
}

// ListInbounds 读取并校验完整入站快照，保留标签的原始大小写和空格。
func (c *Client) ListInbounds(ctx context.Context) ([]Inbound, error) {
	const route = "/api/inbounds"
	var groups map[string]*[]Inbound
	if err := c.get(ctx, route, route, &groups); err != nil {
		return nil, err
	}
	if groups == nil {
		return nil, ErrResponse
	}
	var inbounds []Inbound
	for protocol, group := range groups {
		if !inboundText(protocol, 32) || group == nil {
			return nil, ErrResponse
		}
		seen := make(map[string]struct{}, len(*group))
		for _, item := range *group {
			if item.Protocol != protocol || !inboundText(item.Tag, 255) ||
				!inboundText(item.Transport, 32) || !inboundText(item.Security, 32) {
				return nil, ErrResponse
			}
			if _, exists := seen[item.Tag]; exists {
				return nil, ErrResponse
			}
			seen[item.Tag] = struct{}{}
			inbounds = append(inbounds, item)
		}
	}
	return inbounds, nil
}

func inboundText(value string, maxRunes int) bool {
	return strings.TrimSpace(value) != "" && utf8.RuneCountInString(value) <= maxRunes &&
		strings.IndexFunc(value, unicode.IsControl) < 0
}
