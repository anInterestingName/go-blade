package marzban

import (
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestListInbounds 验证鉴权、入站分组和完整快照的输入校验。
func TestListInbounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want []Inbound
		bad  bool
	}{
		{
			name: "同标签跨协议",
			body: `{"vless":[{"tag":"香港", "protocol":"vless", "network":"tcp", "tls":"reality", "port":443, "privateKey":"ignored"}],"vmess":[{"tag":"香港", "protocol":"vmess", "network":"ws", "tls":"none"}]}`,
			want: []Inbound{{Tag: "香港", Protocol: "vless", Transport: "tcp", Security: "reality"}, {Tag: "香港", Protocol: "vmess", Transport: "ws", Security: "none"}},
		},
		{name: "空目录", body: `{}`},
		{name: "空协议列表", body: `{"vless":[]}`},
		{name: "无效目录", body: `null`, bad: true},
		{name: "无效协议列表", body: `{"vless":null}`, bad: true},
		{name: "缺少展示字段", body: `{"vless":[{"tag":"香港","protocol":"vless"}]}`, bad: true},
		{name: "协议分组不符", body: `{"vless":[{"tag":"香港","protocol":"vmess","network":"ws","tls":"none"}]}`, bad: true},
		{name: "组内重复标签", body: `{"vless":[{"tag":"香港","protocol":"vless","network":"tcp","tls":"none"},{"tag":"香港","protocol":"vless","network":"tcp","tls":"tls"}]}`, bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/admin/token":
					emitToken(w, "admin", time.Now().Add(time.Hour).Unix())
				case "/api/inbounds":
					if r.Method != http.MethodGet || r.Header.Get("Authorization") == "" {
						w.WriteHeader(http.StatusUnauthorized)
						return
					}
					_, _ = io.WriteString(w, tc.body)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			})
			rows, err := c.ListInbounds(t.Context())
			if tc.bad {
				require.ErrorIs(t, err, ErrResponse)
				require.Empty(t, rows)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, rows)
		})
	}
}
