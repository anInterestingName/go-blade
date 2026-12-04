// Package hydra 提供受控协议客户端管理接口。
package hydra

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
)

// ManagedClient 定义允许写入 Hydra 的最小协议配置。
type ManagedClient struct {
	// ClientID 不可变的协议客户端标识。
	ClientID string `json:"client_id"`
	// ClientName 客户端展示名称。
	ClientName string `json:"client_name"`
	// ClientSecret 仅创建或轮换请求中携带的协议密钥。
	ClientSecret string `json:"client_secret,omitempty"`
	// GrantTypes 受控协议授权类型。
	GrantTypes []string `json:"grant_types"`
	// ResponseTypes 受控授权响应类型。
	ResponseTypes []string `json:"response_types"`
	// RedirectURIs 部署白名单中的完整回调地址。
	RedirectURIs []string `json:"redirect_uris"`
	// Scope 已批准的协议scope字符串。
	Scope string `json:"scope"`
	// Audience 定义协议客户端可以请求的目标受众。
	Audience *[]string `json:"audience,omitempty"`
	ManagedClientLifespans
	// TokenEndpointAuthMethod 固定为client_secret_basic的认证方式。
	TokenEndpointAuthMethod string `json:"token_endpoint_auth_method"`
	// Metadata 不含凭据的协议元数据。
	Metadata map[string]string `json:"metadata"`
}

// ManagedClientLifespans 定义所支持授权类型的令牌有效期。
type ManagedClientLifespans struct {
	// MachineAccessLifespan 覆盖机器访问令牌有效期。
	MachineAccessLifespan string `json:"client_credentials_grant_access_token_lifespan,omitempty"`
	// CodeAccessLifespan 覆盖授权码首次签发的访问令牌有效期。
	CodeAccessLifespan string `json:"authorization_code_grant_access_token_lifespan,omitempty"`
	// CodeRefreshLifespan 覆盖授权码首次签发的刷新令牌有效期。
	CodeRefreshLifespan string `json:"authorization_code_grant_refresh_token_lifespan,omitempty"`
	// RefreshAccessLifespan 覆盖换发访问令牌的有效期。
	RefreshAccessLifespan string `json:"refresh_token_grant_access_token_lifespan,omitempty"`
	// RefreshRefreshLifespan 覆盖轮换刷新令牌的有效期。
	RefreshRefreshLifespan string `json:"refresh_token_grant_refresh_token_lifespan,omitempty"`
}

// ClientAdmin 管理协议注册和令牌撤销，查询不存在时返回 nil。
type ClientAdmin interface {
	// ReadClient 读取稳定标识对应的协议注册，不存在返回nil。
	ReadClient(context.Context, string) (*ManagedClient, error)
	// CreateClient 创建受控协议注册。
	CreateClient(context.Context, ManagedClient) error
	// PatchClient 只修改白名单协议字段。
	PatchClient(context.Context, string, []map[string]any) error
	// SetClientLifespans 设置或清除令牌有效期覆盖。
	SetClientLifespans(context.Context, string, ManagedClientLifespans) error
	// DeleteClient 真实清理协议注册。
	DeleteClient(context.Context, string) error
	// RevokeClient 显式撤销该客户端的Hydra令牌。
	RevokeClient(context.Context, string) error
}

func (c *HTTPAdminClient) management(ctx context.Context, method, path string, body any, out any, absentOK bool) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		return errors.New("协议管理服务不可用")
	}
	defer res.Body.Close()
	if res.StatusCode == 404 && absentOK {
		return errClientAbsent
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return errors.New("协议管理操作失败，请回查操作状态")
	}
	if out != nil {
		return json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(out)
	}
	return nil
}

var errClientAbsent = errors.New("client absent")

// ReadClient 精确查询远端注册，不保留或返回远端 secret。
func (c *HTTPAdminClient) ReadClient(ctx context.Context, id string) (*ManagedClient, error) {
	var out ManagedClient
	err := c.management(ctx, http.MethodGet, "/admin/clients/"+url.PathEscape(id), nil, &out, true)
	if errors.Is(err, errClientAbsent) {
		return nil, nil
	}
	out.ClientSecret = ""
	return &out, err
}

// CreateClient 创建稳定标识的协议注册。
func (c *HTTPAdminClient) CreateClient(ctx context.Context, body ManagedClient) error {
	return c.management(ctx, http.MethodPost, "/admin/clients", body, nil, false)
}

// PatchClient 只更新白名单字段，保留未提交的凭据。
func (c *HTTPAdminClient) PatchClient(ctx context.Context, id string, patch []map[string]any) error {
	return c.management(ctx, http.MethodPatch, "/admin/clients/"+url.PathEscape(id), patch, nil, false)
}

// SetClientLifespans 使用 Hydra 可恢复继承规则的专用端点更新有效期。
func (c *HTTPAdminClient) SetClientLifespans(ctx context.Context, id string, lifespans ManagedClientLifespans) error {
	return c.management(ctx, http.MethodPut, "/admin/clients/"+url.PathEscape(id)+"/lifespans", lifespans, nil, false)
}

// DeleteClient 真实删除注册，重复删除按成功处理。
func (c *HTTPAdminClient) DeleteClient(ctx context.Context, id string) error {
	err := c.management(ctx, http.MethodDelete, "/admin/clients/"+url.PathEscape(id), nil, nil, true)
	if errors.Is(err, errClientAbsent) {
		return nil
	}
	return err
}

// RevokeClient 显式撤销 Hydra 管理的令牌，不承诺离线 JWT 立即失效。
func (c *HTTPAdminClient) RevokeClient(ctx context.Context, id string) error {
	return c.management(ctx, http.MethodDelete, "/admin/oauth2/tokens?client_id="+url.QueryEscape(id), nil, nil, false)
}
