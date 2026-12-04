// Package report 封装固定HTML配方与受控模板字段，禁止脚本、网络资产或自由SQL。
package report

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/go-blade/pkg/httpclient"
	"golang.org/x/net/html"
)

// Config 定义默认关闭的私有jsreport服务配置。
type Config struct {
	// Enabled 是否显式启用可选能力。
	Enabled bool `json:",optional"`
	// URL 私有报表引擎地址。
	URL string `json:",optional"`
	// Username 仅服务端使用的外部服务账号。
	Username string `json:",optional"`
	// Password 仅服务端使用的外部服务凭据。
	Password string `json:",optional"`
}

// Dataset 是System授权后才能传入引擎的固定数据结构。
type Dataset struct {
	// Title 授权报表标题。
	Title string `json:"title"`
	// Month 已验证的自然月参数。
	Month string `json:"month"`
	// Rows 业务服务授权后的有限部门聚合结果。
	Rows []DataRow `json:"rows"`
}

// DataRow 表示一行可见部门统计，不包含个人信息。
type DataRow struct {
	// DeptName 可见部门名称。
	DeptName string `json:"deptName"`
	// TotalUsers 月末前创建的可见用户数。
	TotalUsers int64 `json:"totalUsers"`
	// NewUsers 当前月份新增的可见用户数。
	NewUsers int64 `json:"newUsers"`
	// ActiveUsers 这些可见用户中的当前启用人数。
	ActiveUsers int64 `json:"activeUsers"`
}

// Engine 抽象幂等模板同步、删除和限定HTML渲染。
type Engine interface {
	// Put 幂等同步服务端批准的模板。
	Put(context.Context, string, string) error
	// Delete 删除稳定映射模板，不存在按成功处理。
	Delete(context.Context, string) error
	// Render 使用批准内容快照和受权聚合数据渲染HTML。
	Render(context.Context, string, string, Dataset) (string, error)
}

// HTTPEngine 通过私有Basic认证代理jsreport，不将管理凭据交给浏览器。
type HTTPEngine struct {
	cfg    Config
	client *httpclient.Client
}

// NewEngine 创建有界HTTP适配，未配置时返回nil。
func NewEngine(c Config) Engine {
	if !c.Enabled || c.URL == "" || c.Username == "" || c.Password == "" {
		return nil
	}
	u, err := url.Parse(c.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil
	}
	return &HTTPEngine{c, httpclient.NewClient(httpclient.Config{ServiceName: "jsreport", Timeout: 10 * time.Second, MaxRetries: 0}, &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }})}
}
func engineKey(row Record) string {
	sum := sha256.Sum256([]byte(row.TenantID + ":" + row.ID.String()))
	return "blade_" + hex.EncodeToString(sum[:])[:32]
}
func (e *HTTPEngine) call(ctx context.Context, method, path string, body any) ([]byte, int, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(e.cfg.URL, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return nil, 0, err
	}
	req.SetBasicAuth(e.cfg.Username, e.cfg.Password)
	req.Header.Set("Content-Type", "application/json")
	res, err := e.client.Do(req)
	if err != nil {
		return nil, 0, errors.New("报表引擎不可用")
	}
	defer res.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(res.Body, (2<<20)+1))
	if err != nil || len(payload) > 2<<20 {
		return nil, res.StatusCode, errors.New("引擎输出超限或读取失败")
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, res.StatusCode, errors.New("报表引擎操作失败")
	}
	return payload, res.StatusCode, nil
}

var engineID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,100}$`)

func (e *HTTPEngine) find(ctx context.Context, key string) (string, error) {
	payload, _, err := e.call(ctx, http.MethodGet, "/odata/templates?$filter="+url.QueryEscape("name eq '"+key+"'"), nil)
	if err != nil {
		return "", err
	}
	var result struct {
		Value []struct {
			ID string `json:"_id"`
		} `json:"value"`
	}
	if err = json.Unmarshal(payload, &result); err != nil {
		return "", err
	}
	if len(result.Value) == 0 {
		return "", nil
	}
	if len(result.Value) != 1 || !engineID.MatchString(result.Value[0].ID) {
		return "", errors.New("引擎模板映射冲突")
	}
	return result.Value[0].ID, nil
}

// Put 以服务端稳定名称同步模板；远端成功本地失败后可重新查询并覆盖同一模板。
func (e *HTTPEngine) Put(ctx context.Context, key, content string) error {
	id, err := e.find(ctx, key)
	if err != nil {
		return err
	}
	body := map[string]string{"name": key, "engine": "handlebars", "recipe": "html", "content": content}
	method, path := http.MethodPost, "/odata/templates"
	if id != "" {
		method = http.MethodPatch
		path = "/odata/templates('" + id + "')"
	}
	_, _, err = e.call(ctx, method, path, body)
	return err
}

// Delete 删除稳定映射模板，不存在按成功处理。
func (e *HTTPEngine) Delete(ctx context.Context, key string) error {
	id, err := e.find(ctx, key)
	if err != nil || id == "" {
		return err
	}
	_, code, err := e.call(ctx, http.MethodDelete, "/odata/templates('"+id+"')", nil)
	if code == 404 {
		return nil
	}
	return err
}

// Render 只使用服务端模板映射与System授权数据，禁止调用者覆盖模板和配方。
func (e *HTTPEngine) Render(ctx context.Context, key, content string, data Dataset) (string, error) {
	payload, _, err := e.call(ctx, http.MethodPost, "/api/report", map[string]any{"template": map[string]string{"name": key, "content": content, "recipe": "html", "engine": "handlebars"}, "data": data})
	return string(payload), err
}

var templateExpressions = regexp.MustCompile(`\{\{(title|month|#each rows|/each|deptName|totalUsers|newUsers|activeUsers)\}\}`)

func validateTemplate(content string) error {
	if len(content) == 0 || len(content) > 65536 {
		return errors.New("模板应为1–65536字节")
	}
	rest := templateExpressions.ReplaceAllString(content, "")
	if strings.Contains(rest, "{{") || strings.Contains(rest, "}}") || strings.Contains(content, "{{{") {
		return errors.New("模板只允许固定数据字段和each rows")
	}
	if strings.Count(content, "{{#each rows}}") != strings.Count(content, "{{/each}}") || strings.Count(content, "{{#each rows}}") > 1 || (strings.Contains(content, "{{/each}}") && strings.Index(content, "{{/each}}") < strings.Index(content, "{{#each rows}}")) {
		return errors.New("each rows结构无效")
	}
	allowed := map[string]bool{"h1": true, "h2": true, "p": true, "div": true, "span": true, "strong": true, "em": true, "table": true, "thead": true, "tbody": true, "tr": true, "td": true, "th": true, "br": true}
	tokenizer := html.NewTokenizer(strings.NewReader(content))
	for {
		token := tokenizer.Next()
		if token == html.ErrorToken {
			if tokenizer.Err() == io.EOF {
				return nil
			}
			return errors.New("HTML格式无效")
		}
		if token == html.DoctypeToken || token == html.CommentToken {
			return errors.New("模板不允许声明或注释")
		}
		if token == html.StartTagToken || token == html.SelfClosingTagToken || token == html.EndTagToken {
			t := tokenizer.Token()
			if !allowed[t.Data] || len(t.Attr) > 0 {
				return errors.New("仅允许基础文本和表格标签，不允许属性、脚本或外部资源")
			}
		}
	}
}
