// Package fulfillment 从一份部署声明生成 Commerce 注册与 VPN 内网履约配置。
package fulfillment

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

type declaration struct {
	Provider     string   `yaml:"provider"`
	Name         string   `yaml:"name"`
	Tenants      []string `yaml:"tenant_ids"`
	SalesEnabled *bool    `yaml:"sales_enabled"`
	Timeout      int64    `yaml:"timeout_ms"`
}

type commerceRegistration struct {
	Name         string    `yaml:"Name"`
	RPC          rpcTarget `yaml:"RPC"`
	TenantIDs    []string  `yaml:"TenantIDs"`
	SalesEnabled bool      `yaml:"SalesEnabled"`
}

type rpcTarget struct {
	Timeout int64 `yaml:"Timeout"`
}

type vpnReceiver struct {
	TenantIDs []string `yaml:"TenantIDs"`
}

// Main 是履约配置生成 CLI 的主入口。
func Main() {
	spec := flag.String("spec", "", "VPN 履约部署声明")
	commerce := flag.String("commerce", "", "当前 Commerce 服务 YAML")
	vpn := flag.String("vpn", "", "当前 VPN 服务 YAML")
	out := flag.String("out", "", "输出目录，须为新目录；留空仅显示差异")
	flag.Parse()

	if err := Run(*spec, *commerce, *vpn, *out, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Run 执行履约声明解析、前置校验与差异输出/写入。
func Run(specFile, commerceFile, vpnFile, out string, preview io.Writer) error {
	specData, err := os.ReadFile(specFile)
	if err != nil {
		return errors.New("无法读取履约声明")
	}
	spec, err := parseDeclaration(specData)
	if err != nil {
		return err
	}
	commerce, err := loadMapping(commerceFile)
	if err != nil {
		return errors.New("无法读取 Commerce 配置")
	}
	vpn, err := loadMapping(vpnFile)
	if err != nil {
		return errors.New("无法读取 VPN 配置")
	}
	if err := preflight(spec, commerce, vpn); err != nil {
		return err
	}
	providers := field(commerce, "FulfillmentProviders")
	if providers == nil {
		providers = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		setField(commerce, "FulfillmentProviders", providers)
	}
	if providers.Kind != yaml.MappingNode {
		return errors.New("Commerce.FulfillmentProviders 须为映射")
	}
	if providers.Anchor != "" || validateKeys(providers) != nil {
		return errors.New("请先展开 Commerce.FulfillmentProviders 的 YAML 锚点和合并键，并检查重复键")
	}
	registration := commerceRegistration{spec.Name, rpcTarget{spec.Timeout}, spec.Tenants, *spec.SalesEnabled}
	receiver := vpnReceiver{spec.Tenants}
	if old := field(providers, spec.Provider); old != nil {
		removeFields(old, "Credential", "CredentialFile")
		removeFields(field(old, "RPC"), "Target")
	}
	removeFields(field(vpn, "CommerceFulfillment"), "ListenOn", "Credential", "CredentialFile")
	removeFields(field(commerce, "Settings"), "Caller", "Credential", "CredentialFile")
	removeFields(field(vpn, "Settings"), "Caller", "Credential", "CredentialFile")
	for _, change := range []struct {
		parent *yaml.Node
		key    string
		path   string
		value  any
	}{
		{providers, spec.Provider, "Commerce.FulfillmentProviders.vpn", registration},
		{vpn, "CommerceFulfillment", "VPN.CommerceFulfillment", receiver},
		{commerce, "Settings", "Commerce.Settings", struct{}{}},
		{vpn, "Settings", "VPN.Settings", struct{}{}},
	} {
		if err := writeChange(preview, change.parent, change.key, change.path, change.value); err != nil {
			return err
		}
	}
	if out == "" {
		return nil
	}
	return writeConfigs(out, commerceFile, vpnFile, commerce, vpn)
}

var tenantID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,12}$`)

func parseDeclaration(data []byte) (declaration, error) {
	var spec declaration
	if err := readYAML(data, &spec); err != nil {
		return spec, errors.New("履约声明格式无效或包含未知字段")
	}
	if spec.Provider != "vpn" || strings.TrimSpace(spec.Name) == "" || spec.SalesEnabled == nil ||
		spec.Timeout < 1 || spec.Timeout > 15000 || len(spec.Tenants) == 0 {
		return spec, errors.New("请声明 vpn、显示名称、授权租户、销售开关及有效的 RPC 超时")
	}
	seen := make(map[string]bool)
	for _, id := range spec.Tenants {
		if !tenantID.MatchString(id) || seen[id] {
			return spec, errors.New("授权租户无效或重复")
		}
		seen[id] = true
	}
	return spec, nil
}

func preflight(spec declaration, commerce, vpn *yaml.Node) error {
	if !slices.Contains(spec.Tenants, scalar(commerce, "OperatingTenantID")) {
		return errors.New("履约授权须包含 Commerce 的经营租户")
	}
	for _, name := range []string{"Enabled", "InventoryEnabled", "AccountWritesEnabled"} {
		var enabled bool
		if setting := field(vpn, name); setting == nil || setting.Decode(&enabled) != nil || !enabled {
			return fmt.Errorf("VPN 须先开启 %s", name)
		}
	}
	store := field(vpn, "PanelStore")
	if store == nil || strings.TrimSpace(scalar(store, "KeyFile")) == "" {
		return errors.New("VPN 须先配置 PanelStore 的密钥文件")
	}
	if originsNode := field(store, "AllowedOrigins"); originsNode != nil {
		var origins []string
		if originsNode.Decode(&origins) != nil {
			return errors.New("VPN PanelStore.AllowedOrigins 须为字符串列表")
		}
	}
	if _, _, ok := splitAddress(scalar(field(vpn, "RpcServer"), "ListenOn"), true); !ok {
		return errors.New("VPN 主 RPC 监听地址无效")
	}
	return nil
}

func splitAddress(value string, listen bool) (string, int, bool) {
	host, port, err := net.SplitHostPort(value)
	n, portErr := strconv.Atoi(port)
	return strings.ToLower(host), n, err == nil && portErr == nil && n > 0 && n <= 65535 &&
		(listen || !wildcard(host)) && !strings.ContainsAny(host, "/?#@ \t\r\n")
}

func wildcard(host string) bool { return host == "" || host == "0.0.0.0" || host == "::" }

func readYAML(data []byte, out any) error {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("仅支持单文档 YAML")
	}
	return nil
}

func loadMapping(path string) (*yaml.Node, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc yaml.Node
	if err := readYAML(data, &doc); err != nil {
		return nil, err
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("配置须为 YAML 映射")
	}
	root := doc.Content[0]
	if err := validateKeys(root); err != nil {
		return nil, err
	}
	return root, nil
}

func validateKeys(node *yaml.Node) error {
	keys := make(map[string]bool)
	for i := 0; i < len(node.Content); i += 2 {
		key := strings.ToLower(node.Content[i].Value)
		if node.Content[i].Kind != yaml.ScalarNode || key == "<<" || keys[key] {
			return errors.New("配置包含重复键或 YAML 合并键")
		}
		keys[key] = true
	}
	return nil
}

func field(parent *yaml.Node, name string) *yaml.Node {
	if parent == nil || parent.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i < len(parent.Content); i += 2 {
		if strings.EqualFold(parent.Content[i].Value, name) {
			return parent.Content[i+1]
		}
	}
	return nil
}

func scalar(node *yaml.Node, key string) string {
	if value := field(node, key); value != nil && value.Kind == yaml.ScalarNode {
		return value.Value
	}
	return ""
}

func setField(parent *yaml.Node, key string, value *yaml.Node) {
	if current := field(parent, key); current != nil {
		*current = *value
		return
	}
	parent.Content = append(parent.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, value)
}

func removeFields(parent *yaml.Node, names ...string) {
	if parent == nil || parent.Kind != yaml.MappingNode {
		return
	}
	for i := len(parent.Content) - 2; i >= 0; i -= 2 {
		if slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(parent.Content[i].Value, name) }) {
			parent.Content = slices.Delete(parent.Content, i, i+2)
		}
	}
}

func writeChange(w io.Writer, parent *yaml.Node, key, path string, value any) error {
	var next yaml.Node
	if err := next.Encode(value); err != nil {
		return err
	}
	want, err := yaml.Marshal(&next)
	if err != nil {
		return err
	}
	action := "新增"
	if current := field(parent, key); current != nil {
		old, err := yaml.Marshal(current)
		if err != nil {
			return err
		}
		if err := mergeFields(current, &next); err != nil {
			return fmt.Errorf("%s 须为独立 YAML 配置", path)
		}
		got, err := yaml.Marshal(current)
		if err != nil {
			return err
		}
		action = "更新"
		if bytes.Equal(old, got) {
			action = "一致"
		}
	} else {
		setField(parent, key, &next)
	}
	_, err = fmt.Fprintf(w, "%s %s\n%s", action, path, want)
	return err
}

func mergeFields(current, next *yaml.Node) error {
	if current.Anchor != "" || current.Alias != nil {
		return errors.New("履约配置包含 YAML 锚点或别名")
	}
	if next.Kind != yaml.MappingNode || current.Kind != yaml.MappingNode {
		if slices.ContainsFunc(current.Content, func(node *yaml.Node) bool { return node.Anchor != "" }) {
			return errors.New("履约配置包含 YAML 锚点")
		}
		comment := current.LineComment
		*current = *next
		current.LineComment = comment
		return nil
	}
	if err := validateKeys(current); err != nil {
		return err
	}
	for i := 0; i < len(next.Content); i += 2 {
		key, value := next.Content[i].Value, next.Content[i+1]
		if existing := field(current, key); existing != nil {
			if err := mergeFields(existing, value); err != nil {
				return err
			}
		} else {
			setField(current, key, value)
		}
	}
	return nil
}

func writeConfigs(out, commerceFile, vpnFile string, commerce, vpn *yaml.Node) error {
	if strings.EqualFold(filepath.Base(commerceFile), filepath.Base(vpnFile)) {
		return errors.New("两个服务配置文件名须不同")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		return errors.New("输出目录须为可创建的新目录")
	}
	written := []string{}
	var success bool
	defer func() {
		if !success {
			for _, path := range written {
				_ = os.Remove(path)
			}
			_ = os.Remove(out)
		}
	}()
	for _, entry := range []struct {
		name string
		node *yaml.Node
	}{{commerceFile, commerce}, {vpnFile, vpn}} {
		data, err := yaml.Marshal(entry.node)
		if err != nil {
			return err
		}
		path := filepath.Join(out, filepath.Base(entry.name))
		written = append(written, path)
		if err := os.WriteFile(path, data, 0600); err != nil {
			return errors.New("无法写入服务配置副本")
		}
	}
	success = true
	return nil
}
