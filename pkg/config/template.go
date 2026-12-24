package config

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

const (
	serviceTemplateSuffix = "-api.yaml"
	maxYAMLScanDepth      = 16
)

var errYAMLScanDepthExceeded = errors.New("YAML 嵌套或别名深度超过安全上限，拒绝跳过零密钥检查")

// forbiddenNacosSecretKeySet 定义禁止在 Nacos DEFAULT_GROUP 模板中出现非空值的敏感键（小写形式）。
var forbiddenNacosSecretKeySet = map[string]struct{}{
	"dsn":             {},
	"pass":            {},
	"password":        {},
	"accesssecret":    {},
	"accesskey":       {},
	"clientsecretkey": {},
	"csrfsecret":      {},
	"cryptomasterkey": {},
	"hmacsecret":      {},
	"cardkeys":        {},
	"cardhashkey":     {},
	"keyring":         {},
	"keys":            {},
	"keyringjson":     {},
	"paymentkeyring":  {},
	"secretkey":       {},
}

// RenderedNacosConfig 表示由 base/ 与 overlays/<env>/ 合成后的单份待发布 Nacos 配置。
type RenderedNacosConfig struct {
	Env           string   // "dev" | "compose" | "prod"
	Profile       string   // "dev" | "prod"
	DataID        string   // 如 blade-common.yaml / blade-common-dev.yaml / system-api-dev.yaml
	Service       string   // 公共层为空；服务层为逻辑服务名（如 "system"）
	SharedConfigs []string // 服务层固定 ["blade-common.yaml", "blade-common-{profile}.yaml"]；公共层为空
	Content       string   // 规范化后的 YAML 文本（UTF-8、LF 换行、末尾换行）
	HasOverlay    bool     // 是否合并了环境 overlay 文件
}

// ExpectedProfileForEnv 返回模板环境对应的强制运行 Profile。
// 映射规则：dev -> dev、compose -> dev、prod -> prod。
func ExpectedProfileForEnv(env string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(env)) {
	case "dev", "compose":
		return ProfileDev, nil
	case "prod":
		return ProfileProd, nil
	default:
		return "", fmt.Errorf("无效的 Nacos 模板环境 %q（仅允许 dev、compose、prod）", env)
	}
}

func resolveTemplateEnvAndProfile(env, profile string) (string, string, error) {
	normalizedEnv := strings.ToLower(strings.TrimSpace(env))
	expectedProfile, err := ExpectedProfileForEnv(normalizedEnv)
	if err != nil {
		return "", "", err
	}
	if strings.TrimSpace(profile) != "" {
		parsed, err := ParseProfile(profile)
		if err != nil {
			return "", "", err
		}
		if parsed != expectedProfile {
			return "", "", fmt.Errorf("Nacos 模板环境 %q 要求 profile 为 %q，实际传入 %q", normalizedEnv, expectedProfile, parsed)
		}
	}
	return normalizedEnv, expectedProfile, nil
}

// RenderNacosTemplates 将 nacosRoot 下 base/ 与 overlays/<env>/ 模板合成为确定顺序的待发布配置列表。
// 输出顺序：blade-common.yaml -> blade-common-{profile}.yaml -> 按逻辑服务名字母序排列的 <service>-api-{profile}.yaml。
func RenderNacosTemplates(nacosRoot, env, profile string) ([]RenderedNacosConfig, error) {
	normalizedEnv, expectedProfile, err := resolveTemplateEnvAndProfile(env, profile)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(nacosRoot) == "" {
		return nil, errors.New("Nacos 模板根目录不能为空")
	}

	baseDir := filepath.Join(nacosRoot, "base")
	overlayDir := filepath.Join(nacosRoot, "overlays", normalizedEnv)

	baseEntries, err := readTemplateDirEntries(baseDir, "base")
	if err != nil {
		return nil, err
	}
	overlayEntries, err := readTemplateDirEntries(overlayDir, "overlays/"+normalizedEnv)
	if err != nil {
		return nil, err
	}

	var hasBaseCommon bool
	baseServices := make(map[string]string)
	for _, entry := range baseEntries {
		name := entry.Name()
		if entry.IsDir() {
			return nil, fmt.Errorf("base 目录禁止包含子目录 %q", name)
		}
		if name == SharedServiceDataID {
			hasBaseCommon = true
			continue
		}
		service, ok := parseServiceTemplateFilename(name)
		if !ok {
			return nil, fmt.Errorf("base 目录包含未知或非法文件 %q", name)
		}
		baseServices[service] = filepath.Join(baseDir, name)
	}
	if !hasBaseCommon {
		return nil, fmt.Errorf("缺少必需的基线公共配置 base/%s", SharedServiceDataID)
	}

	var hasOverlayCommon bool
	overlayServices := make(map[string]string)
	for _, entry := range overlayEntries {
		name := entry.Name()
		if entry.IsDir() {
			return nil, fmt.Errorf("overlays/%s 目录禁止包含子目录 %q", normalizedEnv, name)
		}
		if name == SharedServiceDataID {
			hasOverlayCommon = true
			continue
		}
		service, ok := parseServiceTemplateFilename(name)
		if !ok {
			return nil, fmt.Errorf("overlays/%s 目录包含未知或非法文件 %q", normalizedEnv, name)
		}
		if _, exists := baseServices[service]; !exists {
			return nil, fmt.Errorf("overlays/%s 包含孤儿配置 %q（base/ 中不存在对应服务模板）", normalizedEnv, name)
		}
		overlayServices[service] = filepath.Join(overlayDir, name)
	}
	if !hasOverlayCommon {
		return nil, fmt.Errorf("缺少必需的环境公共配置 overlays/%s/%s", normalizedEnv, SharedServiceDataID)
	}

	baseCommon, err := readAndValidateYAMLTemplate(filepath.Join(baseDir, SharedServiceDataID), "base/"+SharedServiceDataID)
	if err != nil {
		return nil, err
	}
	overlayCommon, err := readAndValidateYAMLTemplate(
		filepath.Join(overlayDir, SharedServiceDataID),
		"overlays/"+normalizedEnv+"/"+SharedServiceDataID,
	)
	if err != nil {
		return nil, err
	}

	sharedProfileID := SharedProfileDataID(expectedProfile)
	rendered := make([]RenderedNacosConfig, 0, len(baseServices)+2)
	rendered = append(rendered,
		RenderedNacosConfig{
			Env:        normalizedEnv,
			Profile:    expectedProfile,
			DataID:     SharedServiceDataID,
			Content:    baseCommon,
			HasOverlay: false,
		},
		RenderedNacosConfig{
			Env:        normalizedEnv,
			Profile:    expectedProfile,
			DataID:     sharedProfileID,
			Content:    overlayCommon,
			HasOverlay: true,
		},
	)

	serviceNames := make([]string, 0, len(baseServices))
	for svc := range baseServices {
		serviceNames = append(serviceNames, svc)
	}
	sort.Strings(serviceNames)

	for _, svc := range serviceNames {
		baseContent, err := readAndValidateYAMLTemplate(baseServices[svc], "base/"+svc+serviceTemplateSuffix)
		if err != nil {
			return nil, err
		}
		content := baseContent
		hasOverlay := false
		if overlayPath, exists := overlayServices[svc]; exists {
			overlayContent, err := readAndValidateYAMLTemplate(overlayPath, "overlays/"+normalizedEnv+"/"+svc+serviceTemplateSuffix)
			if err != nil {
				return nil, err
			}
			merged, err := MergeYAMLConfigs(baseContent, overlayContent)
			if err != nil {
				return nil, fmt.Errorf("合并服务 %s 的 %s 环境配置失败", svc, normalizedEnv)
			}
			content = normalizeYAMLContent(string(merged))
			if err := validateNonEmptyYAMLMapping(content); err != nil {
				return nil, fmt.Errorf("合并后的服务 %s 配置无效: %w", svc, err)
			}
			hasOverlay = true
		}
		rendered = append(rendered, RenderedNacosConfig{
			Env:           normalizedEnv,
			Profile:       expectedProfile,
			DataID:        ServiceProfileDataID(svc, expectedProfile),
			Service:       svc,
			SharedConfigs: []string{SharedServiceDataID, sharedProfileID},
			Content:       content,
			HasOverlay:    hasOverlay,
		})
	}
	return rendered, nil
}

// RenderServiceNacosConfig 合成并返回指定逻辑服务在目标环境下的 Nacos 配置。
func RenderServiceNacosConfig(nacosRoot, env, profile, serviceName string) (RenderedNacosConfig, error) {
	svc := strings.TrimSpace(serviceName)
	if !IsValidServiceName(svc) {
		return RenderedNacosConfig{}, fmt.Errorf("无效的逻辑服务名 %q", serviceName)
	}
	items, err := RenderNacosTemplates(nacosRoot, env, profile)
	if err != nil {
		return RenderedNacosConfig{}, err
	}
	for _, item := range items {
		if item.Service == svc {
			return item, nil
		}
	}
	return RenderedNacosConfig{}, fmt.Errorf("环境 %q 中未找到服务 %q 的 Nacos 配置模板", env, svc)
}

// RenderServiceNacosMemoryClient 合成指定环境与逻辑服务的 Nacos 分层配置，
// 返回仅包含公共配置集（blade-common.yaml、blade-common-{profile}.yaml）与该服务专属配置集的 MemoryNacosClient。
func RenderServiceNacosMemoryClient(nacosRoot, env, profile, serviceName string) (*MemoryNacosClient, RenderedNacosConfig, error) {
	svc := strings.TrimSpace(serviceName)
	if !IsValidServiceName(svc) {
		return nil, RenderedNacosConfig{}, fmt.Errorf("无效的逻辑服务名 %q", serviceName)
	}
	items, err := RenderNacosTemplates(nacosRoot, env, profile)
	if err != nil {
		return nil, RenderedNacosConfig{}, err
	}
	configs := make(map[string]string, 3)
	var serviceCfg RenderedNacosConfig
	var found bool
	for _, item := range items {
		if item.Service == "" {
			configs[DefaultGroup+":"+item.DataID] = item.Content
			continue
		}
		if item.Service == svc {
			configs[DefaultGroup+":"+item.DataID] = item.Content
			serviceCfg = item
			found = true
		}
	}
	if !found {
		return nil, RenderedNacosConfig{}, fmt.Errorf("环境 %q 中未找到服务 %q 的 Nacos 配置模板", env, svc)
	}
	return NewMemoryNacosClient(configs), serviceCfg, nil
}

// FindForbiddenNacosSecretKeys 递归扫描 YAML 文档（大小写无关匹配键名），
// 返回所有包含非空值（非空标量、非空 map 或非空序列）的禁止敏感键点分路径（字典序）。
// 返回结果与错误消息均不包含任何敏感值内容；嵌套或别名深度超过上限时 Fail-Closed 返回错误。
func FindForbiddenNacosSecretKeys(yamlContent string) ([]string, error) {
	if strings.TrimSpace(yamlContent) == "" {
		return nil, nil
	}
	dec := yaml.NewDecoder(strings.NewReader(yamlContent))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return nil, errors.New("YAML 解析失败，无法执行零密钥检查")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("YAML 配置只能包含一个文档，无法执行零密钥检查")
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 {
		return nil, nil
	}

	foundSet := make(map[string]struct{})
	if err := scanForbiddenSecretNode(doc.Content[0], "", 0, foundSet); err != nil {
		return nil, err
	}
	if len(foundSet) == 0 {
		return nil, nil
	}
	paths := make([]string, 0, len(foundSet))
	for p := range foundSet {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return paths, nil
}

func scanForbiddenSecretNode(node *yaml.Node, prefix string, depth int, found map[string]struct{}) error {
	if node == nil {
		return nil
	}
	if depth > maxYAMLScanDepth {
		return errYAMLScanDepthExceeded
	}
	if node.Kind == yaml.AliasNode {
		return scanForbiddenSecretNode(node.Alias, prefix, depth+1, found)
	}
	switch node.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			keyNode := node.Content[i]
			valNode := node.Content[i+1]
			key := keyNode.Value
			path := key
			if prefix != "" {
				path = prefix + "." + key
			}
			if _, forbidden := forbiddenNacosSecretKeySet[strings.ToLower(strings.TrimSpace(key))]; forbidden {
				nonEmpty, err := isNonEmptyYAMLValue(valNode, depth+1)
				if err != nil {
					return err
				}
				if nonEmpty {
					found[path] = struct{}{}
				}
				continue
			}
			if err := scanForbiddenSecretNode(valNode, path, depth+1, found); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for i, item := range node.Content {
			itemPrefix := fmt.Sprintf("%s[%d]", prefix, i)
			if err := scanForbiddenSecretNode(item, itemPrefix, depth+1, found); err != nil {
				return err
			}
		}
	}
	return nil
}

func isNonEmptyYAMLValue(node *yaml.Node, depth int) (bool, error) {
	if node == nil {
		return false, nil
	}
	if depth > maxYAMLScanDepth {
		return false, errYAMLScanDepthExceeded
	}
	if node.Kind == yaml.AliasNode {
		return isNonEmptyYAMLValue(node.Alias, depth+1)
	}
	switch node.Kind {
	case yaml.ScalarNode:
		if node.Tag == "!!null" {
			return false, nil
		}
		return strings.TrimSpace(node.Value) != "", nil
	case yaml.MappingNode:
		return len(node.Content) > 0, nil
	case yaml.SequenceNode:
		return len(node.Content) > 0, nil
	default:
		return false, nil
	}
}

func readTemplateDirEntries(dir, label string) ([]os.DirEntry, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("模板目录 %s 不存在或不可访问", label)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("模板路径 %s 不是目录", label)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("读取模板目录 %s 失败", label)
	}
	return entries, nil
}

func parseServiceTemplateFilename(filename string) (string, bool) {
	if !strings.HasSuffix(filename, serviceTemplateSuffix) {
		return "", false
	}
	service := strings.TrimSuffix(filename, serviceTemplateSuffix)
	if !IsValidServiceName(service) {
		return "", false
	}
	return service, true
}

func readAndValidateYAMLTemplate(path, label string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("读取模板文件 %s 失败", label)
	}
	if !utf8.Valid(raw) {
		return "", fmt.Errorf("模板文件 %s 不是有效的 UTF-8 文本", label)
	}
	content := normalizeYAMLContent(string(raw))
	if err := validateNonEmptyYAMLMapping(content); err != nil {
		return "", fmt.Errorf("模板文件 %s 无效: %w", label, err)
	}
	return content, nil
}

func validateNonEmptyYAMLMapping(content string) error {
	if strings.TrimSpace(content) == "" {
		return errors.New("配置必须为非空 YAML 对象")
	}
	dec := yaml.NewDecoder(strings.NewReader(content))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return errors.New("YAML 语法无效")
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("配置只能包含一个 YAML 文档")
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return errors.New("配置根节点必须为 YAML 映射对象")
	}
	var m map[string]any
	if err := doc.Decode(&m); err != nil {
		return errors.New("YAML 映射对象无效")
	}
	if len(m) == 0 {
		return errors.New("配置不能为空 YAML 对象")
	}
	return nil
}

func normalizeYAMLContent(raw string) string {
	s := strings.ReplaceAll(raw, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = strings.TrimRight(s, "\n")
	if s == "" {
		return ""
	}
	return s + "\n"
}
