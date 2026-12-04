// Package main 编译并校验基于 Proto 契约的统一内网 RPC 授权策略，并支持通过 Nacos CAS 乐观锁同步。
package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/contract"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	defaultNacosRPCGroup    = "BLADE_RPC"
	maxNacosResponseBytes   = 4 << 20
	nacosReadbackTimeout    = 5 * time.Second
	nacosReadbackPollPeriod = 200 * time.Millisecond
)

var validNacosGroupPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

var allServiceProtoFiles = []protoreflect.FileDescriptor{
	aiv1.File_api_proto_ai_v1_ai_proto,
	authv1.File_api_proto_auth_v1_auth_proto,
	commercev1.File_api_proto_commerce_v1_commerce_proto,
	commercev1.File_api_proto_commerce_v1_payment_proto,
	commercev1.File_api_proto_commerce_v1_promo_proto,
	deskv1.File_api_proto_desk_v1_desk_proto,
	fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
	reportv1.File_api_proto_report_v1_report_proto,
	resourcev1.File_api_proto_resource_v1_resource_proto,
	settingsv1.File_api_proto_settings_v1_settings_proto,
	systemv1.File_api_proto_system_v1_system_proto,
	vpnv1.File_api_proto_vpn_v1_vpn_proto,
}

type cliOptions struct {
	check         bool
	write         bool
	publishNacos  bool
	bootstrapPath string
	group         string
	dryRun        bool
	policiesPath  string
	legacyPath    string
}

type nonFailoverError struct {
	err error
}

func (e nonFailoverError) Error() string { return e.err.Error() }
func (e nonFailoverError) Unwrap() error { return e.err }

func main() {
	opts, err := parseCLIOptions(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := runSync(context.Background(), opts, allServiceProtoFiles, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func parseCLIOptions(args []string) (cliOptions, error) {
	var opts cliOptions
	fs := flag.NewFlagSet("sync-rpc-policies", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.BoolVar(&opts.check, "check", false, "编译策略并与 deploy/rpc/policies.json 进行漂移校验")
	fs.BoolVar(&opts.write, "write", false, "编译策略并覆写 deploy/rpc/policies.json")
	fs.BoolVar(&opts.publishNacos, "publish-nacos", false, "通过 Nacos CAS 乐观锁同步 blade-rpc-security.json 中的 Policies")
	fs.StringVar(&opts.bootstrapPath, "f", "", "Nacos 引导配置 YAML 路径")
	fs.StringVar(&opts.group, "group", defaultNacosRPCGroup, "Nacos 目标配置分组")
	fs.BoolVar(&opts.dryRun, "dry-run", false, "仅在 -publish-nacos 模式下输出策略变更摘要而不写入")
	fs.StringVar(&opts.policiesPath, "policies", filepath.Join("deploy", "rpc", "policies.json"), "RPC 策略输出文件路径")
	fs.StringVar(&opts.legacyPath, "legacy", filepath.Join("deploy", "rpc", "policies.legacy.json"), "过渡期存量 RPC 策略文件路径")

	if err := fs.Parse(args); err != nil {
		return cliOptions{}, fmt.Errorf("解析命令行参数失败: %w", err)
	}
	if fs.NArg() > 0 {
		return cliOptions{}, fmt.Errorf("存在未识别的位置参数: %v", fs.Args())
	}
	if err := validateCLIOptions(opts); err != nil {
		return cliOptions{}, err
	}
	return opts, nil
}

func validateCLIOptions(opts cliOptions) error {
	modeCount := 0
	if opts.check {
		modeCount++
	}
	if opts.write {
		modeCount++
	}
	if opts.publishNacos {
		modeCount++
	}
	if modeCount != 1 {
		return errors.New("必须且只能指定 -check、-write 或 -publish-nacos 其中之一")
	}
	if opts.dryRun && !opts.publishNacos {
		return errors.New("-dry-run 仅允许与 -publish-nacos 配合使用")
	}
	if opts.publishNacos {
		if strings.TrimSpace(opts.bootstrapPath) == "" {
			return errors.New("-publish-nacos 模式必须通过 -f 指定 Nacos 引导配置路径")
		}
	} else if strings.TrimSpace(opts.bootstrapPath) != "" {
		return errors.New("-f 仅允许与 -publish-nacos 配合使用")
	}
	if !validNacosGroupPattern.MatchString(opts.group) {
		return fmt.Errorf("无效的 Nacos 分组名称 %q", opts.group)
	}
	if strings.TrimSpace(opts.policiesPath) == "" {
		return errors.New("-policies 路径不能为空")
	}
	return nil
}

func runSync(ctx context.Context, opts cliOptions, files []protoreflect.FileDescriptor, stdout, stderr io.Writer) error {
	if err := validateCLIOptions(opts); err != nil {
		return err
	}
	compiled, canonicalBytes, err := compileFromDescriptorsAndLegacy(files, opts.legacyPath)
	if err != nil {
		return err
	}

	switch {
	case opts.check:
		return runCheckMode(opts.policiesPath, compiled, canonicalBytes, stdout, stderr)
	case opts.write:
		return runWriteMode(opts.policiesPath, compiled, canonicalBytes, stdout)
	case opts.publishNacos:
		return runPublishNacosMode(ctx, opts, compiled, stdout)
	default:
		return errors.New("未知运行模式")
	}
}

func compileFromDescriptorsAndLegacy(files []protoreflect.FileDescriptor, legacyPath string) ([]contract.PolicyRule, []byte, error) {
	var legacy []contract.PolicyRule
	if strings.TrimSpace(legacyPath) != "" {
		rawLegacy, err := os.ReadFile(legacyPath)
		if err != nil {
			if !os.IsNotExist(err) {
				return nil, nil, fmt.Errorf("读取 legacy 策略文件 %q 失败: %w", legacyPath, err)
			}
		} else {
			legacy, err = contract.ParseRPCPolicies(rawLegacy)
			if err != nil {
				return nil, nil, fmt.Errorf("解析 legacy 策略文件 %q 失败: %w", legacyPath, err)
			}
		}
	}

	reg, err := contract.Load(files...)
	if err != nil {
		// 仅在契约过渡期（0 个已标注 service 且存在非空 legacy 策略）允许退回 nil 注册表编译；
		// 任何结构校验错误或 legacy 为空时保持 Fail-Closed。
		if !contract.IsNoAnnotatedServicesError(err) || len(legacy) == 0 {
			return nil, nil, err
		}
		reg = nil
	}

	compiled, err := reg.CompileRPCPolicies(legacy)
	if err != nil {
		return nil, nil, err
	}
	canonicalBytes, err := contract.MarshalRPCPolicies(compiled)
	if err != nil {
		return nil, nil, err
	}
	return compiled, canonicalBytes, nil
}

func runCheckMode(policiesPath string, compiled []contract.PolicyRule, canonicalBytes []byte, stdout, stderr io.Writer) error {
	raw, err := os.ReadFile(policiesPath)
	if err != nil {
		return fmt.Errorf("读取 %s 失败: %w", policiesPath, err)
	}
	current, err := contract.ParseRPCPolicies(raw)
	if err != nil {
		return fmt.Errorf("解析 %s 失败: %w", policiesPath, err)
	}
	diff := contract.DiffRPCPolicies(current, compiled)
	if diff.HasChanges() {
		printPolicyDiff(stderr, diff)
		return fmt.Errorf("%s out of sync (drift detected: added=%d removed=%d changed=%d); run `go run ./scripts/sync-rpc-policies.go -write`",
			policiesPath, len(diff.Added), len(diff.Removed), len(diff.Changed))
	}
	if !bytes.Equal(raw, canonicalBytes) {
		return fmt.Errorf("%s formatting/order drift detected against canonical compiler output; run `go run ./scripts/sync-rpc-policies.go -write`", policiesPath)
	}
	fmt.Fprintf(stdout, "%s 校验通过（无漂移，共 %d 条规则）\n", policiesPath, len(compiled))
	return nil
}

func runWriteMode(policiesPath string, compiled []contract.PolicyRule, canonicalBytes []byte, stdout io.Writer) error {
	if err := os.MkdirAll(filepath.Dir(policiesPath), 0o755); err != nil {
		return fmt.Errorf("创建策略目录失败: %w", err)
	}
	if err := os.WriteFile(policiesPath, canonicalBytes, 0o644); err != nil {
		return fmt.Errorf("写入 %s 失败: %w", policiesPath, err)
	}
	fmt.Fprintf(stdout, "已写入 %s（共 %d 条规则）\n", policiesPath, len(compiled))
	return nil
}

func runPublishNacosMode(ctx context.Context, opts cliOptions, compiled []contract.PolicyRule, stdout io.Writer) error {
	nc, err := pkgconfig.ReadNacosBootstrap(opts.bootstrapPath)
	if err != nil {
		return err
	}
	if len(nc.ServerConfigs) == 0 {
		return errors.New("Nacos 引导配置缺少 ServerConfigs")
	}

	timeout := nc.ClientConfig.TimeoutMs
	if timeout == 0 {
		timeout = 5000
	}
	timeoutDuration := time.Duration(timeout) * time.Millisecond

	var lastErr error
	for _, server := range nc.ServerConfigs {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := syncNacosServer(ctx, timeoutDuration, nc, server, opts.group, compiled, opts.dryRun, stdout)
		if err == nil {
			return nil
		}
		var noFailover nonFailoverError
		if errors.As(err, &noFailover) {
			return noFailover.err
		}
		lastErr = err
	}
	return lastErr
}

func syncNacosServer(
	ctx context.Context,
	timeout time.Duration,
	nc pkgconfig.NacosConfig,
	server pkgconfig.ServerConfig,
	group string,
	compiled []contract.PolicyRule,
	dryRun bool,
	stdout io.Writer,
) error {
	httpClient, base, err := buildNacosServerClient(ctx, timeout, nc.IsDevProfile(), server)
	if err != nil {
		return nonFailoverError{err: err}
	}

	var token string
	if nc.ClientConfig.Username != "" || nc.ClientConfig.Password != "" {
		if nc.ClientConfig.Username == "" || nc.ClientConfig.Password == "" {
			return nonFailoverError{err: errors.New("Nacos 认证用户名与密码必须同时提供")}
		}
		token, err = loginNacosV3(ctx, httpClient, base, nc.ClientConfig.Username, nc.ClientConfig.Password)
		if err != nil {
			return err
		}
	}

	remoteContent, remoteMD5, err := fetchNacosConfigV3(ctx, httpClient, base, token, nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID)
	if err != nil {
		return err
	}

	updatedJSON, remotePolicies, err := replaceRPCSecurityPolicies(remoteContent, compiled)
	if err != nil {
		return nonFailoverError{err: err}
	}

	diff := contract.DiffRPCPolicies(remotePolicies, compiled)
	if dryRun {
		fmt.Fprintf(stdout, "[dry-run] namespace=%s group=%s dataId=%s\n", nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID)
		if !diff.HasChanges() {
			fmt.Fprintln(stdout, "策略无变化（0 条变更）")
			return nil
		}
		printPolicyDiff(stdout, diff)
		printAffectedServices(stdout, diff)
		return nil
	}

	if !diff.HasChanges() {
		fmt.Fprintf(stdout, "Nacos 远端策略已同步且无变更：namespace=%s group=%s dataId=%s（共 %d 条规则）\n",
			nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID, len(compiled))
		return nil
	}

	if err := publishNacosConfigV3(ctx, httpClient, base, token, nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID, string(updatedJSON), remoteMD5); err != nil {
		return nonFailoverError{err: err}
	}

	if err := verifyNacosReadbackV3(ctx, httpClient, base, token, nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID, string(updatedJSON)); err != nil {
		return nonFailoverError{err: err}
	}

	fmt.Fprintf(stdout, "Nacos CAS 同步成功并回读确认：namespace=%s group=%s dataId=%s（新增=%d 移除=%d 变更=%d）\n",
		nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID, len(diff.Added), len(diff.Removed), len(diff.Changed))
	printPolicyDiff(stdout, diff)
	printAffectedServices(stdout, diff)
	return nil
}

func buildNacosServerClient(ctx context.Context, timeout time.Duration, isDev bool, server pkgconfig.ServerConfig) (*http.Client, url.URL, error) {
	scheme := server.Scheme
	if scheme == "" {
		scheme = "http"
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	switch scheme {
	case "https":
	case "http":
		if isDev {
			if err := pkgconfig.ValidateDevPlaintextHost(ctx, server.IPAddr); err != nil {
				return nil, url.URL{}, fmt.Errorf("dev 环境仅允许通过 HTTP 访问回环或私有内网 Nacos: %w", err)
			}
			transport.DialContext = pkgconfig.NewDevPrivateDialContext(&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second})
		} else if !pkgconfig.IsLoopbackHost(server.IPAddr) {
			return nil, url.URL{}, errors.New("非回环地址的 Nacos 服务器必须使用 HTTPS")
		}
	default:
		return nil, url.URL{}, fmt.Errorf("不支持的 Nacos 协议 %q", scheme)
	}
	basePath := strings.TrimRight(server.ContextPath, "/")
	if basePath == "" {
		basePath = "/nacos"
	}
	base := url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(server.IPAddr, strconv.FormatUint(server.Port, 10)),
		Path:   basePath,
	}
	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, base, nil
}

func loginNacosV3(ctx context.Context, client *http.Client, base url.URL, username, password string) (string, error) {
	form := url.Values{
		"username": {username},
		"password": {password},
	}
	endpoint := base.JoinPath("v3/auth/user/login").String()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", errors.New("构造 Nacos 登录请求失败")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	res, err := client.Do(req)
	if err != nil {
		return "", errors.New("连接 Nacos 登录接口失败")
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Nacos 登录失败（HTTP %d）", res.StatusCode)
	}
	var payload struct {
		AccessToken string `json:"accessToken"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, maxNacosResponseBytes)).Decode(&payload); err != nil || payload.AccessToken == "" {
		return "", errors.New("Nacos 登录响应未返回有效令牌")
	}
	return payload.AccessToken, nil
}

func fetchNacosConfigV3(ctx context.Context, client *http.Client, base url.URL, token, namespaceID, group, dataID string) ([]byte, string, error) {
	endpoint := base.JoinPath("v3/admin/cs/config")
	endpoint.RawQuery = url.Values{
		"namespaceId": {namespaceID},
		"groupName":   {group},
		"dataId":      {dataID},
	}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, "", errors.New("构造 Nacos 读取请求失败")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("accessToken", token)
	}

	res, err := client.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("读取 Nacos 配置 %s 失败", dataID)
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("读取 Nacos 配置 %s 失败（HTTP %d）", dataID, res.StatusCode)
	}
	var result struct {
		Code *int `json:"code"`
		Data struct {
			Content string `json:"content"`
			MD5     string `json:"md5"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, maxNacosResponseBytes)).Decode(&result); err != nil {
		return nil, "", fmt.Errorf("解析 Nacos 配置 %s 响应失败", dataID)
	}
	if result.Code == nil || *result.Code != 0 || strings.TrimSpace(result.Data.Content) == "" {
		return nil, "", fmt.Errorf("Nacos 配置 %s 不存在或内容为空（namespace=%s group=%s）", dataID, namespaceID, group)
	}

	digest := strings.TrimSpace(result.Data.MD5)
	if digest == "" {
		sum := md5.Sum([]byte(result.Data.Content))
		digest = hex.EncodeToString(sum[:])
	}
	return []byte(result.Data.Content), digest, nil
}

func publishNacosConfigV3(ctx context.Context, client *http.Client, base url.URL, token, namespaceID, group, dataID, content, casMD5 string) error {
	endpoint := base.JoinPath("v3/admin/cs/config").String()
	form := url.Values{
		"namespaceId": {namespaceID},
		"groupName":   {group},
		"dataId":      {dataID},
		"content":     {content},
		"type":        {"json"},
		"casMd5":      {casMD5},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return errors.New("构造 Nacos 发布请求失败")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("accessToken", token)
	}

	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("提交 Nacos CAS 发布请求失败（dataId=%s）", dataID)
	}
	defer res.Body.Close()

	var result struct {
		Code *int `json:"code"`
		Data bool `json:"data"`
	}
	_ = json.NewDecoder(io.LimitReader(res.Body, maxNacosResponseBytes)).Decode(&result)

	if res.StatusCode == http.StatusConflict || (result.Code != nil && *result.Code == 20004) {
		return fmt.Errorf("Nacos CAS 乐观锁冲突，远端 %s 已被修改，拒绝覆盖（namespace=%s group=%s）", dataID, namespaceID, group)
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("发布 Nacos 配置 %s 失败（HTTP %d）", dataID, res.StatusCode)
	}
	if result.Code == nil || *result.Code != 0 || !result.Data {
		return fmt.Errorf("Nacos CAS 发布 %s 被拒绝（namespace=%s group=%s）", dataID, namespaceID, group)
	}
	return nil
}

func verifyNacosReadbackV3(ctx context.Context, client *http.Client, base url.URL, token, namespaceID, group, dataID, expected string) error {
	verifyCtx, cancel := context.WithTimeout(ctx, nacosReadbackTimeout)
	defer cancel()

	for {
		actualBytes, _, err := fetchNacosConfigV3(verifyCtx, client, base, token, namespaceID, group, dataID)
		if err == nil && string(actualBytes) == expected {
			return nil
		}
		timer := time.NewTimer(nacosReadbackPollPeriod)
		select {
		case <-verifyCtx.Done():
			timer.Stop()
			return fmt.Errorf("Nacos 配置 %s 发布后的回读一致性校验超时（namespace=%s group=%s）", dataID, namespaceID, group)
		case <-timer.C:
		}
	}
}

type jsonKV struct {
	key string
	raw json.RawMessage
}

// replaceRPCSecurityPolicies 通过流式 JSON 解码保留顶层键顺序与 CA/Issuer/Clients 原始字节，仅替换 Policies 字段。
func replaceRPCSecurityPolicies(remoteJSON []byte, compiled []contract.PolicyRule) ([]byte, []contract.PolicyRule, error) {
	dec := json.NewDecoder(bytes.NewReader(remoteJSON))
	tok, err := dec.Token()
	if err != nil {
		return nil, nil, errors.New("远端 blade-rpc-security.json 不是有效的 JSON")
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, nil, errors.New("远端 blade-rpc-security.json 顶层必须为 JSON 对象")
	}

	entries := make([]jsonKV, 0, 4)
	seenKeys := make(map[string]struct{})
	policiesIdx := -1

	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, nil, errors.New("解析远端 blade-rpc-security.json 字段名失败")
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, nil, errors.New("远端 blade-rpc-security.json 对象键名无效")
		}
		if _, dup := seenKeys[key]; dup {
			return nil, nil, fmt.Errorf("远端 blade-rpc-security.json 包含重复顶层键 %q", key)
		}
		seenKeys[key] = struct{}{}

		var rawVal json.RawMessage
		if err := dec.Decode(&rawVal); err != nil {
			return nil, nil, fmt.Errorf("解析远端 blade-rpc-security.json 键 %q 的值失败", key)
		}
		if key == "Policies" {
			policiesIdx = len(entries)
		}
		entries = append(entries, jsonKV{key: key, raw: rawVal})
	}

	endTok, err := dec.Token()
	if err != nil {
		return nil, nil, errors.New("远端 blade-rpc-security.json 缺少结束花括号")
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return nil, nil, errors.New("远端 blade-rpc-security.json 结构无效")
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, nil, errors.New("远端 blade-rpc-security.json 必须仅包含单个 JSON 文档")
	}

	var remotePolicies []contract.PolicyRule
	if policiesIdx >= 0 {
		parsed, err := contract.ParseRPCPolicies(entries[policiesIdx].raw)
		if err != nil {
			return nil, nil, fmt.Errorf("解析远端 Policies 字段失败: %w", err)
		}
		remotePolicies = parsed
	}

	normalized := make([]contract.PolicyRule, len(compiled))
	for i, r := range compiled {
		methods := slices.Clone(r.Methods)
		if methods == nil {
			methods = []string{}
		}
		callers := slices.Clone(r.Callers)
		if callers == nil {
			callers = []string{}
		}
		normalized[i] = contract.PolicyRule{
			Target:   r.Target,
			Methods:  methods,
			Scope:    r.Scope,
			Callers:  callers,
			Identity: r.Identity,
		}
	}
	encodedPolicies, err := json.Marshal(normalized)
	if err != nil {
		return nil, nil, errors.New("序列化编译后 Policies 失败")
	}

	if policiesIdx >= 0 {
		entries[policiesIdx].raw = json.RawMessage(encodedPolicies)
	} else {
		entries = append(entries, jsonKV{
			key: "Policies",
			raw: json.RawMessage(encodedPolicies),
		})
	}

	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, kv := range entries {
		if i > 0 {
			buf.WriteByte(',')
		}
		keyBytes, err := json.Marshal(kv.key)
		if err != nil {
			return nil, nil, errors.New("编码顶层 JSON 键名失败")
		}
		buf.Write(keyBytes)
		buf.WriteByte(':')
		buf.Write(bytes.TrimSpace(kv.raw))
	}
	buf.WriteByte('}')
	return buf.Bytes(), remotePolicies, nil
}

func printPolicyDiff(w io.Writer, diff contract.PolicyDiff) {
	for _, r := range diff.Removed {
		fmt.Fprintf(w, "- target=%s methods=%v scope=%s callers=%v identity=%s\n",
			r.Target, r.Methods, r.Scope, r.Callers, r.Identity)
	}
	for _, r := range diff.Added {
		fmt.Fprintf(w, "+ target=%s methods=%v scope=%s callers=%v identity=%s\n",
			r.Target, r.Methods, r.Scope, r.Callers, r.Identity)
	}
	for _, ch := range diff.Changed {
		fmt.Fprintf(w, "~ target=%s methods=%v scope=%s->%s callers=%v->%v identity=%s->%s\n",
			ch.After.Target, ch.After.Methods,
			ch.Before.Scope, ch.After.Scope,
			ch.Before.Callers, ch.After.Callers,
			ch.Before.Identity, ch.After.Identity)
	}
}

func printAffectedServices(w io.Writer, diff contract.PolicyDiff) {
	if len(diff.AllServices) == 0 {
		return
	}
	fmt.Fprintf(w, "受影响需滚动重启服务（静态启动加载生效）: %s\n", strings.Join(diff.AllServices, ", "))
	fmt.Fprintf(w, "  - 受影响 target 服务: %s\n", strings.Join(diff.Targets, ", "))
	fmt.Fprintf(w, "  - 受影响 callers 服务: %s\n", strings.Join(diff.Callers, ", "))
}
