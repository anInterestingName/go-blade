// Package syncrpcpolicies 编译并校验基于 Proto 契约的统一内网 RPC 授权策略，并支持通过 Nacos CAS 乐观锁同步。
package syncrpcpolicies

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	apiproto "github.com/go-blade/api/proto"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/nacosv3"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	defaultNacosRPCGroup    = "BLADE_RPC"
	maxNacosResponseBytes   = nacosv3.DefaultMaxBodyBytes
	nacosReadbackTimeout    = nacosv3.DefaultReadbackTimeout
	nacosReadbackPollPeriod = nacosv3.DefaultReadbackPollInterval
)

var validNacosGroupPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

type cliOptions struct {
	check         bool
	write         bool
	publishNacos  bool
	bootstrapPath string
	group         string
	dryRun        bool
	policiesPath  string
}

type nonFailoverError struct {
	err error
}

func (e nonFailoverError) Error() string { return e.err.Error() }
func (e nonFailoverError) Unwrap() error { return e.err }

// Main 是 RPC 授权策略编译、漂移门禁与 Nacos 同步 CLI 的主入口。
func Main() {
	opts, err := parseCLIOptions(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := runSync(context.Background(), opts, apiproto.AllProtoFiles(), os.Stdout, os.Stderr); err != nil {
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
	compiled, canonicalBytes, err := compileFromDescriptors(files)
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

func compileFromDescriptors(files []protoreflect.FileDescriptor) ([]contract.PolicyRule, []byte, error) {
	reg, err := contract.Load(files...)
	if err != nil {
		return nil, nil, err
	}

	compiled, err := reg.CompileRPCPolicies(nil)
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
	ep := nacosv3.ServerEndpoint{
		Scheme:      server.Scheme,
		IPAddr:      server.IPAddr,
		Port:        server.Port,
		ContextPath: server.ContextPath,
	}
	clientOpts := nacosv3.ClientOptions{
		IsDev:        nc.IsDevProfile(),
		Timeout:      timeout,
		MaxBodyBytes: maxNacosResponseBytes,
	}
	httpClient, base, err := nacosv3.BuildHTTPClient(ctx, ep, clientOpts)
	if err != nil {
		return nonFailoverError{err: err}
	}

	var token string
	if nc.ClientConfig.Username != "" || nc.ClientConfig.Password != "" {
		if nc.ClientConfig.Username == "" || nc.ClientConfig.Password == "" {
			return nonFailoverError{err: errors.New("Nacos 认证用户名与密码必须同时提供")}
		}
		token, err = nacosv3.Login(ctx, httpClient, base, nc.ClientConfig.Username, nc.ClientConfig.Password, maxNacosResponseBytes)
		if err != nil {
			return err
		}
	}
	sess := nacosv3.NewSession(httpClient, base, token, maxNacosResponseBytes)

	remoteContent, remoteMD5, found, err := sess.GetAdminConfig(ctx, nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("Nacos 配置 %s 不存在或内容为空（namespace=%s group=%s）", pkgconfig.RPCSecurityDataID, nc.ClientConfig.NamespaceID, group)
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

	if err := sess.PublishAdminConfig(ctx, nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID, string(updatedJSON), "json", remoteMD5); err != nil {
		return nonFailoverError{err: err}
	}

	if _, err := sess.WaitReadback(ctx, nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID, string(updatedJSON), nacosReadbackTimeout, nacosReadbackPollPeriod); err != nil {
		return nonFailoverError{err: err}
	}

	fmt.Fprintf(stdout, "Nacos CAS 同步成功并回读确认：namespace=%s group=%s dataId=%s（新增=%d 移除=%d 变更=%d）\n",
		nc.ClientConfig.NamespaceID, group, pkgconfig.RPCSecurityDataID, len(diff.Added), len(diff.Removed), len(diff.Changed))
	printPolicyDiff(stdout, diff)
	printAffectedServices(stdout, diff)
	return nil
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
