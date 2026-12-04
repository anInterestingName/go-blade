// Package main 提供内网 RPC 机器客户端与 Nacos BLADE_RPC 配置的前置一次性幂等初始化工具。
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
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
	"sort"
	"strconv"
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
)

const (
	defaultPoliciesPath  = "deploy/rpc/policies.json"
	defaultRPCGroup      = "BLADE_RPC"
	defaultTenants       = "000000"
	defaultTokenTTL      = "300s"
	clientIDPrefix       = "blade-rpc-"
	minBootstrapSeedSize = 32
	maxBootstrapBodySize = 4 << 20
	readbackTimeout      = 5 * time.Second
	readbackPollInterval = 150 * time.Millisecond
	nacosCodeNotFound    = 20004
)

var validRPCGroupPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

type bootstrapOptions struct {
	BootstrapPath string
	PoliciesPath  string
	HydraAdminURL string
	HydraCAPath   string
	Issuer        string
	Tenants       string
	TokenTTL      string
	Group         string
	PKIDir        string
	SecretSeed    string
	RotateSecrets bool
}

type policyRule struct {
	Target   string   `json:"target"`
	Methods  []string `json:"methods"`
	Scope    string   `json:"scope"`
	Callers  []string `json:"callers"`
	Identity string   `json:"identity"`
}

type derivedServiceSpec struct {
	Service   string
	IsCaller  bool
	ServesRPC bool
	ClientID  string
	Audiences []string
	Scopes    []string
}

type rpcSecuritySharedPayload struct {
	CA       string            `json:"CA,omitempty"`
	Issuer   string            `json:"Issuer"`
	Policies []policyRule      `json:"Policies"`
	Clients  map[string]string `json:"Clients"`
}

type rpcCredentialPayload struct {
	Certificate  string `json:"Certificate,omitempty"`
	PrivateKey   string `json:"PrivateKey,omitempty"`
	ClientSecret string `json:"ClientSecret,omitempty"`
}

type hydraClientDoc struct {
	ClientID                string            `json:"client_id"`
	ClientName              string            `json:"client_name"`
	ClientSecret            string            `json:"client_secret,omitempty"`
	GrantTypes              []string          `json:"grant_types"`
	ResponseTypes           []string          `json:"response_types"`
	RedirectURIs            []string          `json:"redirect_uris"`
	Scope                   string            `json:"scope"`
	Audience                []string          `json:"audience"`
	TokenEndpointAuthMethod string            `json:"token_endpoint_auth_method"`
	MachineAccessLifespan   string            `json:"client_credentials_grant_access_token_lifespan,omitempty"`
	Metadata                map[string]string `json:"metadata,omitempty"`
}

type hydraLifespansDoc struct {
	MachineAccessLifespan string `json:"client_credentials_grant_access_token_lifespan"`
}

type bootstrapSummary struct {
	Profile          string
	Namespace        string
	Group            string
	HydraCreated     int
	HydraUpdated     int
	HydraUnchanged   int
	NacosPublished   int
	NacosUnchanged   int
	VerifiedServices []string
	TLSMode          string
}

func main() {
	opts := bootstrapOptions{}
	flag.StringVar(&opts.BootstrapPath, "f", "", "Nacos 引导配置路径（遵循 Profile/APP_ENV 与 NamespaceID 规则）")
	flag.StringVar(&opts.PoliciesPath, "policies", defaultPoliciesPath, "内网 RPC 权限策略清单路径")
	flag.StringVar(&opts.HydraAdminURL, "hydra-admin", "", "Ory Hydra Admin 地址（缺省读取 BLADE_RPC_HYDRA_ADMIN_URL 或 HYDRA_ADMIN_URL）")
	flag.StringVar(&opts.HydraCAPath, "hydra-ca", "", "访问 HTTPS Hydra Admin 使用的可选 CA 证书路径")
	flag.StringVar(&opts.Issuer, "issuer", "", "Hydra 签发者 Issuer 地址（缺省读取 BLADE_RPC_ISSUER）")
	flag.StringVar(&opts.Tenants, "tenants", "", "逗号分隔的获准租户列表（缺省读取 BLADE_RPC_TENANTS 或 000000）")
	flag.StringVar(&opts.TokenTTL, "token-ttl", "", "机器访问令牌有效期（缺省读取 BLADE_RPC_TOKEN_TTL 或 300s）")
	flag.StringVar(&opts.Group, "group", "", "Nacos RPC 安全分组名（缺省读取 BLADE_RPC_GROUP 或 BLADE_RPC）")
	flag.StringVar(&opts.PKIDir, "pki-dir", "", "PKI 证书目录（包含 ca.pem 与各接收端 service-<svc>.pem / service-<svc>-key.pem；test/prod 必填，dev 可选）")
	flag.StringVar(&opts.SecretSeed, "secret-seed", "", "确定性密钥派生根密钥（建议通过环境变量 BLADE_RPC_BOOTSTRAP_SEED 注入，至少 32 字节）")
	flag.BoolVar(&opts.RotateSecrets, "rotate-secrets", false, "是否强制按当前根密钥轮换已有 Hydra 客户端密钥")
	flag.Parse()

	if err := runBootstrap(context.Background(), opts, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func fillEnvDefaults(opts *bootstrapOptions) {
	if strings.TrimSpace(opts.PoliciesPath) == "" {
		opts.PoliciesPath = defaultPoliciesPath
	}
	if strings.TrimSpace(opts.HydraAdminURL) == "" {
		opts.HydraAdminURL = firstNonEmpty(os.Getenv("BLADE_RPC_HYDRA_ADMIN_URL"), os.Getenv("HYDRA_ADMIN_URL"))
	}
	if strings.TrimSpace(opts.HydraCAPath) == "" {
		opts.HydraCAPath = strings.TrimSpace(os.Getenv("BLADE_RPC_HYDRA_CA_FILE"))
	}
	if strings.TrimSpace(opts.Issuer) == "" {
		opts.Issuer = strings.TrimSpace(os.Getenv("BLADE_RPC_ISSUER"))
	}
	if strings.TrimSpace(opts.Tenants) == "" {
		opts.Tenants = firstNonEmpty(os.Getenv("BLADE_RPC_TENANTS"), defaultTenants)
	}
	if strings.TrimSpace(opts.TokenTTL) == "" {
		opts.TokenTTL = firstNonEmpty(os.Getenv("BLADE_RPC_TOKEN_TTL"), defaultTokenTTL)
	}
	if strings.TrimSpace(opts.Group) == "" {
		opts.Group = firstNonEmpty(os.Getenv("BLADE_RPC_GROUP"), defaultRPCGroup)
	}
	if strings.TrimSpace(opts.PKIDir) == "" {
		opts.PKIDir = strings.TrimSpace(os.Getenv("BLADE_RPC_PKI_DIR"))
	}
	if opts.SecretSeed == "" {
		opts.SecretSeed = os.Getenv("BLADE_RPC_BOOTSTRAP_SEED")
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func runBootstrap(ctx context.Context, opts bootstrapOptions, stdout io.Writer) error {
	fillEnvDefaults(&opts)
	if stdout == nil {
		stdout = io.Discard
	}
	if strings.TrimSpace(opts.BootstrapPath) == "" {
		return errors.New("必须通过 -f 指定 Nacos 引导配置文件")
	}
	nc, err := pkgconfig.ReadNacosBootstrap(opts.BootstrapPath)
	if err != nil {
		return fmt.Errorf("读取 Nacos 引导配置失败: %w", err)
	}
	if len(nc.ServerConfigs) == 0 {
		return errors.New("Nacos 引导配置缺少 ServerConfigs")
	}
	if strings.TrimSpace(nc.ClientConfig.Username) == "" || strings.TrimSpace(nc.ClientConfig.Password) == "" {
		return errors.New("Nacos 缺少认证凭据，请注入 NACOS_USERNAME 与 NACOS_PASSWORD")
	}
	profile := nc.EffectiveProfile()
	namespaceID := nc.ClientConfig.NamespaceID
	group := strings.TrimSpace(opts.Group)
	if !validRPCGroupPattern.MatchString(group) {
		return errors.New("Nacos RPC 分组名无效（仅允许 1-128 位字母、数字、下划线、点或连字符）")
	}

	issuer, err := normalizeAndValidateIssuer(profile, opts.Issuer)
	if err != nil {
		return err
	}
	ttlDur, err := time.ParseDuration(strings.TrimSpace(opts.TokenTTL))
	if err != nil || ttlDur <= 0 {
		return fmt.Errorf("令牌有效期 %q 无效，必须为正时长（如 300s）", opts.TokenTTL)
	}
	tokenTTL := strings.TrimSpace(opts.TokenTTL)

	tenants, err := parseTenantList(opts.Tenants)
	if err != nil {
		return err
	}
	policies, err := loadPoliciesFile(opts.PoliciesPath)
	if err != nil {
		return err
	}
	specs, clientsMap, err := deriveServicesFromPolicies(policies, tenants)
	if err != nil {
		return err
	}

	caPEM, serviceCerts, serviceKeys, tlsMode, err := loadPKIMaterials(profile, strings.TrimSpace(opts.PKIDir), specs)
	if err != nil {
		return err
	}

	// 建立 Nacos HTTP 会话与 Hydra Admin HTTP 客户端（先校验地址安全策略，不执行写入）。
	nacosClient, err := connectNacosAdmin(ctx, nc, caPEM)
	if err != nil {
		return err
	}
	hydraClient, err := newHydraAdminClient(ctx, opts.HydraAdminURL, opts.HydraCAPath, caPEM)
	if err != nil {
		return err
	}

	// 1. 预读现有远端状态（Hydra 客户端 + Nacos 已有凭据），确保幂等且不意外轮换在线密钥。
	existingCreds := make(map[string]rpcCredentialPayload, len(specs))
	existingCredRaw := make(map[string]string, len(specs))
	existingCredMD5 := make(map[string]string, len(specs))
	for _, spec := range specs {
		dataID := pkgconfig.RPCCredentialDataID(spec.Service)
		raw, digest, found, readErr := nacosClient.getConfig(ctx, namespaceID, group, dataID)
		if readErr != nil {
			return readErr
		}
		if found {
			existingCredRaw[spec.Service] = string(raw)
			existingCredMD5[spec.Service] = digest
			var parsed rpcCredentialPayload
			if json.Unmarshal(raw, &parsed) == nil {
				existingCreds[spec.Service] = parsed
			}
		}
	}
	existingSharedRaw, existingSharedMD5, existingSharedFound, err := nacosClient.getConfig(ctx, namespaceID, group, pkgconfig.RPCSecurityDataID)
	if err != nil {
		return err
	}

	existingHydra := make(map[string]*hydraClientDoc, len(clientsMap))
	for _, spec := range specs {
		if !spec.IsCaller {
			continue
		}
		remote, getErr := hydraClient.getClient(ctx, spec.ClientID)
		if getErr != nil {
			return fmt.Errorf("查询 Hydra 客户端 %s 失败: %w", spec.ClientID, getErr)
		}
		existingHydra[spec.Service] = remote
	}

	// 2. 计算所有目标载荷，并在执行任何远端写入之前先调用 ValidateNacosSecurity 执行 Fail-Fast 预检。
	sharedPayload := rpcSecuritySharedPayload{
		CA:       caPEM,
		Issuer:   issuer,
		Policies: policies,
		Clients:  clientsMap,
	}
	sharedJSON, err := marshalCanonicalJSON(sharedPayload)
	if err != nil {
		return errors.New("序列化共享 RPC 安全配置失败")
	}

	type servicePlan struct {
		spec             derivedServiceSpec
		credJSON         string
		clientSecret     string
		needHydraCreate  bool
		needHydraSecret  bool
		existingHydraDoc *hydraClientDoc
	}
	plans := make([]servicePlan, 0, len(specs))
	for _, spec := range specs {
		cred := rpcCredentialPayload{}
		if spec.ServesRPC && caPEM != "" {
			cred.Certificate = serviceCerts[spec.Service]
			cred.PrivateKey = serviceKeys[spec.Service]
		}
		plan := servicePlan{
			spec:             spec,
			existingHydraDoc: existingHydra[spec.Service],
		}
		if spec.IsCaller {
			remote := existingHydra[spec.Service]
			existingSecret := strings.TrimSpace(existingCreds[spec.Service].ClientSecret)
			switch {
			case remote == nil:
				secret, deriveErr := deriveDeterministicSecret(opts.SecretSeed, namespaceID, spec.ClientID)
				if deriveErr != nil {
					return deriveErr
				}
				cred.ClientSecret = secret
				plan.clientSecret = secret
				plan.needHydraCreate = true
			case opts.RotateSecrets:
				secret, deriveErr := deriveDeterministicSecret(opts.SecretSeed, namespaceID, spec.ClientID)
				if deriveErr != nil {
					return deriveErr
				}
				cred.ClientSecret = secret
				plan.clientSecret = secret
				plan.needHydraSecret = true
			case existingSecret != "":
				cred.ClientSecret = existingSecret
				plan.clientSecret = existingSecret
			default:
				secret, deriveErr := deriveDeterministicSecret(opts.SecretSeed, namespaceID, spec.ClientID)
				if deriveErr != nil {
					return deriveErr
				}
				cred.ClientSecret = secret
				plan.clientSecret = secret
				plan.needHydraSecret = true
			}
		}
		credJSON, marshalErr := marshalCanonicalJSON(cred)
		if marshalErr != nil {
			return fmt.Errorf("序列化服务 %s 的 RPC 凭据失败", spec.Service)
		}
		if valErr := pkgrpc.ValidateNacosSecurity(profile, spec.Service, spec.ServesRPC, []byte(sharedJSON), []byte(credJSON)); valErr != nil {
			return fmt.Errorf("发布前安全预检失败 (profile=%s, service=%s): %w", profile, spec.Service, valErr)
		}
		plan.credJSON = credJSON
		plans = append(plans, plan)
	}

	// 3. 幂等同步所有调用方机器客户端至 Hydra Admin API（不写入 blade_auth_client 业务表）。
	summary := bootstrapSummary{
		Profile:   profile,
		Namespace: namespaceID,
		Group:     group,
		TLSMode:   tlsMode,
	}
	for _, plan := range plans {
		if !plan.spec.IsCaller {
			continue
		}
		action, syncErr := syncHydraCallerClient(ctx, hydraClient, namespaceID, plan.spec, plan.clientSecret, tokenTTL, plan.existingHydraDoc, plan.needHydraCreate, plan.needHydraSecret)
		if syncErr != nil {
			return fmt.Errorf("同步 Hydra 客户端 %s 失败: %w", plan.spec.ClientID, syncErr)
		}
		switch action {
		case "created":
			summary.HydraCreated++
		case "updated":
			summary.HydraUpdated++
		default:
			summary.HydraUnchanged++
		}
	}

	// 4. 幂等发布共享配置与各服务专属凭据至 Nacos BLADE_RPC 分组。
	if existingSharedFound && string(existingSharedRaw) == sharedJSON {
		summary.NacosUnchanged++
	} else {
		casMD5 := ""
		if existingSharedFound {
			casMD5 = existingSharedMD5
		}
		if err := nacosClient.publishConfig(ctx, namespaceID, group, pkgconfig.RPCSecurityDataID, sharedJSON, casMD5); err != nil {
			return err
		}
		summary.NacosPublished++
	}

	for _, plan := range plans {
		dataID := pkgconfig.RPCCredentialDataID(plan.spec.Service)
		if prev, ok := existingCredRaw[plan.spec.Service]; ok && prev == plan.credJSON {
			summary.NacosUnchanged++
			continue
		}
		casMD5 := existingCredMD5[plan.spec.Service]
		if err := nacosClient.publishConfig(ctx, namespaceID, group, dataID, plan.credJSON, casMD5); err != nil {
			return err
		}
		summary.NacosPublished++
	}

	// 5. 受控回读并调用 ValidateNacosSecurity 自检全部服务配置合法性。
	readShared, err := nacosClient.waitReadback(ctx, namespaceID, group, pkgconfig.RPCSecurityDataID, sharedJSON)
	if err != nil {
		return err
	}
	for _, plan := range plans {
		dataID := pkgconfig.RPCCredentialDataID(plan.spec.Service)
		readCred, readErr := nacosClient.waitReadback(ctx, namespaceID, group, dataID, plan.credJSON)
		if readErr != nil {
			return readErr
		}
		if valErr := pkgrpc.ValidateNacosSecurity(profile, plan.spec.Service, plan.spec.ServesRPC, readShared, readCred); valErr != nil {
			return fmt.Errorf("回读安全自检失败 (profile=%s, service=%s): %w", profile, plan.spec.Service, valErr)
		}
		summary.VerifiedServices = append(summary.VerifiedServices, plan.spec.Service)
	}

	fmt.Fprintf(stdout,
		"rpc-bootstrap 完成并回读自检通过：profile=%s namespace=%s group=%s tls=%s hydra(created=%d,updated=%d,unchanged=%d) nacos(published=%d,unchanged=%d) services=%s\n",
		summary.Profile, summary.Namespace, summary.Group, summary.TLSMode,
		summary.HydraCreated, summary.HydraUpdated, summary.HydraUnchanged,
		summary.NacosPublished, summary.NacosUnchanged,
		strings.Join(summary.VerifiedServices, ","),
	)
	return nil
}

func normalizeAndValidateIssuer(profile, rawIssuer string) (string, error) {
	trimmed := strings.TrimSpace(rawIssuer)
	if trimmed == "" {
		return "", errors.New("必须通过 -issuer 或 BLADE_RPC_ISSUER 指定 Hydra 签发者地址")
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", errors.New("Hydra Issuer 地址格式无效，不得包含凭据、查询参数或片段")
	}
	if u.Path == "" {
		u.Path = "/"
	}
	if u.Path != "/" {
		return "", errors.New("Hydra Issuer 必须为以 / 结尾的根地址")
	}
	if profile != pkgconfig.ProfileDev {
		if u.Scheme != "https" {
			return "", fmt.Errorf("非 dev 环境 (%s) 的 Hydra Issuer 必须使用 https 协议", profile)
		}
	} else {
		switch u.Scheme {
		case "https":
		case "http":
			if err := pkgconfig.ValidateDevPlaintextHost(context.Background(), u.Hostname()); err != nil {
				return "", fmt.Errorf("dev 环境明文 Hydra Issuer 必须为回环或私有内网地址: %w", err)
			}
		default:
			return "", errors.New("Hydra Issuer 仅允许 https（dev 私有内网允许 http）")
		}
	}
	return u.String(), nil
}

func parseTenantList(raw string) ([]string, error) {
	seen := make(map[string]struct{})
	var tenants []string
	for _, part := range strings.Split(raw, ",") {
		tid := strings.TrimSpace(part)
		if tid == "" {
			continue
		}
		if strings.ContainsAny(tid, " \t\r\n:") {
			return nil, fmt.Errorf("租户标识 %q 包含非法字符", tid)
		}
		if _, dup := seen[tid]; !dup {
			seen[tid] = struct{}{}
			tenants = append(tenants, tid)
		}
	}
	if len(tenants) == 0 {
		return nil, errors.New("至少需要指定一个获准租户（如 000000）")
	}
	sort.Strings(tenants)
	return tenants, nil
}

func loadPoliciesFile(path string) ([]policyRule, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取权限策略文件 %s 失败: %w", path, err)
	}
	var policies []policyRule
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&policies); err != nil {
		return nil, fmt.Errorf("解析权限策略文件 %s 失败: %w", path, err)
	}
	if len(policies) == 0 {
		return nil, errors.New("权限策略清单不能为空")
	}
	return policies, nil
}

func deriveServicesFromPolicies(policies []policyRule, tenants []string) ([]derivedServiceSpec, map[string]string, error) {
	type acc struct {
		isCaller  bool
		servesRPC bool
		targets   map[string]struct{}
		scopes    map[string]struct{}
	}
	byService := make(map[string]*acc)
	ensure := func(svc string) *acc {
		if a, ok := byService[svc]; ok {
			return a
		}
		a := &acc{
			targets: make(map[string]struct{}),
			scopes:  make(map[string]struct{}),
		}
		byService[svc] = a
		return a
	}

	for _, rule := range policies {
		target := strings.TrimSpace(rule.Target)
		if !pkgconfig.IsValidServiceName(target) {
			return nil, nil, fmt.Errorf("策略规则包含无效目标服务名 %q", rule.Target)
		}
		if len(rule.Methods) == 0 || len(rule.Callers) == 0 || strings.TrimSpace(rule.Scope) == "" {
			return nil, nil, fmt.Errorf("策略规则 (target=%s) 缺少必填字段", target)
		}
		ensure(target).servesRPC = true
		for _, caller := range rule.Callers {
			c := strings.TrimSpace(caller)
			if !pkgconfig.IsValidServiceName(c) {
				return nil, nil, fmt.Errorf("策略规则包含无效调用方服务名 %q", caller)
			}
			a := ensure(c)
			a.isCaller = true
			a.targets[target] = struct{}{}
			a.scopes[strings.TrimSpace(rule.Scope)] = struct{}{}
		}
	}

	names := make([]string, 0, len(byService))
	for name := range byService {
		names = append(names, name)
	}
	sort.Strings(names)

	specs := make([]derivedServiceSpec, 0, len(names))
	clientsMap := make(map[string]string)
	for _, name := range names {
		a := byService[name]
		spec := derivedServiceSpec{
			Service:   name,
			IsCaller:  a.isCaller,
			ServesRPC: a.servesRPC,
		}
		if a.isCaller {
			spec.ClientID = clientIDPrefix + name
			clientsMap[name] = spec.ClientID

			audiences := make([]string, 0, len(a.targets))
			for target := range a.targets {
				audiences = append(audiences, "service-"+target)
			}
			sort.Strings(audiences)
			spec.Audiences = audiences

			actionScopes := make([]string, 0, len(a.scopes))
			for sc := range a.scopes {
				actionScopes = append(actionScopes, sc)
			}
			sort.Strings(actionScopes)

			scopes := make([]string, 0, 1+len(actionScopes)+len(tenants))
			scopes = append(scopes, jwt.RPCMachineScope)
			scopes = append(scopes, actionScopes...)
			for _, tid := range tenants {
				scopes = append(scopes, jwt.RPCTenantScope(tid))
			}
			spec.Scopes = scopes
		}
		specs = append(specs, spec)
	}
	return specs, clientsMap, nil
}

func loadPKIMaterials(profile, pkiDir string, specs []derivedServiceSpec) (caPEM string, certs, keys map[string]string, tlsMode string, err error) {
	certs = make(map[string]string)
	keys = make(map[string]string)
	if pkiDir == "" {
		if profile != pkgconfig.ProfileDev {
			return "", nil, nil, "", fmt.Errorf("非 dev 环境 (%s) 必须通过 -pki-dir 提供完整 PKI 证书目录", profile)
		}
		return "", certs, keys, "dev-plaintext", nil
	}
	caRaw, readErr := os.ReadFile(filepath.Join(pkiDir, "ca.pem"))
	if readErr != nil || strings.TrimSpace(string(caRaw)) == "" {
		return "", nil, nil, "", fmt.Errorf("缺少或无法读取 PKI CA 证书 (%s/ca.pem)", pkiDir)
	}
	caPEM = string(caRaw)
	for _, spec := range specs {
		if !spec.ServesRPC {
			continue
		}
		certPath := filepath.Join(pkiDir, fmt.Sprintf("service-%s.pem", spec.Service))
		keyPath := filepath.Join(pkiDir, fmt.Sprintf("service-%s-key.pem", spec.Service))
		certRaw, certErr := os.ReadFile(certPath)
		if certErr != nil || strings.TrimSpace(string(certRaw)) == "" {
			return "", nil, nil, "", fmt.Errorf("缺少或无法读取服务 %s 的服务端证书 (%s)", spec.Service, certPath)
		}
		keyRaw, keyErr := os.ReadFile(keyPath)
		if keyErr != nil || strings.TrimSpace(string(keyRaw)) == "" {
			return "", nil, nil, "", fmt.Errorf("缺少或无法读取服务 %s 的服务端私钥 (%s)", spec.Service, keyPath)
		}
		certs[spec.Service] = string(certRaw)
		keys[spec.Service] = string(keyRaw)
	}
	return caPEM, certs, keys, "tls", nil
}

func deriveDeterministicSecret(seed, namespaceID, clientID string) (string, error) {
	if len(seed) < minBootstrapSeedSize {
		return "", fmt.Errorf("确定性密钥派生需要至少 %d 字节的根密钥（请通过环境变量 BLADE_RPC_BOOTSTRAP_SEED 注入）", minBootstrapSeedSize)
	}
	mac := hmac.New(sha256.New, []byte(seed))
	_, _ = mac.Write([]byte(namespaceID + ":" + clientID))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func marshalCanonicalJSON(v any) (string, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return "", err
	}
	return string(raw) + "\n", nil
}

type hydraAdminHTTPClient struct {
	baseURL string
	client  *http.Client
}

func newHydraAdminClient(ctx context.Context, rawURL, hydraCAPath, fallbackCAPEM string) (*hydraAdminHTTPClient, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	if trimmed == "" {
		return nil, errors.New("必须通过 -hydra-admin 或 BLADE_RPC_HYDRA_ADMIN_URL 指定 Hydra Admin 地址")
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("Hydra Admin 地址格式无效")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	switch u.Scheme {
	case "http":
		if err := pkgconfig.ValidateDevPlaintextHost(ctx, u.Hostname()); err != nil {
			return nil, fmt.Errorf("明文 HTTP 的 Hydra Admin 地址仅允许回环或私有内网主机: %w", err)
		}
		transport.DialContext = pkgconfig.NewDevPrivateDialContext(&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second})
	case "https":
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		var caBytes []byte
		if strings.TrimSpace(hydraCAPath) != "" {
			caBytes, err = os.ReadFile(hydraCAPath)
			if err != nil {
				return nil, fmt.Errorf("读取 Hydra Admin CA 证书失败: %w", err)
			}
		} else if strings.TrimSpace(fallbackCAPEM) != "" {
			caBytes = []byte(fallbackCAPEM)
		}
		if len(caBytes) > 0 {
			pool, poolErr := x509.SystemCertPool()
			if poolErr != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if !pool.AppendCertsFromPEM(caBytes) {
				return nil, errors.New("Hydra Admin CA 证书格式无效")
			}
			tlsCfg.RootCAs = pool
		}
		transport.TLSClientConfig = tlsCfg
	default:
		return nil, fmt.Errorf("不支持的 Hydra Admin 协议 %q", u.Scheme)
	}
	return &hydraAdminHTTPClient{
		baseURL: trimmed,
		client: &http.Client{
			Timeout:   10 * time.Second,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (c *hydraAdminHTTPClient) getClient(ctx context.Context, clientID string) (*hydraClientDoc, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/admin/clients/"+url.PathEscape(clientID), nil)
	if err != nil {
		return nil, errors.New("构造 Hydra 查询请求失败")
	}
	res, err := c.client.Do(req)
	if err != nil {
		return nil, errors.New("连接 Hydra Admin 服务失败")
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("Hydra 查询返回 HTTP %d", res.StatusCode)
	}
	var doc hydraClientDoc
	if err := json.NewDecoder(io.LimitReader(res.Body, maxBootstrapBodySize)).Decode(&doc); err != nil {
		return nil, errors.New("解析 Hydra 客户端响应失败")
	}
	doc.ClientSecret = ""
	return &doc, nil
}

func (c *hydraAdminHTTPClient) createClient(ctx context.Context, doc hydraClientDoc) error {
	raw, err := json.Marshal(doc)
	if err != nil {
		return errors.New("编码 Hydra 创建请求失败")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/admin/clients", bytes.NewReader(raw))
	if err != nil {
		return errors.New("构造 Hydra 创建请求失败")
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		return errors.New("连接 Hydra Admin 创建客户端失败")
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("Hydra 创建客户端返回 HTTP %d", res.StatusCode)
	}
	return nil
}

func (c *hydraAdminHTTPClient) patchClient(ctx context.Context, clientID string, patch []map[string]any) error {
	raw, err := json.Marshal(patch)
	if err != nil {
		return errors.New("编码 Hydra 更新请求失败")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.baseURL+"/admin/clients/"+url.PathEscape(clientID), bytes.NewReader(raw))
	if err != nil {
		return errors.New("构造 Hydra 更新请求失败")
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		return errors.New("连接 Hydra Admin 更新客户端失败")
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("Hydra 更新客户端返回 HTTP %d", res.StatusCode)
	}
	return nil
}

func (c *hydraAdminHTTPClient) setLifespans(ctx context.Context, clientID string, ttl string) error {
	raw, err := json.Marshal(hydraLifespansDoc{MachineAccessLifespan: ttl})
	if err != nil {
		return errors.New("编码 Hydra 有效期请求失败")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/admin/clients/"+url.PathEscape(clientID)+"/lifespans", bytes.NewReader(raw))
	if err != nil {
		return errors.New("构造 Hydra 有效期请求失败")
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		return errors.New("连接 Hydra Admin 更新有效期失败")
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("Hydra 更新有效期返回 HTTP %d", res.StatusCode)
	}
	return nil
}

func syncHydraCallerClient(ctx context.Context, hydra *hydraAdminHTTPClient, namespaceID string, spec derivedServiceSpec, secret, tokenTTL string, remote *hydraClientDoc, needCreate, needSecret bool) (string, error) {
	desiredScope := strings.Join(spec.Scopes, " ")
	desiredName := fmt.Sprintf("go-blade internal RPC (%s)", spec.Service)
	desiredGrants := []string{"client_credentials"}
	desiredResponses := []string{}
	desiredMeta := map[string]string{
		"managed_by": "rpc-bootstrap",
		"service":    spec.Service,
		"namespace":  namespaceID,
	}

	if needCreate || remote == nil {
		doc := hydraClientDoc{
			ClientID:                spec.ClientID,
			ClientName:              desiredName,
			ClientSecret:            secret,
			GrantTypes:              desiredGrants,
			ResponseTypes:           desiredResponses,
			RedirectURIs:            []string{},
			Scope:                   desiredScope,
			Audience:                spec.Audiences,
			TokenEndpointAuthMethod: "client_secret_basic",
			MachineAccessLifespan:   tokenTTL,
			Metadata:                desiredMeta,
		}
		if err := hydra.createClient(ctx, doc); err != nil {
			return "", err
		}
		if err := hydra.setLifespans(ctx, spec.ClientID, tokenTTL); err != nil {
			return "", err
		}
		return "created", nil
	}

	patch := make([]map[string]any, 0, 8)
	if !equalStringSet(strings.Fields(remote.Scope), spec.Scopes) {
		patch = append(patch, map[string]any{"op": "add", "path": "/scope", "value": desiredScope})
	}
	if !equalStringSet(remote.Audience, spec.Audiences) {
		patch = append(patch, map[string]any{"op": "add", "path": "/audience", "value": spec.Audiences})
	}
	if !equalStringSet(remote.GrantTypes, desiredGrants) {
		patch = append(patch, map[string]any{"op": "add", "path": "/grant_types", "value": desiredGrants})
	}
	if len(remote.ResponseTypes) > 0 {
		patch = append(patch, map[string]any{"op": "add", "path": "/response_types", "value": desiredResponses})
	}
	if remote.TokenEndpointAuthMethod != "client_secret_basic" {
		patch = append(patch, map[string]any{"op": "add", "path": "/token_endpoint_auth_method", "value": "client_secret_basic"})
	}
	if remote.ClientName != desiredName {
		patch = append(patch, map[string]any{"op": "add", "path": "/client_name", "value": desiredName})
	}
	if needSecret {
		patch = append(patch, map[string]any{"op": "add", "path": "/client_secret", "value": secret})
	}

	changed := false
	if len(patch) > 0 {
		if err := hydra.patchClient(ctx, spec.ClientID, patch); err != nil {
			return "", err
		}
		changed = true
	}
	if !equalDurationString(remote.MachineAccessLifespan, tokenTTL) {
		if err := hydra.setLifespans(ctx, spec.ClientID, tokenTTL); err != nil {
			return "", err
		}
		changed = true
	}
	if changed {
		return "updated", nil
	}
	return "unchanged", nil
}

func equalStringSet(a, b []string) bool {
	sa := append([]string(nil), a...)
	sb := append([]string(nil), b...)
	sort.Strings(sa)
	sort.Strings(sb)
	return slices.Equal(sa, sb)
}

func equalDurationString(a, b string) bool {
	ta := strings.TrimSpace(a)
	tb := strings.TrimSpace(b)
	if ta == tb {
		return true
	}
	da, errA := time.ParseDuration(ta)
	db, errB := time.ParseDuration(tb)
	return errA == nil && errB == nil && da == db
}

type nacosAdminSession struct {
	client *http.Client
	base   url.URL
	token  string
}

func connectNacosAdmin(ctx context.Context, nc pkgconfig.NacosConfig, fallbackCAPEM string) (*nacosAdminSession, error) {
	timeout := time.Duration(nc.ClientConfig.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	var lastErr error
	for _, server := range nc.ServerConfigs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		client, base, err := buildNacosHTTPClient(ctx, timeout, nc.IsDevProfile(), server, fallbackCAPEM)
		if err != nil {
			lastErr = err
			continue
		}
		token, err := loginNacosAdminV3(ctx, client, base, nc.ClientConfig.Username, nc.ClientConfig.Password)
		if err != nil {
			lastErr = err
			continue
		}
		return &nacosAdminSession{client: client, base: base, token: token}, nil
	}
	if lastErr == nil {
		lastErr = errors.New("未找到可用的 Nacos 服务地址")
	}
	return nil, lastErr
}

func buildNacosHTTPClient(ctx context.Context, timeout time.Duration, isDev bool, server pkgconfig.ServerConfig, fallbackCAPEM string) (*http.Client, url.URL, error) {
	scheme := server.Scheme
	if scheme == "" {
		scheme = "http"
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	switch scheme {
	case "https":
		if strings.TrimSpace(fallbackCAPEM) != "" {
			pool, poolErr := x509.SystemCertPool()
			if poolErr != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if pool.AppendCertsFromPEM([]byte(fallbackCAPEM)) {
				transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
			}
		}
	case "http":
		if isDev {
			if err := pkgconfig.ValidateDevPlaintextHost(ctx, server.IPAddr); err != nil {
				return nil, url.URL{}, fmt.Errorf("dev 环境明文 HTTP Nacos 仅允许回环或私有内网地址: %w", err)
			}
			transport.DialContext = pkgconfig.NewDevPrivateDialContext(&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second})
		} else if !pkgconfig.IsLoopbackHost(server.IPAddr) {
			return nil, url.URL{}, errors.New("非 dev 环境的远程 Nacos 必须使用 HTTPS")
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
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, base, nil
}

func loginNacosAdminV3(ctx context.Context, client *http.Client, base url.URL, username, password string) (string, error) {
	form := url.Values{"username": {username}, "password": {password}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.JoinPath("v3/auth/user/login").String(), strings.NewReader(form.Encode()))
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
	if err := json.NewDecoder(io.LimitReader(res.Body, maxBootstrapBodySize)).Decode(&payload); err != nil || payload.AccessToken == "" {
		return "", errors.New("Nacos 登录响应未返回有效令牌")
	}
	return payload.AccessToken, nil
}

func (s *nacosAdminSession) getConfig(ctx context.Context, namespaceID, group, dataID string) ([]byte, string, bool, error) {
	endpoint := s.base.JoinPath("v3/admin/cs/config")
	endpoint.RawQuery = url.Values{
		"namespaceId": {namespaceID},
		"groupName":   {group},
		"dataId":      {dataID},
	}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, "", false, errors.New("构造 Nacos 读取请求失败")
	}
	req.Header.Set("Authorization", "Bearer "+s.token)
	req.Header.Set("accessToken", s.token)

	res, err := s.client.Do(req)
	if err != nil {
		return nil, "", false, fmt.Errorf("读取 Nacos 配置 %s 失败", dataID)
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return nil, "", false, nil
	}
	if res.StatusCode != http.StatusOK {
		return nil, "", false, fmt.Errorf("读取 Nacos 配置 %s 失败（HTTP %d）", dataID, res.StatusCode)
	}
	var result struct {
		Code *int            `json:"code"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, maxBootstrapBodySize)).Decode(&result); err != nil {
		return nil, "", false, fmt.Errorf("解析 Nacos 配置 %s 响应失败", dataID)
	}
	if result.Code == nil {
		return nil, "", false, fmt.Errorf("Nacos 配置 %s 响应缺少状态码", dataID)
	}
	if *result.Code == nacosCodeNotFound {
		return nil, "", false, nil
	}
	if *result.Code != 0 {
		return nil, "", false, fmt.Errorf("读取 Nacos 配置 %s 失败（code=%d）", dataID, *result.Code)
	}
	trimmedData := bytes.TrimSpace(result.Data)
	if len(trimmedData) == 0 || bytes.Equal(trimmedData, []byte("null")) {
		return nil, "", false, nil
	}
	var payload struct {
		Content string `json:"content"`
		MD5     string `json:"md5"`
	}
	if err := json.Unmarshal(trimmedData, &payload); err != nil {
		return nil, "", false, fmt.Errorf("解析 Nacos 配置 %s 数据载荷失败", dataID)
	}
	if strings.TrimSpace(payload.Content) == "" {
		return nil, "", false, nil
	}
	return []byte(payload.Content), strings.TrimSpace(payload.MD5), true, nil
}

func (s *nacosAdminSession) publishConfig(ctx context.Context, namespaceID, group, dataID, content, casMD5 string) error {
	endpoint := s.base.JoinPath("v3/admin/cs/config").String()
	form := url.Values{
		"namespaceId": {namespaceID},
		"groupName":   {group},
		"dataId":      {dataID},
		"content":     {content},
		"type":        {"json"},
	}
	if casMD5 != "" {
		form.Set("casMd5", casMD5)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return errors.New("构造 Nacos 发布请求失败")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "Bearer "+s.token)
	req.Header.Set("accessToken", s.token)

	res, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("提交 Nacos 发布请求失败（dataId=%s）", dataID)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("发布 Nacos 配置 %s 失败（HTTP %d）", dataID, res.StatusCode)
	}
	var result struct {
		Code *int `json:"code"`
		Data bool `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, maxBootstrapBodySize)).Decode(&result); err != nil {
		return fmt.Errorf("解析 Nacos 发布 %s 响应失败", dataID)
	}
	if result.Code == nil || *result.Code != 0 || !result.Data {
		return fmt.Errorf("发布 Nacos 配置 %s 被拒绝（namespace=%s group=%s）", dataID, namespaceID, group)
	}
	return nil
}

func (s *nacosAdminSession) waitReadback(ctx context.Context, namespaceID, group, dataID, expected string) ([]byte, error) {
	verifyCtx, cancel := context.WithTimeout(ctx, readbackTimeout)
	defer cancel()
	for {
		actual, _, found, err := s.getConfig(verifyCtx, namespaceID, group, dataID)
		if err == nil && found && string(actual) == expected {
			return actual, nil
		}
		timer := time.NewTimer(readbackPollInterval)
		select {
		case <-verifyCtx.Done():
			timer.Stop()
			return nil, fmt.Errorf("Nacos 配置 %s 回读一致性校验超时（namespace=%s group=%s）", dataID, namespaceID, group)
		case <-timer.C:
		}
	}
}
