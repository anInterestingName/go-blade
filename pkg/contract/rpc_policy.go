// Package contract 扩展提供基于服务与方法契约的统一内网 RPC 授权策略编译、比对与序列化能力。
package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"

	"github.com/go-blade/pkg/jwt"
)

// PolicyRule 描述单条内网 RPC 机器鉴权与调用方委托策略规则，字段契约与 deploy/rpc/policies.json 一致。
type PolicyRule struct {
	// Target 目标逻辑部署服务名（如 commerce、vpn、system）。
	Target string `json:"target"`
	// Methods 允许匹配的方法路径或服务通配符列表（如 /pkg.Service/Method 或 /pkg.Service/*）。
	Methods []string `json:"methods"`
	// Scope 允许调用所需的机器令牌 action scope。
	Scope string `json:"scope"`
	// Callers 允许发起调用的逻辑服务名列表（服务通配规则仅允许 ["gateway"]）。
	Callers []string `json:"callers"`
	// Identity 允许的调用主体身份类型（user / machine / either）。
	Identity string `json:"identity"`
}

// PolicyRuleChange 描述在两组策略对比中同一规则归属下发生属性变更的前后快照。
type PolicyRuleChange struct {
	// Before 变更前的策略规则。
	Before PolicyRule
	// After 变更后的策略规则。
	After PolicyRule
}

// PolicyDiff 描述两组 RPC 策略列表之间的规则变更明细与受影响的服务范围。
type PolicyDiff struct {
	// Added 新增的策略规则列表。
	Added []PolicyRule
	// Removed 被移除的策略规则列表。
	Removed []PolicyRule
	// Changed 属性发生变更的策略规则列表。
	Changed []PolicyRuleChange
	// Targets 受变更影响的目标逻辑服务名列表（去重排序）。
	Targets []string
	// Callers 受变更影响的调用方逻辑服务名列表（去重排序）。
	Callers []string
	// AllServices 受变更影响的全部逻辑服务名并集（去重排序）。
	AllServices []string
}

// HasChanges 返回当前差异结果是否包含任意规则新增、移除或属性变更。
func (d PolicyDiff) HasChanges() bool {
	return len(d.Added) > 0 || len(d.Removed) > 0 || len(d.Changed) > 0
}

// ParseRPCPolicies 以严格单 JSON 文档模式反序列化 RPC 策略规则切片。
func ParseRPCPolicies(data []byte) ([]PolicyRule, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, errors.New("contract: RPC 策略 JSON 不能为空")
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	var rules []PolicyRule
	if err := decoder.Decode(&rules); err != nil {
		return nil, fmt.Errorf("contract: 解析 RPC 策略 JSON 失败: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("contract: RPC 策略 JSON 必须仅包含单个 JSON 文档")
	}
	if rules == nil {
		return nil, errors.New("contract: RPC 策略 JSON 顶层必须为数组")
	}
	return rules, nil
}

// MarshalRPCPolicies 将策略规则切片确定性序列化为缩进格式化的 JSON 字节序列（含末尾换行）。
func MarshalRPCPolicies(rules []PolicyRule) ([]byte, error) {
	normalized := make([]PolicyRule, len(rules))
	for i, r := range rules {
		methods := slices.Clone(r.Methods)
		if methods == nil {
			methods = []string{}
		}
		callers := slices.Clone(r.Callers)
		if callers == nil {
			callers = []string{}
		}
		normalized[i] = PolicyRule{
			Target:   r.Target,
			Methods:  methods,
			Scope:    r.Scope,
			Callers:  callers,
			Identity: r.Identity,
		}
	}
	encoded, err := json.MarshalIndent(normalized, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("contract: 序列化 RPC 策略 JSON 失败: %w", err)
	}
	return append(encoded, '\n'), nil
}

type exactRuleGroupKey struct {
	target   string
	svcName  string
	scope    string
	callers  string
	identity string
}

type ruleTriple struct {
	target  string
	pattern string
	caller  string
}

// CompileRPCPolicies 将注册表中已标注契约的服务确定性编译为统一 RPC 策略列表。
// 过渡期 legacy 策略参数已退役，调用方应传 nil；若传入非空切片或注册表为 nil 将返回错误。
func (r *Registry) CompileRPCPolicies(legacy []PolicyRule) ([]PolicyRule, error) {
	if len(legacy) > 0 {
		return nil, errors.New("contract: legacy RPC policies are no longer supported; declare policies in proto")
	}
	if r == nil {
		return nil, errors.New("contract: registry is nil")
	}

	services := r.Services()
	compiled := make([]PolicyRule, 0)

	for _, svc := range services {
		if err := validatePolicyService(svc); err != nil {
			return nil, err
		}

		groupedExact := make(map[exactRuleGroupKey]*PolicyRule)
		groupOrder := make([]exactRuleGroupKey, 0)

		for _, m := range svc.Methods {
			mScope := m.RPC.Scope
			if !actionScopePattern.MatchString(mScope) || mScope == jwt.RPCMachineScope {
				return nil, fmt.Errorf("method %s: rpc.scope %q is invalid for policy compilation", m.FullMethod, mScope)
			}
			if !isConcreteRPCIdentity(m.RPC.Identity) {
				return nil, fmt.Errorf("method %s: rpc.identity %q must be user, machine, or either", m.FullMethod, m.RPC.Identity.String())
			}

			rawCallers, err := normalizePolicyCallers(m.RPC.Callers, "method "+m.FullMethod)
			if err != nil {
				return nil, err
			}

			var emitCallers []string
			if !svc.GatewayExposed {
				if len(rawCallers) == 0 {
					return nil, fmt.Errorf("method %s: non-gateway-exposed service requires at least one rpc.callers entry", m.FullMethod)
				}
				if slices.Contains(rawCallers, "gateway") {
					return nil, fmt.Errorf("method %s: non-gateway-exposed service forbids \"gateway\" in rpc.callers", m.FullMethod)
				}
				emitCallers = rawCallers
			} else {
				hasExplicitGateway := slices.Contains(rawCallers, "gateway")
				nonGatewayCallers := make([]string, 0, len(rawCallers))
				for _, c := range rawCallers {
					if c != "gateway" {
						nonGatewayCallers = append(nonGatewayCallers, c)
					}
				}
				divergesFromDefault := m.RPC.Identity != svc.DefaultRPCIdentity || mScope != svc.DefaultRPCScope

				switch {
				case len(nonGatewayCallers) > 0:
					// 若方法对网关开放（声明了 HTTP 绑定或显式声明 gateway 调用方），必须将 "gateway" 一并纳入精确规则；
					// 否则 pkg/rpc machineSecurity.rule 会因精确规则命中且不含 gateway 而置 exactMethod=true 阻断通配回落。
					emitCallers = append(emitCallers, nonGatewayCallers...)
					if m.HasHTTP || hasExplicitGateway {
						emitCallers = append(emitCallers, "gateway")
					}
					slices.Sort(emitCallers)
				case divergesFromDefault:
					emitCallers = []string{"gateway"}
				default:
					continue
				}
			}

			gKey := exactRuleGroupKey{
				target:   svc.LogicalService,
				svcName:  svc.FullName,
				scope:    mScope,
				callers:  strings.Join(emitCallers, "\x00"),
				identity: m.RPC.Identity.String(),
			}
			grp, exists := groupedExact[gKey]
			if !exists {
				grp = &PolicyRule{
					Target:   svc.LogicalService,
					Scope:    mScope,
					Callers:  slices.Clone(emitCallers),
					Identity: m.RPC.Identity.String(),
				}
				groupedExact[gKey] = grp
				groupOrder = append(groupOrder, gKey)
			}
			if !slices.Contains(grp.Methods, m.FullMethod) {
				grp.Methods = append(grp.Methods, m.FullMethod)
			}
		}

		for _, gKey := range groupOrder {
			grp := groupedExact[gKey]
			slices.Sort(grp.Methods)
			compiled = append(compiled, *grp)
		}

		if svc.GatewayExposed {
			wildcardPat := "/" + svc.FullName + "/*"
			compiled = append(compiled, PolicyRule{
				Target:   svc.LogicalService,
				Methods:  []string{wildcardPat},
				Scope:    svc.DefaultRPCScope,
				Callers:  []string{"gateway"},
				Identity: svc.DefaultRPCIdentity.String(),
			})
		}
	}

	if err := checkGlobalPolicyCollisions(compiled); err != nil {
		return nil, err
	}

	sortPolicyRules(compiled)
	return compiled, nil
}

// DiffRPCPolicies 计算当前策略与新编译策略之间的规则变更及受影响需滚动重启的服务列表。
func DiffRPCPolicies(current, compiled []PolicyRule) PolicyDiff {
	curNorm := normalizeRulesForDiff(current)
	compNorm := normalizeRulesForDiff(compiled)

	compCounts := make(map[string]int, len(compNorm))
	for _, r := range compNorm {
		compCounts[canonicalRuleKey(r)]++
	}

	unmatchedCur := make([]PolicyRule, 0)
	curConsumed := make(map[string]int, len(curNorm))
	for _, r := range curNorm {
		k := canonicalRuleKey(r)
		if curConsumed[k] < compCounts[k] {
			curConsumed[k]++
			continue
		}
		unmatchedCur = append(unmatchedCur, r)
	}

	curRemainingCounts := make(map[string]int)
	for k, n := range curConsumed {
		curRemainingCounts[k] = n
	}
	unmatchedComp := make([]PolicyRule, 0)
	for _, r := range compNorm {
		k := canonicalRuleKey(r)
		if curRemainingCounts[k] > 0 {
			curRemainingCounts[k]--
			continue
		}
		unmatchedComp = append(unmatchedComp, r)
	}

	diff := PolicyDiff{}
	pairedCur := make([]bool, len(unmatchedCur))
	pairedComp := make([]bool, len(unmatchedComp))

	// 第一阶段：按 (target, methods, callers) 唯一配对属性变更。
	pairByKey := func(keyFn func(PolicyRule) string) {
		curBuckets := make(map[string][]int)
		compBuckets := make(map[string][]int)
		for i, r := range unmatchedCur {
			if !pairedCur[i] {
				k := keyFn(r)
				curBuckets[k] = append(curBuckets[k], i)
			}
		}
		for j, r := range unmatchedComp {
			if !pairedComp[j] {
				k := keyFn(r)
				compBuckets[k] = append(compBuckets[k], j)
			}
		}
		for k, cIdxs := range curBuckets {
			pIdxs := compBuckets[k]
			if len(cIdxs) == 1 && len(pIdxs) == 1 {
				ci, pj := cIdxs[0], pIdxs[0]
				pairedCur[ci] = true
				pairedComp[pj] = true
				diff.Changed = append(diff.Changed, PolicyRuleChange{
					Before: clonePolicyRule(unmatchedCur[ci]),
					After:  clonePolicyRule(unmatchedComp[pj]),
				})
			}
		}
	}

	pairByKey(func(r PolicyRule) string {
		return r.Target + "\x00" + strings.Join(r.Methods, "\x01") + "\x00" + strings.Join(r.Callers, "\x01")
	})
	pairByKey(func(r PolicyRule) string {
		return r.Target + "\x00" + strings.Join(r.Methods, "\x01")
	})

	for i, r := range unmatchedCur {
		if !pairedCur[i] {
			diff.Removed = append(diff.Removed, clonePolicyRule(r))
		}
	}
	for j, r := range unmatchedComp {
		if !pairedComp[j] {
			diff.Added = append(diff.Added, clonePolicyRule(r))
		}
	}

	sortPolicyRules(diff.Added)
	sortPolicyRules(diff.Removed)
	slices.SortStableFunc(diff.Changed, func(a, b PolicyRuleChange) int {
		return comparePolicyRules(a.After, b.After)
	})

	targetSet := make(map[string]struct{})
	callerSet := make(map[string]struct{})
	allSet := make(map[string]struct{})
	recordRule := func(r PolicyRule) {
		if r.Target != "" {
			targetSet[r.Target] = struct{}{}
			allSet[r.Target] = struct{}{}
		}
		for _, c := range r.Callers {
			if c != "" {
				callerSet[c] = struct{}{}
				allSet[c] = struct{}{}
			}
		}
	}
	for _, r := range diff.Added {
		recordRule(r)
	}
	for _, r := range diff.Removed {
		recordRule(r)
	}
	for _, ch := range diff.Changed {
		recordRule(ch.Before)
		recordRule(ch.After)
	}

	diff.Targets = sortedSetKeys(targetSet)
	diff.Callers = sortedSetKeys(callerSet)
	diff.AllServices = sortedSetKeys(allSet)
	return diff
}

func validatePolicyService(svc ServiceSpec) error {
	if !serviceLabelPattern.MatchString(svc.LogicalService) {
		return fmt.Errorf("service %s: logical_service %q must match ^[a-z][a-z0-9-]{0,39}$", svc.FullName, svc.LogicalService)
	}
	if !actionScopePattern.MatchString(svc.DefaultRPCScope) || svc.DefaultRPCScope == jwt.RPCMachineScope {
		return fmt.Errorf("service %s: default_rpc_scope %q must match ^blade\\.rpc\\.[a-z0-9.-]+$ and cannot equal %q", svc.FullName, svc.DefaultRPCScope, jwt.RPCMachineScope)
	}
	if svc.GatewayExposed && !isConcreteRPCIdentity(svc.DefaultRPCIdentity) {
		return fmt.Errorf("service %s: gateway_exposed=true requires concrete default_rpc_identity (user, machine, or either)", svc.FullName)
	}
	return nil
}

func isConcreteRPCIdentity(id RpcIdentity) bool {
	return id == RpcIdentityUser || id == RpcIdentityMachine || id == RpcIdentityEither
}

func normalizePolicyCallers(callers []string, ctx string) ([]string, error) {
	if len(callers) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(callers))
	out := make([]string, 0, len(callers))
	for _, c := range callers {
		if !serviceLabelPattern.MatchString(c) {
			return nil, fmt.Errorf("%s: caller %q must match ^[a-z][a-z0-9-]{0,39}$", ctx, c)
		}
		if _, dup := seen[c]; !dup {
			seen[c] = struct{}{}
			out = append(out, c)
		}
	}
	slices.Sort(out)
	return out, nil
}

func parsePolicyPattern(pat string) (svcName string, isWildcard bool, err error) {
	if pat == "" || strings.TrimSpace(pat) != pat || strings.ContainsAny(pat, " \t\r\n") {
		return "", false, fmt.Errorf("invalid method pattern %q", pat)
	}
	if !strings.HasPrefix(pat, "/") || strings.Count(pat, "/") != 2 {
		return "", false, fmt.Errorf("method pattern %q must have format /<pkg>.<Service>/<MethodOrStar>", pat)
	}
	svcPart, methodPart, ok := strings.Cut(pat[1:], "/")
	if !ok || svcPart == "" || methodPart == "" {
		return "", false, fmt.Errorf("method pattern %q must contain non-empty service and method", pat)
	}
	if strings.Contains(svcPart, "*") {
		return "", false, fmt.Errorf("method pattern %q cannot contain wildcard in service name", pat)
	}
	if strings.Contains(methodPart, "*") {
		if methodPart != "*" {
			return "", false, fmt.Errorf("method pattern %q wildcard must be /*", pat)
		}
		return svcPart, true, nil
	}
	return svcPart, false, nil
}

func checkGlobalPolicyCollisions(rules []PolicyRule) error {
	seen := make(map[ruleTriple]PolicyRule)
	for _, r := range rules {
		for _, pat := range r.Methods {
			for _, caller := range r.Callers {
				key := ruleTriple{
					target:  r.Target,
					pattern: pat,
					caller:  caller,
				}
				if prev, exists := seen[key]; exists {
					return fmt.Errorf(
						"policy conflict: duplicate rule for (target=%q, pattern=%q, caller=%q): (%s/%s) vs (%s/%s)",
						r.Target, pat, caller, prev.Scope, prev.Identity, r.Scope, r.Identity,
					)
				}
				seen[key] = r
			}
		}
	}
	return nil
}

func policyRuleServiceName(r PolicyRule) string {
	if len(r.Methods) == 0 {
		return ""
	}
	svcName, _, err := parsePolicyPattern(r.Methods[0])
	if err != nil {
		return r.Methods[0]
	}
	return svcName
}

func isWildcardRule(r PolicyRule) bool {
	if len(r.Methods) == 0 {
		return false
	}
	return strings.HasSuffix(r.Methods[0], "/*")
}

func sortPolicyRules(rules []PolicyRule) {
	sort.SliceStable(rules, func(i, j int) bool {
		return comparePolicyRules(rules[i], rules[j]) < 0
	})
}

func comparePolicyRules(a, b PolicyRule) int {
	if a.Target != b.Target {
		return strings.Compare(a.Target, b.Target)
	}
	svcA, svcB := policyRuleServiceName(a), policyRuleServiceName(b)
	if svcA != svcB {
		return strings.Compare(svcA, svcB)
	}
	wildA, wildB := isWildcardRule(a), isWildcardRule(b)
	if wildA != wildB {
		// 精确规则（false）必须严格排在 /* 通配规则（true）之前。
		if !wildA {
			return -1
		}
		return 1
	}
	mA, mB := strings.Join(a.Methods, "\x00"), strings.Join(b.Methods, "\x00")
	if mA != mB {
		return strings.Compare(mA, mB)
	}
	if a.Scope != b.Scope {
		return strings.Compare(a.Scope, b.Scope)
	}
	cA, cB := strings.Join(a.Callers, "\x00"), strings.Join(b.Callers, "\x00")
	if cA != cB {
		return strings.Compare(cA, cB)
	}
	return strings.Compare(a.Identity, b.Identity)
}

func clonePolicyRule(r PolicyRule) PolicyRule {
	return PolicyRule{
		Target:   r.Target,
		Methods:  slices.Clone(r.Methods),
		Scope:    r.Scope,
		Callers:  slices.Clone(r.Callers),
		Identity: r.Identity,
	}
}

func clonePolicyRules(rules []PolicyRule) []PolicyRule {
	if rules == nil {
		return nil
	}
	out := make([]PolicyRule, len(rules))
	for i, r := range rules {
		out[i] = clonePolicyRule(r)
	}
	return out
}

func normalizeRulesForDiff(rules []PolicyRule) []PolicyRule {
	out := clonePolicyRules(rules)
	for i := range out {
		slices.Sort(out[i].Methods)
		slices.Sort(out[i].Callers)
	}
	sortPolicyRules(out)
	return out
}

func canonicalRuleKey(r PolicyRule) string {
	return r.Target + "\x00" +
		strings.Join(r.Methods, "\x01") + "\x00" +
		r.Scope + "\x00" +
		strings.Join(r.Callers, "\x01") + "\x00" +
		r.Identity
}

func sortedSetKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
