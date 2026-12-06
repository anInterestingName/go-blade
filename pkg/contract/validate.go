package contract

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	"github.com/go-blade/pkg/jwt"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var (
	serviceLabelPattern     = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)
	actionScopePattern      = regexp.MustCompile(`^blade\.rpc\.[a-z0-9.-]+$`)
	pathParamPattern        = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	jsonNameOverridePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*$`)
)

var allowedHTTPMethods = map[string]struct{}{
	"GET":    {},
	"POST":   {},
	"PUT":    {},
	"DELETE": {},
}

var supportedMaskRules = map[string]struct{}{
	"phone":     {},
	"mobile":    {},
	"id_card":   {},
	"idcard":    {},
	"email":     {},
	"bank_card": {},
	"bankcard":  {},
	"name":      {},
	"real_name": {},
	"secret":    {},
	"password":  {},
	"token":     {},
}

// IsSupportedMaskRule 判断脱敏规则名是否受 pkg/crypto.MaskByRule 支持。
func IsSupportedMaskRule(rule string) bool {
	trimmed := strings.TrimSpace(rule)
	if trimmed == "" || trimmed != rule {
		return false
	}
	_, ok := supportedMaskRules[strings.ToLower(trimmed)]
	return ok
}

func validateServiceSpec(svc *ServiceSpec, opts *bladev1.ServiceOptions) []error {
	var errs []error
	prefix := fmt.Sprintf("service %s", svc.FullName)

	if !serviceLabelPattern.MatchString(svc.LogicalService) {
		errs = append(errs, fmt.Errorf("%s: logical_service %q must match ^[a-z][a-z0-9-]{0,39}$", prefix, svc.LogicalService))
	}
	if !actionScopePattern.MatchString(svc.DefaultRPCScope) || svc.DefaultRPCScope == jwt.RPCMachineScope {
		errs = append(errs, fmt.Errorf("%s: default_rpc_scope %q must match ^blade\\.rpc\\.[a-z0-9.-]+$ and cannot equal %q", prefix, svc.DefaultRPCScope, jwt.RPCMachineScope))
	}
	if opts.GetDefaultRpcIdentity() == bladev1.RpcIdentity_INHERIT {
		errs = append(errs, fmt.Errorf("%s: default_rpc_identity cannot be INHERIT", prefix))
	} else if !validServiceRPCIdentity(opts.GetDefaultRpcIdentity()) {
		errs = append(errs, fmt.Errorf("%s: invalid default_rpc_identity %v", prefix, opts.GetDefaultRpcIdentity()))
	}
	if !validBackendAuthMode(opts.GetBackendAuthMode()) {
		errs = append(errs, fmt.Errorf("%s: invalid backend_auth_mode %v", prefix, opts.GetBackendAuthMode()))
	}
	if prof := opts.GetDefaultHttpProfile(); prof != nil {
		if !validJSONNaming(prof.GetJsonNaming()) {
			errs = append(errs, fmt.Errorf("%s: invalid default_http_profile.json_naming %v", prefix, prof.GetJsonNaming()))
		}
		if prof.GetMaxBodyBytes() < 0 {
			errs = append(errs, fmt.Errorf("%s: default_http_profile.max_body_bytes (%d) cannot be negative", prefix, prof.GetMaxBodyBytes()))
		}
		if !validTenantMode(prof.GetTenantMode()) {
			errs = append(errs, fmt.Errorf("%s: invalid default_http_profile.tenant_mode %v", prefix, prof.GetTenantMode()))
		}
		if !validErrorProfile(prof.GetErrorProfile()) {
			errs = append(errs, fmt.Errorf("%s: invalid default_http_profile.error_profile %v", prefix, prof.GetErrorProfile()))
		}
	}
	return errs
}

func validateMethodContract(
	svc ServiceSpec,
	method MethodSpec,
	opts *bladev1.MethodOptions,
	seenRoutes map[string]string,
	validatedMessages map[protoreflect.FullName]bool,
) []error {
	var errs []error
	prefix := fmt.Sprintf("method %s", method.FullMethod)

	rpcOpts := opts.GetRpc()
	if rpcOpts != nil {
		if !validMethodRPCIdentity(rpcOpts.GetIdentity()) {
			errs = append(errs, fmt.Errorf("%s: invalid rpc.identity %v", prefix, rpcOpts.GetIdentity()))
		}
		if rpcOpts.TimeoutMs != nil && rpcOpts.GetTimeoutMs() < 0 {
			errs = append(errs, fmt.Errorf("%s: rpc.timeout_ms (%d) cannot be negative", prefix, rpcOpts.GetTimeoutMs()))
		}
		seenCallers := make(map[string]struct{}, len(rpcOpts.GetCallers()))
		for _, caller := range rpcOpts.GetCallers() {
			if !serviceLabelPattern.MatchString(caller) {
				errs = append(errs, fmt.Errorf("%s: rpc.callers entry %q must match ^[a-z][a-z0-9-]{0,39}$", prefix, caller))
				continue
			}
			if _, dup := seenCallers[caller]; dup {
				errs = append(errs, fmt.Errorf("%s: duplicate rpc.callers entry %q", prefix, caller))
				continue
			}
			seenCallers[caller] = struct{}{}
		}
		if rpcOpts.GetScope() != "" {
			if !actionScopePattern.MatchString(rpcOpts.GetScope()) || rpcOpts.GetScope() == jwt.RPCMachineScope {
				errs = append(errs, fmt.Errorf("%s: rpc.scope %q must match ^blade\\.rpc\\.[a-z0-9.-]+$ and cannot equal %q", prefix, rpcOpts.GetScope(), jwt.RPCMachineScope))
			}
		}
	}

	if method.RPC.Identity == RpcIdentityUnspecified {
		errs = append(errs, fmt.Errorf("%s: effective rpc.identity must resolve to USER, MACHINE, or EITHER", prefix))
	}
	if !actionScopePattern.MatchString(method.RPC.Scope) || method.RPC.Scope == jwt.RPCMachineScope {
		errs = append(errs, fmt.Errorf("%s: effective rpc.scope %q is invalid", prefix, method.RPC.Scope))
	}
	if !svc.GatewayExposed {
		if len(method.RPC.Callers) == 0 {
			errs = append(errs, fmt.Errorf("%s: non-gateway-exposed service requires at least one rpc.callers entry", prefix))
		}
		if slices.Contains(method.RPC.Callers, "gateway") {
			errs = append(errs, fmt.Errorf("%s: non-gateway-exposed service forbids \"gateway\" in rpc.callers", prefix))
		}
	} else if !method.HasHTTP && len(method.RPC.Callers) == 0 {
		errs = append(errs, fmt.Errorf("%s: non-HTTP RPC on gateway-exposed service requires explicit rpc.callers", prefix))
	}

	authOpts := opts.GetAuth()
	if authOpts != nil {
		if !validAccessLevel(authOpts.GetAccess()) {
			errs = append(errs, fmt.Errorf("%s: invalid auth.access %v", prefix, authOpts.GetAccess()))
		}
		if !validPermissionMode(authOpts.GetPermissionMode()) {
			errs = append(errs, fmt.Errorf("%s: invalid auth.permission_mode %v", prefix, authOpts.GetPermissionMode()))
		}
		if !validBackendAuthMode(authOpts.GetBackendAuthMode()) {
			errs = append(errs, fmt.Errorf("%s: invalid auth.backend_auth_mode %v", prefix, authOpts.GetBackendAuthMode()))
		}
		if !validTenantMode(authOpts.GetTenantMode()) {
			errs = append(errs, fmt.Errorf("%s: invalid auth.tenant_mode %v", prefix, authOpts.GetTenantMode()))
		}
	}

	if method.Auth.BackendAuthMode == BackendAuthUnspecified {
		errs = append(errs, fmt.Errorf("%s: effective backend_auth_mode must resolve to REALTIME_RESOLVE or GATEWAY_DELEGATED", prefix))
	}

	if method.Auth.TargetUserField != "" {
		if err := validateInputFieldPath(method.Input, method.Auth.TargetUserField, true); err != nil {
			errs = append(errs, fmt.Errorf("%s: auth.target_user_field %q: %w", prefix, method.Auth.TargetUserField, err))
		}
	}

	httpOpts := opts.GetHttp()
	if !svc.GatewayExposed && httpOpts != nil {
		errs = append(errs, fmt.Errorf("%s: gateway_exposed=false service cannot declare http binding", prefix))
	}

	if method.HasHTTP {
		errs = append(errs, validateHTTPMethod(prefix, method, httpOpts, seenRoutes)...)
		if method.HTTP.PrimaryAuth.Access == AccessLevelUnspecified {
			errs = append(errs, fmt.Errorf("%s: http binding requires auth.access", prefix))
		}
		if method.HTTP.PrimaryAuth.TenantMode == TenantModeUnspecified {
			errs = append(errs, fmt.Errorf("%s: http binding requires effective tenant_mode", prefix))
		}
		for i, ab := range method.HTTP.AdditionalBindings {
			addPrefix := fmt.Sprintf("%s http.additional_bindings[%d]", prefix, i)
			if ab.Auth.Access == AccessLevelUnspecified {
				errs = append(errs, fmt.Errorf("%s: binding requires effective auth.access", addPrefix))
			}
			if ab.Auth.TenantMode == TenantModeUnspecified {
				errs = append(errs, fmt.Errorf("%s: binding requires effective tenant_mode", addPrefix))
			}
		}
	}

	errs = append(errs, validateAuthPermissions(prefix, method, httpOpts)...)

	hasQueryBinding := method.HasHTTP && (method.HTTP.RequestMode == RequestModeQuery ||
		slices.ContainsFunc(method.HTTP.AdditionalBindings, func(ab HTTPBindingSpec) bool {
			return ab.RequestMode == RequestModeQuery
		}))
	if hasQueryBinding {
		errs = append(errs, validateQueryInputMessage(prefix, method.Input)...)
	}

	// 校验输入/输出消息树（带循环保护）并禁止响应消息出现 write_only 或 server_injected 字段。
	errs = append(errs, validateMessageTree(prefix+" request", method.Input, false, validatedMessages)...)
	errs = append(errs, validateMessageTree(prefix+" response", method.Output, true, validatedMessages)...)

	return errs
}

func validateHTTPMethod(
	prefix string,
	method MethodSpec,
	httpOpts *bladev1.HttpBinding,
	seenRoutes map[string]string,
) []error {
	var errs []error

	if !validJSONNaming(httpOpts.GetJsonNaming()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.json_naming %v", prefix, httpOpts.GetJsonNaming()))
	}
	if !validRequestMode(httpOpts.GetRequestMode()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.request_mode %v", prefix, httpOpts.GetRequestMode()))
	}
	if !validResponseMode(httpOpts.GetResponseMode()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.response_mode %v", prefix, httpOpts.GetResponseMode()))
	}
	if !validIdempotentMode(httpOpts.GetIdempotentMode()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.idempotent_mode %v", prefix, httpOpts.GetIdempotentMode()))
	}
	if !validAccessLevel(httpOpts.GetAccessOverride()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.access_override %v", prefix, httpOpts.GetAccessOverride()))
	}
	if !validPermissionMode(httpOpts.GetPermissionModeOverride()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.permission_mode_override %v", prefix, httpOpts.GetPermissionModeOverride()))
	}
	if !validTenantMode(httpOpts.GetTenantModeOverride()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.tenant_mode_override %v", prefix, httpOpts.GetTenantModeOverride()))
	}
	if !validErrorProfile(httpOpts.GetErrorProfile()) {
		errs = append(errs, fmt.Errorf("%s: invalid http.error_profile %v", prefix, httpOpts.GetErrorProfile()))
	}
	if httpOpts.MaxBodyBytes != nil && httpOpts.GetMaxBodyBytes() < 0 {
		errs = append(errs, fmt.Errorf("%s: http.max_body_bytes (%d) cannot be negative", prefix, httpOpts.GetMaxBodyBytes()))
	}

	errs = append(errs, validateBindingModes(prefix+" http", httpOpts.GetCustomHandler(), httpOpts.GetRequestMode(), httpOpts.GetResponseMode())...)

	primaryCanonical, err := validateSingleBinding(prefix+" http", method.HTTP.Method, method.HTTP.Path)
	if err != nil {
		errs = append(errs, err)
	} else {
		routeKey := method.HTTP.Method + " " + primaryCanonical
		if prev, exists := seenRoutes[routeKey]; exists {
			errs = append(errs, fmt.Errorf("%s: duplicate HTTP route %q %q (conflicts with %s)", prefix, method.HTTP.Method, method.HTTP.Path, prev))
		} else {
			seenRoutes[routeKey] = method.FullMethod
		}
	}

	if method.HTTP.AuditObjectField != "" {
		if err := validateInputFieldPath(method.Input, method.HTTP.AuditObjectField, false); err != nil {
			errs = append(errs, fmt.Errorf("%s: http.audit_object_field %q: %w", prefix, method.HTTP.AuditObjectField, err))
		}
	}
	if method.HTTP.AuditTargetField != "" {
		if err := validateInputFieldPath(method.Input, method.HTTP.AuditTargetField, false); err != nil {
			errs = append(errs, fmt.Errorf("%s: http.audit_target_field %q: %w", prefix, method.HTTP.AuditTargetField, err))
		}
	}

	for i, rawAdd := range httpOpts.GetAdditionalBindings() {
		addPrefix := fmt.Sprintf("%s http.additional_bindings[%d]", prefix, i)
		if len(rawAdd.GetAdditionalBindings()) > 0 {
			errs = append(errs, fmt.Errorf("%s: nested additional_bindings is forbidden", addPrefix))
		}
		if rawAdd.MaxBodyBytes != nil && rawAdd.GetMaxBodyBytes() < 0 {
			errs = append(errs, fmt.Errorf("%s: max_body_bytes (%d) cannot be negative", addPrefix, rawAdd.GetMaxBodyBytes()))
		}
		if rawAdd.GetAuditObjectField() != "" {
			if err := validateInputFieldPath(method.Input, rawAdd.GetAuditObjectField(), false); err != nil {
				errs = append(errs, fmt.Errorf("%s: audit_object_field %q: %w", addPrefix, rawAdd.GetAuditObjectField(), err))
			}
		}
		if rawAdd.GetAuditTargetField() != "" {
			if err := validateInputFieldPath(method.Input, rawAdd.GetAuditTargetField(), false); err != nil {
				errs = append(errs, fmt.Errorf("%s: audit_target_field %q: %w", addPrefix, rawAdd.GetAuditTargetField(), err))
			}
		}
		if !validJSONNaming(rawAdd.GetJsonNaming()) {
			errs = append(errs, fmt.Errorf("%s: invalid json_naming %v", addPrefix, rawAdd.GetJsonNaming()))
		}
		if !validRequestMode(rawAdd.GetRequestMode()) {
			errs = append(errs, fmt.Errorf("%s: invalid request_mode %v", addPrefix, rawAdd.GetRequestMode()))
		}
		if !validResponseMode(rawAdd.GetResponseMode()) {
			errs = append(errs, fmt.Errorf("%s: invalid response_mode %v", addPrefix, rawAdd.GetResponseMode()))
		}
		if !validIdempotentMode(rawAdd.GetIdempotentMode()) {
			errs = append(errs, fmt.Errorf("%s: invalid idempotent_mode %v", addPrefix, rawAdd.GetIdempotentMode()))
		}
		if !validAccessLevel(rawAdd.GetAccessOverride()) {
			errs = append(errs, fmt.Errorf("%s: invalid access_override %v", addPrefix, rawAdd.GetAccessOverride()))
		}
		if !validPermissionMode(rawAdd.GetPermissionModeOverride()) {
			errs = append(errs, fmt.Errorf("%s: invalid permission_mode_override %v", addPrefix, rawAdd.GetPermissionModeOverride()))
		}
		if !validTenantMode(rawAdd.GetTenantModeOverride()) {
			errs = append(errs, fmt.Errorf("%s: invalid tenant_mode_override %v", addPrefix, rawAdd.GetTenantModeOverride()))
		}
		if !validErrorProfile(rawAdd.GetErrorProfile()) {
			errs = append(errs, fmt.Errorf("%s: invalid error_profile %v", addPrefix, rawAdd.GetErrorProfile()))
		}
		if rawAdd.GetCustomHandler() || rawAdd.GetRequestMode() != bladev1.RequestMode_REQUEST_MODE_UNSPECIFIED || rawAdd.GetResponseMode() != bladev1.ResponseMode_RESPONSE_MODE_UNSPECIFIED {
			effCustom := method.HTTP.CustomHandler || rawAdd.GetCustomHandler()
			effReq := rawAdd.GetRequestMode()
			if effReq == bladev1.RequestMode_REQUEST_MODE_UNSPECIFIED && !effCustom {
				effReq = httpOpts.GetRequestMode()
			}
			effResp := rawAdd.GetResponseMode()
			if effResp == bladev1.ResponseMode_RESPONSE_MODE_UNSPECIFIED && !effCustom {
				effResp = httpOpts.GetResponseMode()
			}
			errs = append(errs, validateBindingModes(addPrefix, effCustom, effReq, effResp)...)
		}

		canonical, err := validateSingleBinding(addPrefix, rawAdd.GetMethod(), rawAdd.GetPath())
		if err != nil {
			errs = append(errs, err)
			continue
		}
		routeKey := rawAdd.GetMethod() + " " + canonical
		if prev, exists := seenRoutes[routeKey]; exists {
			errs = append(errs, fmt.Errorf("%s: duplicate HTTP route %q %q (conflicts with %s)", addPrefix, rawAdd.GetMethod(), rawAdd.GetPath(), prev))
		} else {
			seenRoutes[routeKey] = method.FullMethod
		}
	}

	return errs
}

func validateBindingModes(prefix string, custom bool, reqMode bladev1.RequestMode, respMode bladev1.ResponseMode) []error {
	var errs []error
	if custom {
		if reqMode != bladev1.RequestMode_REQUEST_MODE_UNSPECIFIED && reqMode != bladev1.RequestMode_REQUEST_MODE_CUSTOM {
			errs = append(errs, fmt.Errorf("%s: custom_handler=true forbids request_mode %v (must be CUSTOM or UNSPECIFIED)", prefix, reqMode))
		}
		if respMode != bladev1.ResponseMode_RESPONSE_MODE_UNSPECIFIED && respMode != bladev1.ResponseMode_RESPONSE_MODE_CUSTOM {
			errs = append(errs, fmt.Errorf("%s: custom_handler=true forbids response_mode %v (must be CUSTOM or UNSPECIFIED)", prefix, respMode))
		}
		return errs
	}
	if reqMode == bladev1.RequestMode_REQUEST_MODE_UNSPECIFIED || reqMode == bladev1.RequestMode_REQUEST_MODE_CUSTOM {
		errs = append(errs, fmt.Errorf("%s: custom_handler=false requires explicit non-CUSTOM request_mode (got %v)", prefix, reqMode))
	}
	if respMode == bladev1.ResponseMode_RESPONSE_MODE_CUSTOM {
		errs = append(errs, fmt.Errorf("%s: custom_handler=false forbids RESPONSE_MODE_CUSTOM", prefix))
	}
	return errs
}

func validateSingleBinding(prefix, httpMethod, rawPath string) (string, error) {
	if _, ok := allowedHTTPMethods[httpMethod]; !ok {
		return "", fmt.Errorf("%s: method %q must be one of GET, POST, PUT, DELETE", prefix, httpMethod)
	}
	if rawPath == "" || !strings.HasPrefix(rawPath, "/") {
		return "", fmt.Errorf("%s: path %q must start with '/'", prefix, rawPath)
	}
	if strings.ContainsAny(rawPath, " \t\r\n?#") {
		return "", fmt.Errorf("%s: path %q cannot contain whitespace, '?', or '#'", prefix, rawPath)
	}
	if strings.Contains(rawPath, "//") {
		return "", fmt.Errorf("%s: path %q cannot contain '//'", prefix, rawPath)
	}
	canonical, _, err := normalizePathSegments(rawPath)
	if err != nil {
		return "", fmt.Errorf("%s: %w", prefix, err)
	}
	return canonical, nil
}

// normalizePathSegments 同时返回用于全局冲突检测的匿名占位路径（如 /a/{}）和 OpenAPI 路径（如 /a/{id}）。
func normalizePathSegments(rawPath string) (canonical string, openAPI string, err error) {
	if rawPath == "/" {
		return "/", "/", nil
	}
	parts := strings.Split(rawPath[1:], "/")
	canonParts := make([]string, len(parts))
	openAPIParts := make([]string, len(parts))
	seenParams := make(map[string]struct{})
	for i, seg := range parts {
		if seg == "" {
			return "", "", fmt.Errorf("path %q contains empty segment", rawPath)
		}
		switch {
		case strings.HasPrefix(seg, ":"):
			name := seg[1:]
			if !pathParamPattern.MatchString(name) {
				return "", "", fmt.Errorf("path %q has invalid parameter segment %q", rawPath, seg)
			}
			if _, dup := seenParams[name]; dup {
				return "", "", fmt.Errorf("path %q contains duplicate parameter %q", rawPath, name)
			}
			seenParams[name] = struct{}{}
			canonParts[i] = "{}"
			openAPIParts[i] = "{" + name + "}"
		case strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}"):
			name := seg[1 : len(seg)-1]
			if !pathParamPattern.MatchString(name) {
				return "", "", fmt.Errorf("path %q has invalid parameter segment %q", rawPath, seg)
			}
			if _, dup := seenParams[name]; dup {
				return "", "", fmt.Errorf("path %q contains duplicate parameter %q", rawPath, name)
			}
			seenParams[name] = struct{}{}
			canonParts[i] = "{}"
			openAPIParts[i] = "{" + name + "}"
		case strings.ContainsAny(seg, "{}:"):
			return "", "", fmt.Errorf("path %q has malformed segment %q", rawPath, seg)
		default:
			canonParts[i] = seg
			openAPIParts[i] = seg
		}
	}
	return "/" + strings.Join(canonParts, "/"), "/" + strings.Join(openAPIParts, "/"), nil
}

func validateAuthPermissions(prefix string, method MethodSpec, httpOpts *bladev1.HttpBinding) []error {
	errs := validateSingleAuthSpec(prefix, method.Auth, method.RPC.Identity, nil)
	if !method.HasHTTP {
		return errs
	}
	errs = append(errs, validateSingleAuthSpec(prefix+" http", method.HTTP.PrimaryAuth, method.RPC.Identity, httpOpts)...)
	rawAdds := httpOpts.GetAdditionalBindings()
	for i, ab := range method.HTTP.AdditionalBindings {
		var rawAdd *bladev1.HttpBinding
		if i < len(rawAdds) {
			rawAdd = rawAdds[i]
		}
		addPrefix := fmt.Sprintf("%s http.additional_bindings[%d]", prefix, i)
		errs = append(errs, validateSingleAuthSpec(addPrefix, ab.Auth, method.RPC.Identity, rawAdd)...)
	}
	return errs
}

func validateSingleAuthSpec(prefix string, auth AuthSpec, rpcIdentity RpcIdentity, rawBinding *bladev1.HttpBinding) []error {
	var errs []error
	if rawBinding != nil && auth.Access != AccessPermission {
		if len(rawBinding.GetPermissionsOverride()) > 0 {
			errs = append(errs, fmt.Errorf("%s: non-PERMISSION route cannot declare permissions_override", prefix))
		}
		if rawBinding.GetPermissionModeOverride() != bladev1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
			errs = append(errs, fmt.Errorf("%s: non-PERMISSION route cannot declare permission_mode_override", prefix))
		}
		if rawBinding.ExactPermissionOverride != nil && rawBinding.GetExactPermissionOverride() {
			errs = append(errs, fmt.Errorf("%s: non-PERMISSION route cannot set exact_permission_override=true", prefix))
		}
	}
	if auth.OptionalAuth && auth.Access != AccessPublic {
		errs = append(errs, fmt.Errorf("%s: optional_auth=true is only valid when effective access is PUBLIC", prefix))
	}

	switch auth.Access {
	case AccessPublic:
		if len(auth.Permissions) > 0 {
			errs = append(errs, fmt.Errorf("%s: PUBLIC route cannot declare auth.permissions", prefix))
		}
		if auth.ExactPermission {
			errs = append(errs, fmt.Errorf("%s: PUBLIC route cannot set auth.exact_permission=true", prefix))
		}
		if rpcIdentity == RpcIdentityUser {
			errs = append(errs, fmt.Errorf("%s: PUBLIC route cannot require rpc.identity=USER", prefix))
		}
	case AccessAuthenticated:
		if len(auth.Permissions) > 0 {
			errs = append(errs, fmt.Errorf("%s: AUTHENTICATED route cannot declare auth.permissions", prefix))
		}
		if auth.ExactPermission {
			errs = append(errs, fmt.Errorf("%s: AUTHENTICATED route cannot set auth.exact_permission=true", prefix))
		}
	case AccessPermission:
		if len(auth.Permissions) == 0 {
			errs = append(errs, fmt.Errorf("%s: PERMISSION route requires non-empty auth.permissions", prefix))
		}
		seen := make(map[string]struct{}, len(auth.Permissions))
		for _, perm := range auth.Permissions {
			trimmed := strings.TrimSpace(perm)
			if trimmed == "" || trimmed != perm {
				errs = append(errs, fmt.Errorf("%s: auth.permissions entry %q cannot be blank or padded with whitespace", prefix, perm))
				continue
			}
			if _, dup := seen[perm]; dup {
				errs = append(errs, fmt.Errorf("%s: duplicate permission %q in auth.permissions", prefix, perm))
				continue
			}
			seen[perm] = struct{}{}
		}
	}
	return errs
}

func validateInputFieldPath(msg protoreflect.MessageDescriptor, path string, scalarTargetUser bool) error {
	if msg == nil {
		return fmt.Errorf("input message descriptor is nil")
	}
	if strings.TrimSpace(path) != path || path == "" {
		return fmt.Errorf("field path cannot be empty or padded with whitespace")
	}
	segments := strings.Split(path, ".")
	cur := msg
	for i, seg := range segments {
		if seg == "" {
			return fmt.Errorf("empty path segment in %q", path)
		}
		fd := cur.Fields().ByName(protoreflect.Name(seg))
		if fd == nil {
			return fmt.Errorf("field %q not found in message %s", seg, cur.FullName())
		}
		isLast := i == len(segments)-1
		if !isLast {
			if fd.IsMap() || fd.IsList() || fd.Kind() != protoreflect.MessageKind {
				return fmt.Errorf("intermediate field %q in %s must be a singular message", seg, cur.FullName())
			}
			cur = fd.Message()
			continue
		}
		if fd.IsMap() || fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
			return fmt.Errorf("leaf field %q in %s cannot be a message or map", seg, cur.FullName())
		}
		if scalarTargetUser {
			if fd.IsList() {
				return fmt.Errorf("target_user_field %q in %s cannot be repeated", seg, cur.FullName())
			}
			switch fd.Kind() {
			case protoreflect.StringKind, protoreflect.Int64Kind, protoreflect.Uint64Kind, protoreflect.Sint64Kind,
				protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind, protoreflect.Int32Kind, protoreflect.Uint32Kind,
				protoreflect.Sint32Kind, protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind:
			default:
				return fmt.Errorf("target_user_field %q in %s must be string or integer scalar (got %s)", seg, cur.FullName(), fd.Kind())
			}
		}
	}
	return nil
}

func validateQueryInputMessage(prefix string, msg protoreflect.MessageDescriptor) []error {
	if msg == nil {
		return nil
	}
	var errs []error
	fields := msg.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		fOpts := extractFieldOptions(fd)
		if fOpts != nil && fOpts.GetServerInjected() {
			continue
		}
		if fd.IsMap() || fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind || fd.Kind() == protoreflect.BytesKind {
			errs = append(errs, fmt.Errorf("%s: QUERY request_mode forbids non-scalar field %q (kind=%s, map=%v)", prefix, fd.Name(), fd.Kind(), fd.IsMap()))
		}
	}
	return errs
}

func validateMessageTree(
	prefix string,
	root protoreflect.MessageDescriptor,
	isResponse bool,
	validatedMessages map[protoreflect.FullName]bool,
) []error {
	if root == nil {
		return nil
	}
	visited := make(map[protoreflect.FullName]bool)
	return walkValidateMessage(prefix, root, isResponse, visited, validatedMessages)
}

func walkValidateMessage(
	prefix string,
	msg protoreflect.MessageDescriptor,
	isResponse bool,
	visited map[protoreflect.FullName]bool,
	validatedMessages map[protoreflect.FullName]bool,
) []error {
	if msg == nil || visited[msg.FullName()] {
		return nil
	}
	visited[msg.FullName()] = true

	var errs []error
	checkSelf := !validatedMessages[msg.FullName()]
	snakeNames := make(map[string]protoreflect.Name, msg.Fields().Len())
	camelNames := make(map[string]protoreflect.Name, msg.Fields().Len())
	aliasNames := make(map[string]protoreflect.Name)

	fields := msg.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		fOpts := extractFieldOptions(fd)
		fieldCtx := fmt.Sprintf("%s (%s.%s)", prefix, msg.FullName(), fd.Name())

		if isResponse && fOpts != nil {
			if fOpts.GetWriteOnly() {
				errs = append(errs, fmt.Errorf("%s: write_only field is forbidden in response message", fieldCtx))
			}
			if fOpts.GetServerInjected() {
				errs = append(errs, fmt.Errorf("%s: server_injected field is forbidden in response message", fieldCtx))
			}
		}

		if checkSelf {
			if fOpts != nil {
				if fOpts.GetServerInjected() && fOpts.GetRequired() {
					errs = append(errs, fmt.Errorf("%s: field cannot be both server_injected and required", fieldCtx))
				}
				if mask := fOpts.GetMask(); mask != "" {
					if !IsSupportedMaskRule(mask) {
						errs = append(errs, fmt.Errorf("%s: unsupported mask rule %q", fieldCtx, mask))
					}
					if fd.IsMap() || fd.Kind() != protoreflect.StringKind {
						errs = append(errs, fmt.Errorf("%s: mask rule %q is only valid on string or repeated string fields (got %s)", fieldCtx, mask, fd.Kind()))
					}
				}
				if fOpts.GetIdString() && !isValidIDStringField(fd) {
					errs = append(errs, fmt.Errorf("%s: id_string is only valid on string or 64-bit integer fields (got %s, map=%v)", fieldCtx, fd.Kind(), fd.IsMap()))
				}
				if override := fOpts.GetJsonNameOverride(); override != "" {
					if !jsonNameOverridePattern.MatchString(override) {
						errs = append(errs, fmt.Errorf("%s: invalid json_name_override %q (must match ^[A-Za-z_][A-Za-z0-9_-]*$)", fieldCtx, override))
					}
				}
				seenFieldAliases := make(map[string]struct{}, len(fOpts.GetQueryAliases()))
				for _, alias := range fOpts.GetQueryAliases() {
					if !jsonNameOverridePattern.MatchString(alias) {
						errs = append(errs, fmt.Errorf("%s: invalid query_aliases entry %q (must match ^[A-Za-z_][A-Za-z0-9_-]*$)", fieldCtx, alias))
						continue
					}
					if _, dup := seenFieldAliases[alias]; dup {
						errs = append(errs, fmt.Errorf("%s: duplicate query_aliases entry %q", fieldCtx, alias))
						continue
					}
					seenFieldAliases[alias] = struct{}{}
					if prev, exists := aliasNames[alias]; exists && prev != fd.Name() {
						errs = append(errs, fmt.Errorf("%s: query_aliases entry %q collides with field %s", fieldCtx, alias, prev))
					} else {
						aliasNames[alias] = fd.Name()
					}
				}
			}

			snakeName := string(fd.Name())
			camelName := fd.JSONName()
			if fOpts != nil && fOpts.GetJsonNameOverride() != "" {
				snakeName = fOpts.GetJsonNameOverride()
				camelName = fOpts.GetJsonNameOverride()
			}
			if prev, exists := snakeNames[snakeName]; exists {
				errs = append(errs, fmt.Errorf("%s: SNAKE_CASE json name %q collides with field %s", fieldCtx, snakeName, prev))
			} else {
				snakeNames[snakeName] = fd.Name()
			}
			if prev, exists := camelNames[camelName]; exists {
				errs = append(errs, fmt.Errorf("%s: CAMEL_CASE json name %q collides with field %s", fieldCtx, camelName, prev))
			} else {
				camelNames[camelName] = fd.Name()
			}
			if prev, exists := aliasNames[snakeName]; exists && prev != fd.Name() {
				errs = append(errs, fmt.Errorf("%s: SNAKE_CASE query key %q collides with query_aliases of field %s", fieldCtx, snakeName, prev))
			}
			if prev, exists := aliasNames[camelName]; exists && prev != fd.Name() {
				errs = append(errs, fmt.Errorf("%s: CAMEL_CASE query key %q collides with query_aliases of field %s", fieldCtx, camelName, prev))
			}
		}

		if fd.IsMap() {
			val := fd.MapValue()
			if val != nil && (val.Kind() == protoreflect.MessageKind || val.Kind() == protoreflect.GroupKind) {
				errs = append(errs, walkValidateMessage(prefix, val.Message(), isResponse, visited, validatedMessages)...)
			}
			continue
		}
		if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
			errs = append(errs, walkValidateMessage(prefix, fd.Message(), isResponse, visited, validatedMessages)...)
		}
	}

	if checkSelf {
		validatedMessages[msg.FullName()] = true
	}
	return errs
}

func isValidIDStringField(fd protoreflect.FieldDescriptor) bool {
	if fd.IsMap() {
		return false
	}
	switch fd.Kind() {
	case protoreflect.StringKind, protoreflect.Int64Kind, protoreflect.Uint64Kind,
		protoreflect.Sint64Kind, protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind:
		return true
	default:
		return false
	}
}

func validServiceRPCIdentity(v bladev1.RpcIdentity) bool {
	switch v {
	case bladev1.RpcIdentity_RPC_IDENTITY_UNSPECIFIED,
		bladev1.RpcIdentity_USER,
		bladev1.RpcIdentity_MACHINE,
		bladev1.RpcIdentity_EITHER:
		return true
	default:
		return false
	}
}

func validMethodRPCIdentity(v bladev1.RpcIdentity) bool {
	switch v {
	case bladev1.RpcIdentity_RPC_IDENTITY_UNSPECIFIED,
		bladev1.RpcIdentity_INHERIT,
		bladev1.RpcIdentity_USER,
		bladev1.RpcIdentity_MACHINE,
		bladev1.RpcIdentity_EITHER:
		return true
	default:
		return false
	}
}

func validBackendAuthMode(v bladev1.BackendAuthMode) bool {
	switch v {
	case bladev1.BackendAuthMode_BACKEND_AUTH_MODE_UNSPECIFIED,
		bladev1.BackendAuthMode_REALTIME_RESOLVE,
		bladev1.BackendAuthMode_GATEWAY_DELEGATED:
		return true
	default:
		return false
	}
}

func validJSONNaming(v bladev1.JsonNaming) bool {
	switch v {
	case bladev1.JsonNaming_JSON_NAMING_UNSPECIFIED,
		bladev1.JsonNaming_SNAKE_CASE,
		bladev1.JsonNaming_CAMEL_CASE:
		return true
	default:
		return false
	}
}

func validTenantMode(v bladev1.TenantMode) bool {
	switch v {
	case bladev1.TenantMode_TENANT_MODE_UNSPECIFIED,
		bladev1.TenantMode_REQUIRED,
		bladev1.TenantMode_COMMERCE_FIXED,
		bladev1.TenantMode_OPTIONAL,
		bladev1.TenantMode_PLATFORM_ONLY:
		return true
	default:
		return false
	}
}

func validErrorProfile(v bladev1.ErrorProfile) bool {
	switch v {
	case bladev1.ErrorProfile_ERROR_PROFILE_UNSPECIFIED,
		bladev1.ErrorProfile_STANDARD,
		bladev1.ErrorProfile_COMMERCE,
		bladev1.ErrorProfile_PAYMENT,
		bladev1.ErrorProfile_VPN_ACCOUNT,
		bladev1.ErrorProfile_VPN_MANAGED,
		bladev1.ErrorProfile_VPN_PANEL,
		bladev1.ErrorProfile_VPN_PLAN,
		bladev1.ErrorProfile_VPN_SUBSCRIPTION:
		return true
	default:
		return false
	}
}

func validRequestMode(v bladev1.RequestMode) bool {
	switch v {
	case bladev1.RequestMode_REQUEST_MODE_UNSPECIFIED,
		bladev1.RequestMode_JSON_STRICT,
		bladev1.RequestMode_JSON,
		bladev1.RequestMode_QUERY,
		bladev1.RequestMode_ID_LIST,
		bladev1.RequestMode_REQUEST_MODE_CUSTOM:
		return true
	default:
		return false
	}
}

func validResponseMode(v bladev1.ResponseMode) bool {
	switch v {
	case bladev1.ResponseMode_RESPONSE_MODE_UNSPECIFIED,
		bladev1.ResponseMode_PROTO_JSON,
		bladev1.ResponseMode_VO_ADAPTER,
		bladev1.ResponseMode_RESPONSE_MODE_CUSTOM:
		return true
	default:
		return false
	}
}

func validIdempotentMode(v bladev1.IdempotentMode) bool {
	switch v {
	case bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED,
		bladev1.IdempotentMode_DEFAULT,
		bladev1.IdempotentMode_BYPASS_REPLAY,
		bladev1.IdempotentMode_HEADER_KEY:
		return true
	default:
		return false
	}
}

func validAccessLevel(v bladev1.AccessLevel) bool {
	switch v {
	case bladev1.AccessLevel_ACCESS_LEVEL_UNSPECIFIED,
		bladev1.AccessLevel_PUBLIC,
		bladev1.AccessLevel_AUTHENTICATED,
		bladev1.AccessLevel_PERMISSION:
		return true
	default:
		return false
	}
}

func validPermissionMode(v bladev1.PermissionMode) bool {
	switch v {
	case bladev1.PermissionMode_PERMISSION_MODE_UNSPECIFIED,
		bladev1.PermissionMode_ALL,
		bladev1.PermissionMode_ANY:
		return true
	default:
		return false
	}
}
