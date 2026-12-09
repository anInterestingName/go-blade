package contract

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

var contractExtensionTypes = func() *protoregistry.Types {
	t := new(protoregistry.Types)
	_ = t.RegisterExtension(bladev1.E_Service)
	_ = t.RegisterExtension(bladev1.E_Method)
	_ = t.RegisterExtension(bladev1.E_Field)
	return t
}()

// Registry 保存通过全量契约校验的只读服务、方法与 HTTP 路由索引。
type Registry struct {
	services         []ServiceSpec
	serviceMap       map[string]ServiceSpec
	methodMap        map[string]MethodSpec
	httpRoutes       []HTTPRouteSpec
	publicPath       []string
	optionalAuthPath []string
}

// Load 解析传入的 Protobuf 文件描述符集合，跳过尚未标注契约的过渡期服务，并对所有已标注契约执行 Fail-Closed 校验。
func Load(files ...protoreflect.FileDescriptor) (*Registry, error) {
	return loadWithOptions(false, files...)
}

// LoadStrict 解析传入的 Protobuf 文件描述符集合，要求每个包含 Service 的文件都必须完整标注 blade.v1.service 契约。
func LoadStrict(files ...protoreflect.FileDescriptor) (*Registry, error) {
	return loadWithOptions(true, files...)
}

func loadWithOptions(requireAllAnnotated bool, files ...protoreflect.FileDescriptor) (*Registry, error) {
	if len(files) == 0 {
		return nil, errors.New("contract: at least one FileDescriptor is required")
	}

	seenFiles := make(map[string]struct{}, len(files))
	seenServices := make(map[string]struct{})
	seenRoutes := make(map[string]string)
	validatedMessages := make(map[protoreflect.FullName]bool)

	var errs []error
	var services []ServiceSpec

	for idx, file := range files {
		if file == nil {
			errs = append(errs, fmt.Errorf("contract: FileDescriptor at index %d is nil", idx))
			continue
		}
		if _, dup := seenFiles[file.Path()]; dup {
			errs = append(errs, fmt.Errorf("contract: duplicate FileDescriptor %q", file.Path()))
			continue
		}
		seenFiles[file.Path()] = struct{}{}

		svcList := file.Services()
		for i := 0; i < svcList.Len(); i++ {
			sd := svcList.Get(i)
			fullName := string(sd.FullName())
			if _, dup := seenServices[fullName]; dup {
				errs = append(errs, fmt.Errorf("contract: duplicate service %q", fullName))
				continue
			}
			seenServices[fullName] = struct{}{}

			svcOpts := extractServiceOptions(sd)
			hasMethodAnn := hasAnyMethodAnnotation(sd)

			if svcOpts == nil {
				if hasMethodAnn {
					errs = append(errs, fmt.Errorf("service %s: method has blade.v1.method annotation but service lacks blade.v1.service", fullName))
					continue
				}
				if requireAllAnnotated {
					errs = append(errs, fmt.Errorf("service %s: missing required blade.v1.service annotation", fullName))
					continue
				}
				continue
			}

			svcSpec := buildServiceSpec(file, sd, svcOpts)
			errs = append(errs, validateServiceSpec(&svcSpec, svcOpts)...)

			methods := sd.Methods()
			svcSpec.Methods = make([]MethodSpec, 0, methods.Len())
			for j := 0; j < methods.Len(); j++ {
				md := methods.Get(j)
				mOpts := extractMethodOptions(md)
				mSpec := buildMethodSpec(svcSpec, md, mOpts)
				errs = append(errs, validateMethodContract(svcSpec, mSpec, mOpts, seenRoutes, validatedMessages)...)
				svcSpec.Methods = append(svcSpec.Methods, mSpec)
			}

			sort.Slice(svcSpec.Methods, func(a, b int) bool {
				return svcSpec.Methods[a].FullMethod < svcSpec.Methods[b].FullMethod
			})
			services = append(services, svcSpec)
		}
	}

	if len(services) == 0 && len(errs) == 0 {
		errs = append(errs, errors.New("contract: no annotated services found in provided descriptors"))
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	sort.Slice(services, func(i, j int) bool {
		return services[i].FullName < services[j].FullName
	})

	reg := &Registry{
		services:   services,
		serviceMap: make(map[string]ServiceSpec, len(services)),
		methodMap:  make(map[string]MethodSpec),
	}

	publicSet := make(map[string]struct{})
	optionalAuthSet := make(map[string]struct{})
	for _, svc := range services {
		reg.serviceMap[svc.FullName] = svc
		for _, m := range svc.Methods {
			reg.methodMap[m.FullMethod] = m
			if !m.HasHTTP {
				continue
			}
			mCopy := cloneMethodSpec(m)
			primaryAuth := cloneAuthSpec(m.HTTP.PrimaryAuth)
			mCopy.Auth = cloneAuthSpec(primaryAuth)
			primaryBinding := HTTPBindingSpec{
				Method:           m.HTTP.Method,
				Path:             m.HTTP.Path,
				NormalizedPath:   m.HTTP.NormalizedPath,
				RequestMode:      m.HTTP.RequestMode,
				ResponseMode:     m.HTTP.ResponseMode,
				CustomHandler:    m.HTTP.CustomHandler,
				JsonNaming:       m.HTTP.JsonNaming,
				NoStore:          m.HTTP.NoStore,
				OmitAuditPayload: m.HTTP.OmitAuditPayload,
				MaxBodyBytes:     m.HTTP.MaxBodyBytes,
				IdempotentMode:   m.HTTP.IdempotentMode,
				AuditObjectField: m.HTTP.AuditObjectField,
				AuditTargetField: m.HTTP.AuditTargetField,
				RateLimitGroup:   m.HTTP.RateLimitGroup,
				SkipAudit:        m.HTTP.SkipAudit,
				SkipErrorLog:     m.HTTP.SkipErrorLog,
				ErrorProfile:     m.HTTP.ErrorProfile,
				BeforeInvokeHook: m.HTTP.BeforeInvokeHook,
				Auth:             primaryAuth,
			}
			reg.httpRoutes = append(reg.httpRoutes, HTTPRouteSpec{
				HTTPMethod:          m.HTTP.Method,
				Path:                m.HTTP.Path,
				NormalizedPath:      m.HTTP.NormalizedPath,
				IsAdditionalBinding: false,
				BindingIndex:        -1,
				Binding:             primaryBinding,
				FullMethod:          m.FullMethod,
				Method:              &mCopy,
			})
			if primaryAuth.Access == AccessPublic {
				publicSet[m.HTTP.Path] = struct{}{}
				if primaryAuth.OptionalAuth {
					optionalAuthSet[m.HTTP.Path] = struct{}{}
				}
			}
			for idx, ab := range m.HTTP.AdditionalBindings {
				abCopy := cloneMethodSpec(m)
				abCopy.Auth = cloneAuthSpec(ab.Auth)
				reg.httpRoutes = append(reg.httpRoutes, HTTPRouteSpec{
					HTTPMethod:          ab.Method,
					Path:                ab.Path,
					NormalizedPath:      ab.NormalizedPath,
					IsAdditionalBinding: true,
					BindingIndex:        idx,
					Binding:             cloneHTTPBindingSpec(ab),
					FullMethod:          m.FullMethod,
					Method:              &abCopy,
				})
				if ab.Auth.Access == AccessPublic {
					publicSet[ab.Path] = struct{}{}
					if ab.Auth.OptionalAuth {
						optionalAuthSet[ab.Path] = struct{}{}
					}
				}
			}
		}
	}

	sort.Slice(reg.httpRoutes, func(i, j int) bool {
		a, b := reg.httpRoutes[i], reg.httpRoutes[j]
		if a.NormalizedPath != b.NormalizedPath {
			return a.NormalizedPath < b.NormalizedPath
		}
		if a.HTTPMethod != b.HTTPMethod {
			return a.HTTPMethod < b.HTTPMethod
		}
		return a.FullMethod < b.FullMethod
	})

	reg.publicPath = make([]string, 0, len(publicSet))
	for p := range publicSet {
		reg.publicPath = append(reg.publicPath, p)
	}
	sort.Strings(reg.publicPath)

	reg.optionalAuthPath = make([]string, 0, len(optionalAuthSet))
	for p := range optionalAuthSet {
		reg.optionalAuthPath = append(reg.optionalAuthPath, p)
	}
	sort.Strings(reg.optionalAuthPath)

	return reg, nil
}

// Services 返回按服务全名排序的所有已注册服务契约切片副本。
func (r *Registry) Services() []ServiceSpec {
	if r == nil {
		return nil
	}
	out := make([]ServiceSpec, len(r.services))
	for i, svc := range r.services {
		out[i] = cloneServiceSpec(svc)
	}
	return out
}

// Service 按 Protobuf 服务全名（如 commerce.v1.CommercePaymentService）查找服务契约副本。
func (r *Registry) Service(fullName string) (*ServiceSpec, bool) {
	if r == nil {
		return nil, false
	}
	svc, ok := r.serviceMap[fullName]
	if !ok {
		return nil, false
	}
	cp := cloneServiceSpec(svc)
	return &cp, true
}

// Method 按 gRPC 完整方法名（如 /commerce.v1.CommercePaymentService/SaveCustomRechargePolicy）查找方法契约副本。
func (r *Registry) Method(fullMethod string) (*MethodSpec, bool) {
	if r == nil {
		return nil, false
	}
	m, ok := r.methodMap[fullMethod]
	if !ok {
		return nil, false
	}
	cp := cloneMethodSpec(m)
	return &cp, true
}

// HTTPRoutes 返回包含 additional_bindings 在内的全部已展开 HTTP 路由契约副本。
func (r *Registry) HTTPRoutes() []HTTPRouteSpec {
	if r == nil {
		return nil
	}
	out := make([]HTTPRouteSpec, len(r.httpRoutes))
	for i, route := range r.httpRoutes {
		out[i] = route
		out[i].Binding = cloneHTTPBindingSpec(route.Binding)
		if route.Method != nil {
			cp := cloneMethodSpec(*route.Method)
			out[i].Method = &cp
		}
	}
	return out
}

// PublicPaths 返回去重并排序后的全部 PUBLIC 访问级别 HTTP 路径副本。
func (r *Registry) PublicPaths() []string {
	if r == nil {
		return nil
	}
	return slices.Clone(r.publicPath)
}

// OptionalAuthPaths 返回去重并排序后的全部启用 optional_auth 的 PUBLIC HTTP 路径副本。
func (r *Registry) OptionalAuthPaths() []string {
	if r == nil {
		return nil
	}
	return slices.Clone(r.optionalAuthPath)
}

var fieldsOfCache sync.Map // map[protoreflect.MessageDescriptor][]FieldSpec

// FieldsOf 提取并缓存指定 Protobuf 消息描述符顶层字段的契约元数据切片（返回值仅限只读消费）。
func FieldsOf(msg protoreflect.MessageDescriptor) []FieldSpec {
	if msg == nil {
		return nil
	}
	if cached, ok := fieldsOfCache.Load(msg); ok {
		return cached.([]FieldSpec)
	}
	specs := extractFieldSpecs(msg)
	actual, _ := fieldsOfCache.LoadOrStore(msg, specs)
	return actual.([]FieldSpec)
}

func buildServiceSpec(file protoreflect.FileDescriptor, sd protoreflect.ServiceDescriptor, opts *bladev1.ServiceOptions) ServiceSpec {
	profile := opts.GetDefaultHttpProfile()
	jsonNaming := convertJSONNaming(profile.GetJsonNaming())
	if jsonNaming == JsonNamingUnspecified {
		jsonNaming = JsonNamingSnakeCase
	}
	errProfile := convertErrorProfile(profile.GetErrorProfile())
	if errProfile == ErrorProfileUnspecified {
		errProfile = ErrorProfileStandard
	}
	return ServiceSpec{
		FullName:           string(sd.FullName()),
		ShortName:          string(sd.Name()),
		Package:            string(file.Package()),
		LogicalService:     opts.GetLogicalService(),
		DefaultRPCScope:    opts.GetDefaultRpcScope(),
		DefaultRPCIdentity: convertServiceRPCIdentity(opts.GetDefaultRpcIdentity()),
		GatewayExposed:     opts.GetGatewayExposed(),
		BackendAuthMode:    convertBackendAuthMode(opts.GetBackendAuthMode()),
		DefaultHTTPProfile: HTTPProfileSpec{
			JsonNaming:       jsonNaming,
			NoStore:          profile.GetNoStore(),
			OmitAuditPayload: profile.GetOmitAuditPayload(),
			MaxBodyBytes:     profile.GetMaxBodyBytes(),
			TenantMode:       convertTenantMode(profile.GetTenantMode()),
			ErrorProfile:     errProfile,
		},
		Descriptor: sd,
	}
}

func buildMethodSpec(svc ServiceSpec, md protoreflect.MethodDescriptor, opts *bladev1.MethodOptions) MethodSpec {
	fullMethod := fmt.Sprintf("/%s/%s", svc.FullName, md.Name())

	spec := MethodSpec{
		Name:             string(md.Name()),
		FullMethod:       fullMethod,
		ServiceFullName:  svc.FullName,
		ServiceShortName: svc.ShortName,
		LogicalService:   svc.LogicalService,
		Input:            md.Input(),
		Output:           md.Output(),
		InputFields:      extractFieldSpecs(md.Input()),
		OutputFields:     extractFieldSpecs(md.Output()),
		Descriptor:       md,
	}

	authOpts := opts.GetAuth()
	effBackendAuth := svc.BackendAuthMode
	if authOpts != nil && authOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_BACKEND_AUTH_MODE_UNSPECIFIED {
		effBackendAuth = convertBackendAuthMode(authOpts.GetBackendAuthMode())
	}
	effTenantMode := svc.DefaultHTTPProfile.TenantMode
	if authOpts != nil && authOpts.GetTenantMode() != bladev1.TenantMode_TENANT_MODE_UNSPECIFIED {
		effTenantMode = convertTenantMode(authOpts.GetTenantMode())
	}
	effAccess := AccessLevelUnspecified
	if authOpts != nil {
		effAccess = convertAccessLevel(authOpts.GetAccess())
	}
	effPermMode := PermissionModeUnspecified
	if effAccess == AccessPermission {
		effPermMode = PermissionModeAll
	}
	if authOpts != nil && authOpts.GetPermissionMode() != bladev1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		effPermMode = convertPermissionMode(authOpts.GetPermissionMode())
	}
	spec.Auth = AuthSpec{
		Access:          effAccess,
		Permissions:     slices.Clone(authOpts.GetPermissions()),
		PermissionMode:  effPermMode,
		ExactPermission: authOpts.GetExactPermission(),
		BackendAuthMode: effBackendAuth,
		TenantMode:      effTenantMode,
		TargetUserField: authOpts.GetTargetUserField(),
		OptionalAuth:    authOpts.GetOptionalAuth(),
	}

	httpOpts := opts.GetHttp()
	if httpOpts != nil {
		spec.HasHTTP = true
		spec.HTTP = resolveHTTPSpec(svc.DefaultHTTPProfile, httpOpts, spec.Auth)
	}

	rpcOpts := opts.GetRpc()
	effIdentity := svc.DefaultRPCIdentity
	if rpcOpts != nil {
		if id := rpcOpts.GetIdentity(); id != bladev1.RpcIdentity_RPC_IDENTITY_UNSPECIFIED && id != bladev1.RpcIdentity_INHERIT {
			effIdentity = convertMethodRPCIdentity(id)
		}
	}
	effScope := svc.DefaultRPCScope
	if rpcOpts != nil && rpcOpts.GetScope() != "" {
		effScope = rpcOpts.GetScope()
	}
	effRetryable := spec.HasHTTP && spec.HTTP.Method == "GET"
	if rpcOpts != nil && rpcOpts.Retryable != nil {
		effRetryable = rpcOpts.GetRetryable()
	}
	var effTimeout int32
	if rpcOpts != nil && rpcOpts.TimeoutMs != nil {
		effTimeout = rpcOpts.GetTimeoutMs()
	}
	spec.RPC = RPCSpec{
		Identity:  effIdentity,
		Callers:   slices.Clone(rpcOpts.GetCallers()),
		Scope:     effScope,
		Retryable: effRetryable,
		TimeoutMs: effTimeout,
	}

	return spec
}

func resolveHTTPSpec(profile HTTPProfileSpec, httpOpts *bladev1.HttpBinding, methodAuth AuthSpec) HTTPSpec {
	reqMode := convertRequestMode(httpOpts.GetRequestMode())
	respMode := convertResponseMode(httpOpts.GetResponseMode())
	if httpOpts.GetCustomHandler() {
		if reqMode == RequestModeUnspecified {
			reqMode = RequestModeCustom
		}
		if respMode == ResponseModeUnspecified {
			respMode = ResponseModeCustom
		}
	} else if respMode == ResponseModeUnspecified {
		respMode = ResponseModeProtoJSON
	}

	jsonNaming := profile.JsonNaming
	if httpOpts.GetJsonNaming() != bladev1.JsonNaming_JSON_NAMING_UNSPECIFIED {
		jsonNaming = convertJSONNaming(httpOpts.GetJsonNaming())
	}
	noStore := profile.NoStore
	if httpOpts.NoStore != nil {
		noStore = httpOpts.GetNoStore()
	}
	omitAudit := profile.OmitAuditPayload
	if httpOpts.OmitAuditPayload != nil {
		omitAudit = httpOpts.GetOmitAuditPayload()
	}
	maxBody := profile.MaxBodyBytes
	if httpOpts.MaxBodyBytes != nil {
		maxBody = httpOpts.GetMaxBodyBytes()
	}
	idempotent := IdempotentDefault
	if httpOpts.GetIdempotentMode() != bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED {
		idempotent = convertIdempotentMode(httpOpts.GetIdempotentMode())
	}
	errProfile := profile.ErrorProfile
	if httpOpts.GetErrorProfile() != bladev1.ErrorProfile_ERROR_PROFILE_UNSPECIFIED {
		errProfile = convertErrorProfile(httpOpts.GetErrorProfile())
	}

	_, openAPIPath, _ := normalizePathSegments(httpOpts.GetPath())
	primaryAuth := resolveBindingAuth(methodAuth, httpOpts)

	out := HTTPSpec{
		Method:           httpOpts.GetMethod(),
		Path:             httpOpts.GetPath(),
		NormalizedPath:   openAPIPath,
		RequestMode:      reqMode,
		ResponseMode:     respMode,
		CustomHandler:    httpOpts.GetCustomHandler(),
		JsonNaming:       jsonNaming,
		NoStore:          noStore,
		OmitAuditPayload: omitAudit,
		MaxBodyBytes:     maxBody,
		IdempotentMode:   idempotent,
		AuditObjectField: httpOpts.GetAuditObjectField(),
		AuditTargetField: httpOpts.GetAuditTargetField(),
		RateLimitGroup:   httpOpts.GetRateLimitGroup(),
		SkipAudit:        httpOpts.GetSkipAudit(),
		SkipErrorLog:     httpOpts.GetSkipErrorLog(),
		ErrorProfile:     errProfile,
		BeforeInvokeHook: httpOpts.GetBeforeInvokeHook(),
		PrimaryAuth:      primaryAuth,
	}

	for _, ab := range httpOpts.GetAdditionalBindings() {
		abCustom := out.CustomHandler || ab.GetCustomHandler()
		abReq := out.RequestMode
		if ab.GetRequestMode() != bladev1.RequestMode_REQUEST_MODE_UNSPECIFIED {
			abReq = convertRequestMode(ab.GetRequestMode())
		} else if ab.GetCustomHandler() {
			abReq = RequestModeCustom
		}
		abResp := out.ResponseMode
		if ab.GetResponseMode() != bladev1.ResponseMode_RESPONSE_MODE_UNSPECIFIED {
			abResp = convertResponseMode(ab.GetResponseMode())
		} else if ab.GetCustomHandler() {
			abResp = ResponseModeCustom
		}
		abNaming := out.JsonNaming
		if ab.GetJsonNaming() != bladev1.JsonNaming_JSON_NAMING_UNSPECIFIED {
			abNaming = convertJSONNaming(ab.GetJsonNaming())
		}
		abNoStore := out.NoStore
		if ab.NoStore != nil {
			abNoStore = ab.GetNoStore()
		}
		abOmitAudit := out.OmitAuditPayload
		if ab.OmitAuditPayload != nil {
			abOmitAudit = ab.GetOmitAuditPayload()
		}
		abMaxBody := out.MaxBodyBytes
		if ab.MaxBodyBytes != nil {
			abMaxBody = ab.GetMaxBodyBytes()
		}
		abIdempotent := out.IdempotentMode
		if ab.GetIdempotentMode() != bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED {
			abIdempotent = convertIdempotentMode(ab.GetIdempotentMode())
		}
		abAuditObj := out.AuditObjectField
		if ab.GetAuditObjectField() != "" {
			abAuditObj = ab.GetAuditObjectField()
		}
		abAuditTarget := out.AuditTargetField
		if ab.GetAuditTargetField() != "" {
			abAuditTarget = ab.GetAuditTargetField()
		}
		abRateLimit := out.RateLimitGroup
		if ab.GetRateLimitGroup() != "" {
			abRateLimit = ab.GetRateLimitGroup()
		}
		abSkipAudit := out.SkipAudit
		if ab.SkipAudit != nil {
			abSkipAudit = ab.GetSkipAudit()
		}
		abSkipErrorLog := out.SkipErrorLog
		if ab.SkipErrorLog != nil {
			abSkipErrorLog = ab.GetSkipErrorLog()
		}
		abErrProfile := out.ErrorProfile
		if ab.GetErrorProfile() != bladev1.ErrorProfile_ERROR_PROFILE_UNSPECIFIED {
			abErrProfile = convertErrorProfile(ab.GetErrorProfile())
		}
		abBeforeInvoke := out.BeforeInvokeHook || ab.GetBeforeInvokeHook()
		_, abOpenAPIPath, _ := normalizePathSegments(ab.GetPath())
		abAuth := resolveBindingAuth(methodAuth, ab)

		out.AdditionalBindings = append(out.AdditionalBindings, HTTPBindingSpec{
			Method:           ab.GetMethod(),
			Path:             ab.GetPath(),
			NormalizedPath:   abOpenAPIPath,
			RequestMode:      abReq,
			ResponseMode:     abResp,
			CustomHandler:    abCustom,
			JsonNaming:       abNaming,
			NoStore:          abNoStore,
			OmitAuditPayload: abOmitAudit,
			MaxBodyBytes:     abMaxBody,
			IdempotentMode:   abIdempotent,
			AuditObjectField: abAuditObj,
			AuditTargetField: abAuditTarget,
			RateLimitGroup:   abRateLimit,
			SkipAudit:        abSkipAudit,
			SkipErrorLog:     abSkipErrorLog,
			ErrorProfile:     abErrProfile,
			BeforeInvokeHook: abBeforeInvoke,
			Auth:             abAuth,
		})
	}

	return out
}

func resolveBindingAuth(methodAuth AuthSpec, b *bladev1.HttpBinding) AuthSpec {
	eff := cloneAuthSpec(methodAuth)
	if b == nil {
		return eff
	}

	if b.GetAccessOverride() != bladev1.AccessLevel_ACCESS_LEVEL_UNSPECIFIED {
		eff.Access = convertAccessLevel(b.GetAccessOverride())
		if len(b.GetPermissionsOverride()) == 0 {
			eff.Permissions = nil
		}
		if b.GetPermissionModeOverride() == bladev1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
			if eff.Access == AccessPermission {
				eff.PermissionMode = PermissionModeAll
			} else {
				eff.PermissionMode = PermissionModeUnspecified
			}
		}
		if b.ExactPermissionOverride == nil && eff.Access != AccessPermission {
			eff.ExactPermission = false
		}
		if b.OptionalAuth == nil && eff.Access != AccessPublic {
			eff.OptionalAuth = false
		}
	}

	if perms := b.GetPermissionsOverride(); len(perms) > 0 {
		eff.Permissions = slices.Clone(perms)
	}
	if b.GetPermissionModeOverride() != bladev1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		eff.PermissionMode = convertPermissionMode(b.GetPermissionModeOverride())
	} else if eff.Access == AccessPermission && eff.PermissionMode == PermissionModeUnspecified {
		eff.PermissionMode = PermissionModeAll
	}
	if b.ExactPermissionOverride != nil {
		eff.ExactPermission = b.GetExactPermissionOverride()
	}
	if b.GetTenantModeOverride() != bladev1.TenantMode_TENANT_MODE_UNSPECIFIED {
		eff.TenantMode = convertTenantMode(b.GetTenantModeOverride())
	}
	if b.OptionalAuth != nil {
		eff.OptionalAuth = b.GetOptionalAuth()
	}

	return eff
}

func extractFieldSpecs(msg protoreflect.MessageDescriptor) []FieldSpec {
	if msg == nil {
		return nil
	}
	fields := msg.Fields()
	out := make([]FieldSpec, 0, fields.Len())
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		fOpts := extractFieldOptions(fd)
		out = append(out, FieldSpec{
			Name:             string(fd.Name()),
			JSONName:         fd.JSONName(),
			Required:         fOpts.GetRequired(),
			Mask:             fOpts.GetMask(),
			WriteOnly:        fOpts.GetWriteOnly(),
			ServerInjected:   fOpts.GetServerInjected(),
			IDString:         fOpts.GetIdString(),
			JSONNameOverride: fOpts.GetJsonNameOverride(),
			QueryAliases:     slices.Clone(fOpts.GetQueryAliases()),
			Descriptor:       fd,
		})
	}
	return out
}

func hasAnyMethodAnnotation(sd protoreflect.ServiceDescriptor) bool {
	methods := sd.Methods()
	for i := 0; i < methods.Len(); i++ {
		if extractMethodOptions(methods.Get(i)) != nil {
			return true
		}
	}
	return false
}

func extractServiceOptions(sd protoreflect.ServiceDescriptor) *bladev1.ServiceOptions {
	return getProtoExtension[*bladev1.ServiceOptions](sd.Options(), bladev1.E_Service)
}

func extractMethodOptions(md protoreflect.MethodDescriptor) *bladev1.MethodOptions {
	return getProtoExtension[*bladev1.MethodOptions](md.Options(), bladev1.E_Method)
}

func extractFieldOptions(fd protoreflect.FieldDescriptor) *bladev1.FieldOptions {
	return getProtoExtension[*bladev1.FieldOptions](fd.Options(), bladev1.E_Field)
}

func getProtoExtension[T proto.Message](opts protoreflect.ProtoMessage, xt protoreflect.ExtensionType) T {
	var zero T
	if opts == nil || !opts.ProtoReflect().IsValid() {
		return zero
	}
	if proto.HasExtension(opts, xt) {
		val, ok := proto.GetExtension(opts, xt).(T)
		if ok {
			return val
		}
		return zero
	}
	unknown := opts.ProtoReflect().GetUnknown()
	if len(unknown) == 0 {
		return zero
	}
	cloned := proto.Clone(opts)
	raw, err := proto.Marshal(cloned)
	if err != nil {
		return zero
	}
	redecoded := cloned.ProtoReflect().New().Interface()
	if err := (proto.UnmarshalOptions{Resolver: contractExtensionTypes}).Unmarshal(raw, redecoded); err != nil {
		return zero
	}
	if !proto.HasExtension(redecoded, xt) {
		return zero
	}
	val, ok := proto.GetExtension(redecoded, xt).(T)
	if !ok {
		return zero
	}
	return val
}

func convertServiceRPCIdentity(v bladev1.RpcIdentity) RpcIdentity {
	switch v {
	case bladev1.RpcIdentity_USER:
		return RpcIdentityUser
	case bladev1.RpcIdentity_MACHINE:
		return RpcIdentityMachine
	case bladev1.RpcIdentity_EITHER:
		return RpcIdentityEither
	default:
		return RpcIdentityUnspecified
	}
}

func convertMethodRPCIdentity(v bladev1.RpcIdentity) RpcIdentity {
	switch v {
	case bladev1.RpcIdentity_USER:
		return RpcIdentityUser
	case bladev1.RpcIdentity_MACHINE:
		return RpcIdentityMachine
	case bladev1.RpcIdentity_EITHER:
		return RpcIdentityEither
	default:
		return RpcIdentityUnspecified
	}
}

func convertBackendAuthMode(v bladev1.BackendAuthMode) BackendAuthMode {
	switch v {
	case bladev1.BackendAuthMode_REALTIME_RESOLVE:
		return BackendAuthRealtimeResolve
	case bladev1.BackendAuthMode_GATEWAY_DELEGATED:
		return BackendAuthGatewayDelegated
	default:
		return BackendAuthUnspecified
	}
}

func convertJSONNaming(v bladev1.JsonNaming) JsonNaming {
	switch v {
	case bladev1.JsonNaming_SNAKE_CASE:
		return JsonNamingSnakeCase
	case bladev1.JsonNaming_CAMEL_CASE:
		return JsonNamingCamelCase
	default:
		return JsonNamingUnspecified
	}
}

func convertTenantMode(v bladev1.TenantMode) TenantMode {
	switch v {
	case bladev1.TenantMode_REQUIRED:
		return TenantModeRequired
	case bladev1.TenantMode_COMMERCE_FIXED:
		return TenantModeCommerceFixed
	case bladev1.TenantMode_OPTIONAL:
		return TenantModeOptional
	case bladev1.TenantMode_PLATFORM_ONLY:
		return TenantModePlatformOnly
	default:
		return TenantModeUnspecified
	}
}

func convertErrorProfile(v bladev1.ErrorProfile) ErrorProfile {
	switch v {
	case bladev1.ErrorProfile_STANDARD:
		return ErrorProfileStandard
	case bladev1.ErrorProfile_COMMERCE:
		return ErrorProfileCommerce
	case bladev1.ErrorProfile_PAYMENT:
		return ErrorProfilePayment
	case bladev1.ErrorProfile_VPN_ACCOUNT:
		return ErrorProfileVPNAccount
	case bladev1.ErrorProfile_VPN_MANAGED:
		return ErrorProfileVPNManaged
	case bladev1.ErrorProfile_VPN_PANEL:
		return ErrorProfileVPNPanel
	case bladev1.ErrorProfile_VPN_PLAN:
		return ErrorProfileVPNPlan
	case bladev1.ErrorProfile_VPN_SUBSCRIPTION:
		return ErrorProfileVPNSubscription
	default:
		return ErrorProfileUnspecified
	}
}

func convertRequestMode(v bladev1.RequestMode) RequestMode {
	switch v {
	case bladev1.RequestMode_JSON_STRICT:
		return RequestModeJSONStrict
	case bladev1.RequestMode_JSON:
		return RequestModeJSON
	case bladev1.RequestMode_QUERY:
		return RequestModeQuery
	case bladev1.RequestMode_ID_LIST:
		return RequestModeIDList
	case bladev1.RequestMode_REQUEST_MODE_CUSTOM:
		return RequestModeCustom
	default:
		return RequestModeUnspecified
	}
}

func convertResponseMode(v bladev1.ResponseMode) ResponseMode {
	switch v {
	case bladev1.ResponseMode_PROTO_JSON:
		return ResponseModeProtoJSON
	case bladev1.ResponseMode_VO_ADAPTER:
		return ResponseModeVOAdapter
	case bladev1.ResponseMode_RESPONSE_MODE_CUSTOM:
		return ResponseModeCustom
	default:
		return ResponseModeUnspecified
	}
}

func convertIdempotentMode(v bladev1.IdempotentMode) IdempotentMode {
	switch v {
	case bladev1.IdempotentMode_DEFAULT:
		return IdempotentDefault
	case bladev1.IdempotentMode_BYPASS_REPLAY:
		return IdempotentBypassReplay
	case bladev1.IdempotentMode_HEADER_KEY:
		return IdempotentHeaderKey
	default:
		return IdempotentModeUnspecified
	}
}

func convertAccessLevel(v bladev1.AccessLevel) AccessLevel {
	switch v {
	case bladev1.AccessLevel_PUBLIC:
		return AccessPublic
	case bladev1.AccessLevel_AUTHENTICATED:
		return AccessAuthenticated
	case bladev1.AccessLevel_PERMISSION:
		return AccessPermission
	default:
		return AccessLevelUnspecified
	}
}

func convertPermissionMode(v bladev1.PermissionMode) PermissionMode {
	switch v {
	case bladev1.PermissionMode_ALL:
		return PermissionModeAll
	case bladev1.PermissionMode_ANY:
		return PermissionModeAny
	default:
		return PermissionModeUnspecified
	}
}
