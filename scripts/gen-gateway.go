// Package main 根据 pkg/contract 契约注册表生成强类型声明式网关路由装配代码，并提供 -check 漂移门禁。
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"unicode"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	bladev1 "github.com/go-blade/api/proto/blade/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

const generatedSuffix = "_contract_gen.go"

var bladeExtResolver = func() *protoregistry.Types {
	t := new(protoregistry.Types)
	_ = t.RegisterExtension(bladev1.E_Service)
	_ = t.RegisterExtension(bladev1.E_Method)
	_ = t.RegisterExtension(bladev1.E_Field)
	return t
}()

func main() {
	writeFlag := flag.Bool("write", false, "写入生成的网关契约路由代码并清理过期生成文件")
	checkFlag := flag.Bool("check", false, "仅在内存中生成并逐字节校验是否存在漂移或过期文件")
	outDir := flag.String("out-dir", filepath.Join("services", "gateway", "internal", "handler"), "生成文件输出目录")
	serviceFilter := flag.String("service", "", "可选逗号分隔的 Protobuf 服务短名或全名过滤")
	flag.Parse()

	if err := runGenGateway(*writeFlag, *checkFlag, *outDir, *serviceFilter, repoProtoFiles()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func repoProtoFiles() []protoreflect.FileDescriptor {
	return []protoreflect.FileDescriptor{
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
}

func runGenGateway(writeMode, checkMode bool, outDir, serviceFilter string, files []protoreflect.FileDescriptor) error {
	if writeMode == checkMode {
		return errors.New("必须且只能指定 -write 或 -check 之一")
	}
	if strings.TrimSpace(outDir) == "" {
		return errors.New("-out-dir 不能为空")
	}

	generated, err := generateFromDescriptors(files, serviceFilter)
	if err != nil {
		return err
	}

	if checkMode {
		return checkGeneratedFiles(outDir, generated, serviceFilter != "")
	}
	return writeGeneratedFiles(outDir, generated, serviceFilter != "")
}

func generateFromDescriptors(files []protoreflect.FileDescriptor, serviceFilter string) (map[string][]byte, error) {
	filters := parseServiceFilter(serviceFilter)

	if !hasAnyBladeContractAnnotation(files) {
		if len(filters) > 0 {
			return nil, fmt.Errorf("未找到任何已标注 blade.v1 契约的服务（过滤条件：%s）", serviceFilter)
		}
		return map[string][]byte{}, nil
	}

	reg, err := contract.Load(files...)
	if err != nil {
		return nil, fmt.Errorf("加载契约注册表失败: %w", err)
	}

	services := reg.Services()
	routesByService := groupRoutesByService(reg.HTTPRoutes())

	selected := make([]contract.ServiceSpec, 0, len(services))
	matchedFilters := make(map[string]bool, len(filters))
	for _, svc := range services {
		if !svc.GatewayExposed || len(routesByService[svc.FullName]) == 0 {
			continue
		}
		if len(filters) > 0 {
			matched := false
			for _, f := range filters {
				if f == svc.ShortName || f == svc.FullName {
					matched = true
					matchedFilters[f] = true
				}
			}
			if !matched {
				continue
			}
		}
		selected = append(selected, svc)
	}

	for _, f := range filters {
		if !matchedFilters[f] {
			return nil, fmt.Errorf("指定服务 %q 未启用 gateway_exposed 或未包含有效 HTTP 契约路由", f)
		}
	}

	out := make(map[string][]byte, len(selected))
	for _, svc := range selected {
		fileName := generatedFileName(svc.ShortName)
		src, err := renderServiceContractFile(svc, routesByService[svc.FullName])
		if err != nil {
			return nil, fmt.Errorf("生成 %s 失败: %w", fileName, err)
		}
		if _, dup := out[fileName]; dup {
			return nil, fmt.Errorf("生成文件名冲突: %s", fileName)
		}
		out[fileName] = src
	}
	return out, nil
}

func parseServiceFilter(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	for _, part := range strings.Split(raw, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		out = append(out, item)
	}
	return out
}

func hasAnyBladeContractAnnotation(files []protoreflect.FileDescriptor) bool {
	for _, file := range files {
		if file == nil {
			continue
		}
		svcs := file.Services()
		for i := 0; i < svcs.Len(); i++ {
			sd := svcs.Get(i)
			if hasBladeExtension(sd.Options(), bladev1.E_Service) {
				return true
			}
			methods := sd.Methods()
			for j := 0; j < methods.Len(); j++ {
				if hasBladeExtension(methods.Get(j).Options(), bladev1.E_Method) {
					return true
				}
			}
		}
	}
	return false
}

func hasBladeExtension(opts protoreflect.ProtoMessage, xt protoreflect.ExtensionType) bool {
	if opts == nil || !opts.ProtoReflect().IsValid() {
		return false
	}
	if proto.HasExtension(opts, xt) {
		return true
	}
	unknown := opts.ProtoReflect().GetUnknown()
	if len(unknown) == 0 {
		return false
	}
	cloned := proto.Clone(opts)
	raw, err := proto.Marshal(cloned)
	if err != nil {
		return false
	}
	redecoded := cloned.ProtoReflect().New().Interface()
	if err := (proto.UnmarshalOptions{Resolver: bladeExtResolver}).Unmarshal(raw, redecoded); err != nil {
		return false
	}
	return proto.HasExtension(redecoded, xt)
}

func groupRoutesByService(routes []contract.HTTPRouteSpec) map[string][]contract.HTTPRouteSpec {
	grouped := make(map[string][]contract.HTTPRouteSpec)
	for _, r := range routes {
		if r.Method == nil {
			continue
		}
		grouped[r.Method.ServiceFullName] = append(grouped[r.Method.ServiceFullName], r)
	}
	return grouped
}

func generatedFileName(serviceShortName string) string {
	base := strings.TrimSuffix(serviceShortName, "Service")
	return camelToSnake(base) + generatedSuffix
}

func camelToSnake(s string) string {
	if s == "" {
		return ""
	}
	runes := []rune(s)
	var b strings.Builder
	for i, r := range runes {
		if unicode.IsUpper(r) {
			if i > 0 {
				prev := runes[i-1]
				nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
				if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
					b.WriteByte('_')
				}
			}
			b.WriteRune(unicode.ToLower(r))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

type hookFieldSpec struct {
	FieldName  string
	FieldType  string
	Comment    string
	ErrMessage string
}

type goTypeRef struct {
	PkgPath      string
	DefaultAlias string
	TypeName     string
}

func renderServiceContractFile(svc contract.ServiceSpec, routes []contract.HTTPRouteSpec) ([]byte, error) {
	if svc.Descriptor == nil || svc.Descriptor.ParentFile() == nil {
		return nil, fmt.Errorf("service %s lacks FileDescriptor", svc.FullName)
	}

	svcFile := svc.Descriptor.ParentFile()
	svcPkgPath, svcDefaultAlias, err := resolveFileGoPackage(svcFile)
	if err != nil {
		return nil, fmt.Errorf("service %s: %w", svc.FullName, err)
	}
	fileVarName := protocFileVarName(svcFile.Path())

	// 汇总导入包与别名分配。
	usedAliases := map[string]string{
		"context":  "context",
		"errors":   "errors",
		"http":     "net/http",
		"contract": "github.com/go-blade/pkg/contract",
		"gateway":  "github.com/go-blade/pkg/gateway",
		"rest":     "github.com/zeromicro/go-zero/rest",
		"grpc":     "google.golang.org/grpc",
		"handler":  "",
	}
	pkgAliasMap := make(map[string]string)
	assignAlias := func(pkgPath, preferred string) string {
		if existing, ok := pkgAliasMap[pkgPath]; ok {
			return existing
		}
		base := sanitizeIdent(preferred)
		if base == "" {
			base = sanitizeIdent(path.Base(pkgPath))
		}
		if base == "" {
			base = "pb"
		}
		candidate := base
		for idx := 2; ; idx++ {
			if _, taken := usedAliases[candidate]; !taken {
				usedAliases[candidate] = pkgPath
				pkgAliasMap[pkgPath] = candidate
				return candidate
			}
			candidate = fmt.Sprintf("%s%d", base, idx)
		}
	}

	svcAlias := assignAlias(svcPkgPath, svcDefaultAlias)

	methodReqType := make(map[string]goTypeRef, len(svc.Methods))
	methodRespType := make(map[string]goTypeRef, len(svc.Methods))
	methodHasCustom := make(map[string]bool, len(svc.Methods))
	methodHasNonCustom := make(map[string]bool, len(svc.Methods))
	methodHasVO := make(map[string]bool, len(svc.Methods))
	methodNeedsBeforeInvoke := make(map[string]bool, len(svc.Methods))
	hasAnyNonCustom := false

	for _, r := range routes {
		if r.Method == nil {
			continue
		}
		if r.Binding.CustomHandler {
			methodHasCustom[r.FullMethod] = true
		} else {
			hasAnyNonCustom = true
			methodHasNonCustom[r.FullMethod] = true
			if r.Binding.ResponseMode == contract.ResponseModeVOAdapter {
				methodHasVO[r.FullMethod] = true
			}
			if hasServerInjectedInput(r.Method.Input, make(map[protoreflect.FullName]bool)) {
				methodNeedsBeforeInvoke[r.FullMethod] = true
			}
		}
	}

	for _, m := range svc.Methods {
		if !m.HasHTTP || !methodHasNonCustom[m.FullMethod] {
			continue
		}
		reqRef, err := resolveMessageGoType(m.Input)
		if err != nil {
			return nil, fmt.Errorf("method %s input: %w", m.FullMethod, err)
		}
		respRef, err := resolveMessageGoType(m.Output)
		if err != nil {
			return nil, fmt.Errorf("method %s output: %w", m.FullMethod, err)
		}
		assignAlias(reqRef.PkgPath, reqRef.DefaultAlias)
		assignAlias(respRef.PkgPath, respRef.DefaultAlias)
		methodReqType[m.FullMethod] = reqRef
		methodRespType[m.FullMethod] = respRef
	}

	var hooks []hookFieldSpec
	usesHTTPImport := false
	usesContextImport := hasAnyNonCustom
	usesGRPCImport := hasAnyNonCustom

	for _, m := range svc.Methods {
		if !m.HasHTTP {
			continue
		}

		if methodHasCustom[m.FullMethod] {
			usesHTTPImport = true
			hooks = append(hooks, hookFieldSpec{
				FieldName:  m.Name,
				FieldType:  "http.HandlerFunc",
				Comment:    fmt.Sprintf("%s 提供 %s 的 custom_handler 逃生舱处理函数。", m.Name, m.FullMethod),
				ErrMessage: fmt.Sprintf("register %s routes: hooks.%s is required", svc.ShortName, m.Name),
			})
		}
		if methodNeedsBeforeInvoke[m.FullMethod] {
			reqRef := methodReqType[m.FullMethod]
			reqTypeExpr := fmt.Sprintf("*%s.%s", pkgAliasMap[reqRef.PkgPath], reqRef.TypeName)
			usesContextImport = true
			usesHTTPImport = true
			hooks = append(hooks, hookFieldSpec{
				FieldName:  m.Name + "BeforeInvoke",
				FieldType:  fmt.Sprintf("func(context.Context, *http.Request, %s) error", reqTypeExpr),
				Comment:    fmt.Sprintf("%sBeforeInvoke 在 %s 发起 RPC 前注入或校验服务端受控字段。", m.Name, m.FullMethod),
				ErrMessage: fmt.Sprintf("register %s routes: hooks.%sBeforeInvoke is required", svc.ShortName, m.Name),
			})
		}
		if methodHasVO[m.FullMethod] {
			respRef := methodRespType[m.FullMethod]
			respTypeExpr := fmt.Sprintf("*%s.%s", pkgAliasMap[respRef.PkgPath], respRef.TypeName)
			hooks = append(hooks, hookFieldSpec{
				FieldName:  m.Name + "ToVO",
				FieldType:  fmt.Sprintf("func(%s) any", respTypeExpr),
				Comment:    fmt.Sprintf("%sToVO 将 %s 的响应适配为兼容 VO。", m.Name, m.FullMethod),
				ErrMessage: fmt.Sprintf("register %s routes: hooks.%sToVO is required", svc.ShortName, m.Name),
			})
		}
	}

	// 构造确定性排序后的第三方/api 导入列表。
	type importSpec struct {
		Alias string
		Path  string
	}
	var protoImports []importSpec
	for pkgPath, alias := range pkgAliasMap {
		protoImports = append(protoImports, importSpec{Alias: alias, Path: pkgPath})
	}
	sort.Slice(protoImports, func(i, j int) bool {
		return protoImports[i].Path < protoImports[j].Path
	})

	var buf bytes.Buffer
	buf.WriteString("// Code generated by scripts/gen-gateway.go. DO NOT EDIT.\n")
	buf.WriteString("package handler\n\n")
	buf.WriteString("import (\n")
	if usesContextImport {
		buf.WriteString("\t\"context\"\n")
	}
	buf.WriteString("\t\"errors\"\n")
	if usesHTTPImport {
		buf.WriteString("\t\"net/http\"\n")
	}
	buf.WriteString("\n")
	for _, imp := range protoImports {
		fmt.Fprintf(&buf, "\t%s %q\n", imp.Alias, imp.Path)
	}
	buf.WriteString("\t\"github.com/go-blade/pkg/contract\"\n")
	buf.WriteString("\t\"github.com/go-blade/pkg/gateway\"\n")
	buf.WriteString("\t\"github.com/zeromicro/go-zero/rest\"\n")
	if usesGRPCImport {
		buf.WriteString("\t\"google.golang.org/grpc\"\n")
	}
	buf.WriteString(")\n\n")

	hooksName := svc.ShortName + "Hooks"
	fmt.Fprintf(&buf, "// %s 定义 %s 契约路由所需的逃生舱、VO 适配与前置注入钩子。\n", hooksName, svc.ShortName)
	if len(hooks) == 0 {
		fmt.Fprintf(&buf, "type %s struct{}\n\n", hooksName)
	} else {
		fmt.Fprintf(&buf, "type %s struct {\n", hooksName)
		for _, h := range hooks {
			fmt.Fprintf(&buf, "\t// %s\n", h.Comment)
			fmt.Fprintf(&buf, "\t%s %s\n", h.FieldName, h.FieldType)
		}
		buf.WriteString("}\n\n")
	}

	fnName := fmt.Sprintf("register%sContractRoutes", svc.ShortName)
	fmt.Fprintf(&buf, "// %s 按契约注册 %s 的全部网关 HTTP 路由。\n", fnName, svc.FullName)
	fmt.Fprintf(&buf, "func %s(\n", fnName)
	buf.WriteString("\tserver *rest.Server,\n")
	buf.WriteString("\trt *ContractRuntime,\n")
	fmt.Fprintf(&buf, "\tclientFn func() %s.%sClient,\n", svcAlias, svc.ShortName)
	fmt.Fprintf(&buf, "\thooks %s,\n", hooksName)
	buf.WriteString(") error {\n")
	buf.WriteString("\tif server == nil {\n")
	fmt.Fprintf(&buf, "\t\treturn errors.New(\"register %s routes: server cannot be nil\")\n", svc.ShortName)
	buf.WriteString("\t}\n")
	buf.WriteString("\tif rt == nil {\n")
	fmt.Fprintf(&buf, "\t\treturn errors.New(\"register %s routes: ContractRuntime cannot be nil\")\n", svc.ShortName)
	buf.WriteString("\t}\n")
	buf.WriteString("\tif clientFn == nil {\n")
	fmt.Fprintf(&buf, "\t\treturn errors.New(\"register %s routes: clientFn cannot be nil\")\n", svc.ShortName)
	buf.WriteString("\t}\n")
	for _, h := range hooks {
		fmt.Fprintf(&buf, "\tif hooks.%s == nil {\n", h.FieldName)
		fmt.Fprintf(&buf, "\t\treturn errors.New(%q)\n", h.ErrMessage)
		buf.WriteString("\t}\n")
	}
	buf.WriteString("\n")
	fmt.Fprintf(&buf, "\treg, err := contract.Load(%s.%s)\n", svcAlias, fileVarName)
	buf.WriteString("\tif err != nil {\n")
	buf.WriteString("\t\treturn err\n")
	buf.WriteString("\t}\n")
	buf.WriteString("\trouteByKey := make(map[string]contract.HTTPRouteSpec)\n")
	buf.WriteString("\tfor _, r := range reg.HTTPRoutes() {\n")
	fmt.Fprintf(&buf, "\t\tif r.Method != nil && r.Method.ServiceFullName == %q {\n", svc.FullName)
	buf.WriteString("\t\t\trouteByKey[r.HTTPMethod+\" \"+r.NormalizedPath] = r\n")
	buf.WriteString("\t\t}\n")
	buf.WriteString("\t}\n\n")

	for idx, r := range routes {
		routeKey := r.HTTPMethod + " " + r.NormalizedPath
		routeVar := fmt.Sprintf("route%d", idx)
		fmt.Fprintf(&buf, "\t%s, ok := routeByKey[%q]\n", routeVar, routeKey)
		buf.WriteString("\tif !ok {\n")
		fmt.Fprintf(&buf, "\t\treturn errors.New(%q)\n", fmt.Sprintf("register %s routes: missing contract route %s", svc.ShortName, routeKey))
		buf.WriteString("\t}\n")

		if r.Binding.CustomHandler {
			handlerVar := fmt.Sprintf("customHandler%d", idx)
			fmt.Fprintf(&buf, "\t%s, err := rt.WrapCustomHandler(%s, hooks.%s)\n", handlerVar, routeVar, r.Method.Name)
			buf.WriteString("\tif err != nil {\n")
			buf.WriteString("\t\treturn err\n")
			buf.WriteString("\t}\n")
			fmt.Fprintf(&buf, "\tserver.AddRoutes([]rest.Route{{Method: %s.HTTPMethod, Path: gateway.RestPath(%s.Path), Handler: %s}}, gateway.RouteOptions(%s)...)\n\n",
				routeVar, routeVar, handlerVar, routeVar)
			continue
		}

		reqRef := methodReqType[r.FullMethod]
		respRef := methodRespType[r.FullMethod]
		reqType := fmt.Sprintf("%s.%s", pkgAliasMap[reqRef.PkgPath], reqRef.TypeName)
		respType := fmt.Sprintf("%s.%s", pkgAliasMap[respRef.PkgPath], respRef.TypeName)

		epVar := fmt.Sprintf("ep%d", idx)
		hVar := fmt.Sprintf("handler%d", idx)
		fmt.Fprintf(&buf, "\t%s := &gateway.Endpoint[*%s, *%s]{\n", epVar, reqType, respType)
		fmt.Fprintf(&buf, "\t\tRoute:      %s,\n", routeVar)
		buf.WriteString("\t\tAdapters:   rt.Adapters(),\n")
		buf.WriteString("\t\tClientFn:   func() any { return clientFn() },\n")
		fmt.Fprintf(&buf, "\t\tNewRequest: func() *%s { return &%s{} },\n", reqType, reqType)
		fmt.Fprintf(&buf, "\t\tCall: func(ctx context.Context, req *%s, opts ...grpc.CallOption) (*%s, error) {\n", reqType, respType)
		fmt.Fprintf(&buf, "\t\t\treturn clientFn().%s(ctx, req, opts...)\n", r.Method.Name)
		buf.WriteString("\t\t},\n")
		if methodNeedsBeforeInvoke[r.FullMethod] {
			fmt.Fprintf(&buf, "\t\tBeforeInvoke: hooks.%sBeforeInvoke,\n", r.Method.Name)
		}
		if r.Binding.ResponseMode == contract.ResponseModeVOAdapter {
			fmt.Fprintf(&buf, "\t\tToVO: hooks.%sToVO,\n", r.Method.Name)
		}
		buf.WriteString("\t}\n")
		fmt.Fprintf(&buf, "\t%s, err := %s.BuildHandler()\n", hVar, epVar)
		buf.WriteString("\tif err != nil {\n")
		buf.WriteString("\t\treturn err\n")
		buf.WriteString("\t}\n")
		fmt.Fprintf(&buf, "\tserver.AddRoutes([]rest.Route{{Method: %s.HTTPMethod, Path: gateway.RestPath(%s.Path), Handler: %s}}, gateway.RouteOptions(%s)...)\n\n",
			routeVar, routeVar, hVar, routeVar)
	}

	buf.WriteString("\treturn nil\n")
	buf.WriteString("}\n")

	formatted, err := format.Source(buf.Bytes())
	if err != nil {
		return nil, fmt.Errorf("gofmt 格式化生成代码失败: %w\n%s", err, buf.String())
	}
	return formatted, nil
}

func hasServerInjectedInput(desc protoreflect.MessageDescriptor, visited map[protoreflect.FullName]bool) bool {
	if desc == nil || visited[desc.FullName()] {
		return false
	}
	visited[desc.FullName()] = true
	for _, spec := range contract.FieldsOf(desc) {
		if spec.ServerInjected {
			return true
		}
		fd := spec.Descriptor
		if fd.IsMap() {
			if valFD := fd.MapValue(); valFD != nil && (valFD.Kind() == protoreflect.MessageKind || valFD.Kind() == protoreflect.GroupKind) {
				if hasServerInjectedInput(valFD.Message(), visited) {
					return true
				}
			}
			continue
		}
		if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
			if hasServerInjectedInput(fd.Message(), visited) {
				return true
			}
		}
	}
	return false
}

func resolveMessageGoType(desc protoreflect.MessageDescriptor) (goTypeRef, error) {
	if desc == nil {
		return goTypeRef{}, errors.New("message descriptor is nil")
	}
	if mt, err := protoregistry.GlobalTypes.FindMessageByName(desc.FullName()); err == nil {
		rt := reflect.TypeOf(mt.New().Interface())
		if rt != nil && rt.Kind() == reflect.Ptr {
			rt = rt.Elem()
		}
		if rt != nil && rt.PkgPath() != "" && rt.Name() != "" {
			defaultAlias := path.Base(rt.PkgPath())
			if _, fileAlias, gpErr := resolveFileGoPackage(desc.ParentFile()); gpErr == nil && fileAlias != "" {
				defaultAlias = fileAlias
			}
			return goTypeRef{
				PkgPath:      rt.PkgPath(),
				DefaultAlias: defaultAlias,
				TypeName:     rt.Name(),
			}, nil
		}
	}

	pkgPath, alias, err := resolveFileGoPackage(desc.ParentFile())
	if err != nil {
		return goTypeRef{}, err
	}
	return goTypeRef{
		PkgPath:      pkgPath,
		DefaultAlias: alias,
		TypeName:     protocMessageGoName(desc),
	}, nil
}

func resolveFileGoPackage(file protoreflect.FileDescriptor) (string, string, error) {
	if file == nil {
		return "", "", errors.New("file descriptor is nil")
	}
	fo, ok := file.Options().(*descriptorpb.FileOptions)
	if !ok || fo == nil || strings.TrimSpace(fo.GetGoPackage()) == "" {
		return "", "", fmt.Errorf("proto file %s missing option go_package", file.Path())
	}
	raw := strings.TrimSpace(fo.GetGoPackage())
	if pkgPath, alias, hasSemi := strings.Cut(raw, ";"); hasSemi {
		pkgPath = strings.TrimSpace(pkgPath)
		alias = strings.TrimSpace(alias)
		if alias == "" {
			alias = path.Base(pkgPath)
		}
		return pkgPath, alias, nil
	}
	return raw, path.Base(raw), nil
}

func protocMessageGoName(desc protoreflect.MessageDescriptor) string {
	var parts []string
	for cur := protoreflect.Descriptor(desc); cur != nil; cur = cur.Parent() {
		md, ok := cur.(protoreflect.MessageDescriptor)
		if !ok {
			break
		}
		parts = append(parts, goCamelCase(string(md.Name())))
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return strings.Join(parts, "_")
}

func protocFileVarName(protoPath string) string {
	var b strings.Builder
	b.WriteString("File_")
	for _, r := range protoPath {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func goCamelCase(s string) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	upperNext := true
	for _, r := range s {
		if r == '_' {
			upperNext = true
			continue
		}
		if upperNext {
			b.WriteRune(unicode.ToUpper(r))
			upperNext = false
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func sanitizeIdent(s string) string {
	var b strings.Builder
	for i, r := range s {
		isAlpha := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
		isDigit := r >= '0' && r <= '9'
		if isAlpha || (i > 0 && isDigit) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func checkGeneratedFiles(outDir string, expected map[string][]byte, partialServiceFilter bool) error {
	entries, err := os.ReadDir(outDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && len(expected) == 0 {
			return nil
		}
		return fmt.Errorf("读取输出目录 %s 失败: %w", outDir, err)
	}

	existing := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), generatedSuffix) {
			continue
		}
		existing[entry.Name()] = struct{}{}
	}

	var diffs []string
	expectedNames := make([]string, 0, len(expected))
	for name := range expected {
		expectedNames = append(expectedNames, name)
	}
	sort.Strings(expectedNames)

	for _, name := range expectedNames {
		fullPath := filepath.Join(outDir, name)
		actual, err := os.ReadFile(fullPath)
		if err != nil {
			diffs = append(diffs, fmt.Sprintf("缺失生成文件 %s", fullPath))
			continue
		}
		if !bytes.Equal(actual, expected[name]) {
			diffs = append(diffs, fmt.Sprintf("生成文件存在手改或过期漂移: %s", fullPath))
		}
	}

	if !partialServiceFilter {
		for name := range existing {
			if _, ok := expected[name]; !ok {
				diffs = append(diffs, fmt.Sprintf("存在多余或过期生成文件: %s", filepath.Join(outDir, name)))
			}
		}
	}

	if len(diffs) > 0 {
		return errors.New(strings.Join(diffs, "\n"))
	}
	return nil
}

func writeGeneratedFiles(outDir string, expected map[string][]byte, partialServiceFilter bool) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("创建输出目录 %s 失败: %w", outDir, err)
	}

	if !partialServiceFilter {
		entries, err := os.ReadDir(outDir)
		if err != nil {
			return fmt.Errorf("扫描输出目录 %s 失败: %w", outDir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), generatedSuffix) {
				continue
			}
			if _, keep := expected[entry.Name()]; !keep {
				if err := os.Remove(filepath.Join(outDir, entry.Name())); err != nil {
					return fmt.Errorf("清理过期生成文件 %s 失败: %w", entry.Name(), err)
				}
			}
		}
	}

	names := make([]string, 0, len(expected))
	for name := range expected {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		if err := os.WriteFile(filepath.Join(outDir, name), expected[name], 0o644); err != nil {
			return fmt.Errorf("写入生成文件 %s 失败: %w", name, err)
		}
	}
	return nil
}
