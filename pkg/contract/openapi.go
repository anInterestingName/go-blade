package contract

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"gopkg.in/yaml.v3"
)

const (
	openAPIVersion303       = "3.0.3"
	openAPITenantHeaderRef  = "#/components/parameters/TenantHeader"
	openAPISchemaRefPrefix  = "#/components/schemas/"
	idStringPattern         = "^(0|[1-9][0-9]{0,18})$"
	idStringDescriptionText = "十进制整数字符串（64位雪花ID），避免 JavaScript 64 位整数精度丢失。"
)

var (
	legacyColonParamPattern = regexp.MustCompile(`/:([A-Za-z_][A-Za-z0-9_]*)`)
	openAPIPathParamPattern = regexp.MustCompile(`\{([A-Za-z_][A-Za-z0-9_]*)\}`)
	canonicalHTTPMethodRank = map[string]int{
		"get":     0,
		"post":    1,
		"put":     2,
		"patch":   3,
		"delete":  4,
		"head":    5,
		"options": 6,
		"trace":   7,
	}
)

type schemaRole int

const (
	schemaRoleRequest schemaRole = iota
	schemaRoleResponse
	schemaRoleIDListRequest
)

type schemaVariantKey struct {
	msgFullName        string
	role               schemaRole
	naming             JsonNaming
	strict             bool
	custom             bool
	excludedPathFields string
}

type legacyRouteEntry struct {
	rawPath string
	method  string
}

type legacyRouteKey struct {
	upperMethod   string
	canonicalPath string
}

// GenerateOpenAPI 根据已加载的服务契约注册表与过渡期 legacyYAML 基线生成确定的 OpenAPI 3.0.3 文档字节序列。
// 当注册表为 nil 或尚未包含任何 HTTP 路由（例如零注解过渡期基线）时，函数仅校验 legacyYAML 的合法性并原样返回其字节副本；
// 当存在已标注 HTTP 路由时，会执行与 legacyYAML 的同 Method+Path 冲突阻断检查、生成各路由 Operation 与组件 Schema，
// 并验证最终文档中全部内部 $ref 引用可解析后输出确定性排序的 2 空格缩进 LF YAML。
func (r *Registry) GenerateOpenAPI(legacyYAML []byte) ([]byte, error) {
	var routes []HTTPRouteSpec
	if r != nil {
		routes = r.HTTPRoutes()
	}

	if len(routes) == 0 {
		if err := validateLegacyBaselineYAML(legacyYAML); err != nil {
			return nil, err
		}
		return slices.Clone(legacyYAML), nil
	}

	rootDoc, err := parseOrBootstrapOpenAPIRoot(legacyYAML)
	if err != nil {
		return nil, err
	}
	rootMap := rootDoc.Content[0]

	ensureOpenAPIRootMetadata(rootMap)

	pathsNode := ensureMappingKey(rootMap, "paths")
	componentsNode := ensureMappingKey(rootMap, "components")
	schemasNode := ensureMappingKey(componentsNode, "schemas")
	tagsNode := ensureSequenceKey(rootMap, "tags")

	legacyRoutes, usedOpIDs, err := collectLegacyRoutesAndOpIDs(pathsNode)
	if err != nil {
		return nil, err
	}

	if err := detectLegacyRouteConflicts(routes, legacyRoutes); err != nil {
		return nil, err
	}

	gen := &openAPIGenerator{
		pathsNode:      pathsNode,
		schemasNode:    schemasNode,
		tagsNode:       tagsNode,
		usedOpIDs:      usedOpIDs,
		claimedSchemas: make(map[string]string),
		variantSchemas: make(map[schemaVariantKey]string),
		existingTags:   collectExistingTagNames(tagsNode),
	}

	for i := 0; i+1 < len(schemasNode.Content); i += 2 {
		name := schemasNode.Content[i].Value
		gen.claimedSchemas[name] = "__legacy__"
	}

	for _, route := range routes {
		if err := gen.emitRoute(route); err != nil {
			return nil, err
		}
	}

	sortOpenAPIDocument(rootMap)

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(rootDoc); err != nil {
		return nil, fmt.Errorf("contract: 序列化 OpenAPI YAML 失败: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("contract: 关闭 OpenAPI YAML 编码器失败: %w", err)
	}

	out := buf.Bytes()
	if err := verifyGeneratedOpenAPI(out); err != nil {
		return nil, err
	}
	return out, nil
}

func validateLegacyBaselineYAML(legacyYAML []byte) error {
	if len(bytes.TrimSpace(legacyYAML)) == 0 {
		return errors.New("contract: OpenAPI 基线 YAML 不能为空（当前无已标注 HTTP 路由）")
	}
	doc, err := parseSingleYAMLMapping(legacyYAML)
	if err != nil {
		return fmt.Errorf("contract: 解析 OpenAPI 基线 YAML 失败: %w", err)
	}
	root := doc.Content[0]
	oaNode := lookupMappingValue(root, "openapi")
	if oaNode == nil || oaNode.Kind != yaml.ScalarNode || strings.TrimSpace(oaNode.Value) != openAPIVersion303 {
		got := ""
		if oaNode != nil {
			got = oaNode.Value
		}
		return fmt.Errorf("contract: OpenAPI 基线 openapi 版本必须为 %q（实际为 %q）", openAPIVersion303, got)
	}
	pathsNode := lookupMappingValue(root, "paths")
	if pathsNode == nil || pathsNode.Kind != yaml.MappingNode || len(pathsNode.Content) == 0 {
		return errors.New("contract: OpenAPI 基线 YAML 必须包含非空 paths 映射")
	}
	return nil
}

func parseOrBootstrapOpenAPIRoot(legacyYAML []byte) (*yaml.Node, error) {
	if len(bytes.TrimSpace(legacyYAML)) == 0 {
		return newCanonicalOpenAPIRootDoc(), nil
	}
	doc, err := parseSingleYAMLMapping(legacyYAML)
	if err != nil {
		return nil, fmt.Errorf("contract: 解析 legacy OpenAPI YAML 失败: %w", err)
	}
	root := doc.Content[0]
	if oaNode := lookupMappingValue(root, "openapi"); oaNode != nil {
		if oaNode.Kind != yaml.ScalarNode || strings.TrimSpace(oaNode.Value) != openAPIVersion303 {
			return nil, fmt.Errorf("contract: legacy OpenAPI 版本必须为 %q（实际为 %q）", openAPIVersion303, oaNode.Value)
		}
	} else {
		setMappingScalar(root, "openapi", openAPIVersion303)
	}
	return doc, nil
}

func parseSingleYAMLMapping(raw []byte) (*yaml.Node, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return nil, errors.New("仅允许包含单个 YAML 文档")
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("YAML 顶层必须为映射对象")
	}
	return &doc, nil
}

func newCanonicalOpenAPIRootDoc() *yaml.Node {
	root := newMappingNode()
	setMappingScalar(root, "openapi", openAPIVersion303)
	return &yaml.Node{
		Kind:    yaml.DocumentNode,
		Content: []*yaml.Node{root},
	}
}

func ensureOpenAPIRootMetadata(root *yaml.Node) {
	if lookupMappingValue(root, "openapi") == nil {
		setMappingScalar(root, "openapi", openAPIVersion303)
	}

	if lookupMappingValue(root, "info") == nil {
		info := newMappingNode()
		setMappingScalar(info, "title", "go-blade 云原生微服务统一网关 API 契约")
		setMappingScalar(info, "description", "由 pkg/contract 根据 Protobuf 契约描述符自动生成的 OpenAPI 3.0.3 规范。")
		setMappingScalar(info, "version", "1.2.0")
		setMappingNode(root, "info", info)
	}

	if lookupMappingValue(root, "servers") == nil {
		srv := newMappingNode()
		setMappingScalar(srv, "url", "http://127.0.0.1:8080")
		setMappingScalar(srv, "description", "本地开发环境统一网关")
		setMappingNode(root, "servers", newSequenceNode(srv))
	}

	if lookupMappingValue(root, "tags") == nil {
		setMappingNode(root, "tags", newSequenceNode())
	}

	if lookupMappingValue(root, "security") == nil {
		setMappingNode(root, "security", newBladeAuthSecuritySeq())
	}

	components := ensureMappingKey(root, "components")
	secSchemes := ensureMappingKey(components, "securitySchemes")
	if lookupMappingValue(secSchemes, "BladeAuth") == nil {
		bladeAuth := newMappingNode()
		setMappingScalar(bladeAuth, "type", "apiKey")
		setMappingScalar(bladeAuth, "in", "header")
		setMappingScalar(bladeAuth, "name", "Blade-Auth")
		setMappingScalar(bladeAuth, "description", "访问令牌，格式为 `bearer <access_token>`")
		setMappingNode(secSchemes, "BladeAuth", bladeAuth)
	}

	params := ensureMappingKey(components, "parameters")
	if lookupMappingValue(params, "TenantHeader") == nil {
		thSchema := newMappingNode()
		setMappingScalar(thSchema, "type", "string")
		setMappingScalar(thSchema, "default", "000000")

		th := newMappingNode()
		setMappingScalar(th, "name", "Blade-Tenant-Id")
		setMappingScalar(th, "in", "header")
		setMappingBool(th, "required", false)
		setMappingNode(th, "schema", thSchema)
		setMappingScalar(th, "description", "租户编号（默认顶级管理租户 000000）")
		setMappingNode(params, "TenantHeader", th)
	}

	schemas := ensureMappingKey(components, "schemas")
	if lookupMappingValue(schemas, "ApiResponse") == nil {
		apiRespProps := newMappingNode()
		codeProp := newMappingNode()
		setMappingScalar(codeProp, "type", "integer")
		setMappingInt(codeProp, "example", 200)
		setMappingNode(apiRespProps, "code", codeProp)

		successProp := newMappingNode()
		setMappingScalar(successProp, "type", "boolean")
		setMappingBool(successProp, "example", true)
		setMappingNode(apiRespProps, "success", successProp)

		msgProp := newMappingNode()
		setMappingScalar(msgProp, "type", "string")
		setMappingScalar(msgProp, "example", "操作成功")
		setMappingNode(apiRespProps, "msg", msgProp)

		setMappingNode(apiRespProps, "data", newMappingNode())

		apiResp := newMappingNode()
		setMappingScalar(apiResp, "type", "object")
		setMappingNode(apiResp, "required", newStringFlowSequence("code", "success", "msg"))
		setMappingNode(apiResp, "properties", apiRespProps)
		setMappingNode(schemas, "ApiResponse", apiResp)
	}
}

func collectLegacyRoutesAndOpIDs(pathsNode *yaml.Node) (map[legacyRouteKey]legacyRouteEntry, map[string]struct{}, error) {
	routes := make(map[legacyRouteKey]legacyRouteEntry)
	opIDs := make(map[string]struct{})
	if pathsNode == nil || pathsNode.Kind != yaml.MappingNode {
		return routes, opIDs, nil
	}

	for i := 0; i+1 < len(pathsNode.Content); i += 2 {
		rawPath := pathsNode.Content[i].Value
		pathItem := pathsNode.Content[i+1]
		if pathItem == nil || pathItem.Kind != yaml.MappingNode {
			continue
		}
		canon, err := normalizeLegacyPathForConflict(rawPath)
		if err != nil {
			return nil, nil, fmt.Errorf("contract: legacy OpenAPI 路径 %q 无效: %w", rawPath, err)
		}
		for j := 0; j+1 < len(pathItem.Content); j += 2 {
			methodKey := strings.ToLower(strings.TrimSpace(pathItem.Content[j].Value))
			if _, isHTTP := canonicalHTTPMethodRank[methodKey]; !isHTTP {
				continue
			}
			upperMethod := strings.ToUpper(methodKey)
			routes[legacyRouteKey{upperMethod: upperMethod, canonicalPath: canon}] = legacyRouteEntry{
				rawPath: rawPath,
				method:  upperMethod,
			}
			opNode := pathItem.Content[j+1]
			if opNode != nil && opNode.Kind == yaml.MappingNode {
				if opIDNode := lookupMappingValue(opNode, "operationId"); opIDNode != nil && opIDNode.Value != "" {
					opIDs[opIDNode.Value] = struct{}{}
				}
			}
		}
	}
	return routes, opIDs, nil
}

func normalizeLegacyPathForConflict(rawPath string) (string, error) {
	if canon, _, err := normalizePathSegments(rawPath); err == nil {
		return canon, nil
	}
	replaced := legacyColonParamPattern.ReplaceAllString(rawPath, "/{${1}}")
	replaced = openAPIPathParamPattern.ReplaceAllString(replaced, "{}")
	return replaced, nil
}

func detectLegacyRouteConflicts(routes []HTTPRouteSpec, legacyRoutes map[legacyRouteKey]legacyRouteEntry) error {
	for _, route := range routes {
		canon, _, err := normalizePathSegments(route.Path)
		if err != nil {
			canon = openAPIPathParamPattern.ReplaceAllString(route.NormalizedPath, "{}")
		}
		upperMethod := strings.ToUpper(route.HTTPMethod)
		if entry, exists := legacyRoutes[legacyRouteKey{upperMethod: upperMethod, canonicalPath: canon}]; exists {
			return fmt.Errorf(
				"contract: openapi legacy conflict: duplicate route %s %s (rpc %s conflicts with legacy.yaml path %q); remove migrated route from legacy.yaml",
				upperMethod, route.NormalizedPath, route.FullMethod, entry.rawPath,
			)
		}
	}
	return nil
}

func collectExistingTagNames(tagsNode *yaml.Node) map[string]struct{} {
	seen := make(map[string]struct{})
	if tagsNode == nil || tagsNode.Kind != yaml.SequenceNode {
		return seen
	}
	for _, item := range tagsNode.Content {
		if item != nil && item.Kind == yaml.MappingNode {
			if nameNode := lookupMappingValue(item, "name"); nameNode != nil && nameNode.Value != "" {
				seen[nameNode.Value] = struct{}{}
			}
		}
	}
	return seen
}

type openAPIGenerator struct {
	pathsNode      *yaml.Node
	schemasNode    *yaml.Node
	tagsNode       *yaml.Node
	usedOpIDs      map[string]struct{}
	claimedSchemas map[string]string
	variantSchemas map[schemaVariantKey]string
	existingTags   map[string]struct{}
}

func (g *openAPIGenerator) emitRoute(route HTTPRouteSpec) error {
	if route.Method == nil {
		return fmt.Errorf("contract: 路由 %s %s 缺少方法契约定义", route.HTTPMethod, route.NormalizedPath)
	}
	m := route.Method
	effAuth := route.EffectiveAuth()

	tagName := serviceTagName(m)
	g.ensureTag(tagName, m.ServiceFullName, m.LogicalService)

	opNode := newMappingNode()
	opID := g.allocateOperationID(route)
	setMappingScalar(opNode, "operationId", opID)
	setMappingNode(opNode, "tags", newStringFlowSequence(tagName))
	setMappingScalar(opNode, "summary", fmt.Sprintf("%s.%s", m.ServiceShortName, m.Name))
	setMappingScalar(opNode, "x-rpc", route.FullMethod)
	setMappingScalar(opNode, "x-access", effAuth.Access.String())

	if effAuth.Access == AccessPermission {
		setMappingNode(opNode, "x-permissions", newStringFlowSequence(effAuth.Permissions...))
		if len(effAuth.Permissions) > 1 && effAuth.PermissionMode != PermissionModeUnspecified {
			setMappingScalar(opNode, "x-permission-mode", strings.ToLower(effAuth.PermissionMode.String()))
		}
		if effAuth.ExactPermission {
			setMappingBool(opNode, "x-exact-permission", true)
		}
	}
	if effAuth.Access == AccessPublic && effAuth.OptionalAuth {
		setMappingBool(opNode, "x-optional-auth", true)
	}

	if route.Binding.ResponseMode == ResponseModeVOAdapter {
		setMappingBool(opNode, "x-vo-adapter", true)
	}
	if route.Binding.CustomHandler {
		setMappingBool(opNode, "x-custom-handler", true)
	}

	if effAuth.Access == AccessPublic {
		setMappingNode(opNode, "security", &yaml.Node{
			Kind:  yaml.SequenceNode,
			Tag:   "!!seq",
			Style: yaml.FlowStyle,
		})
	} else {
		setMappingNode(opNode, "security", newBladeAuthSecuritySeq())
	}

	paramsNode, pathBoundProtoFields := g.buildOperationParameters(route)
	if len(paramsNode.Content) > 0 {
		setMappingNode(opNode, "parameters", paramsNode)
	}

	if reqBodyNode := g.buildOperationRequestBody(route, pathBoundProtoFields); reqBodyNode != nil {
		setMappingNode(opNode, "requestBody", reqBodyNode)
	}

	responsesNode := g.buildOperationResponses(route)
	setMappingNode(opNode, "responses", responsesNode)

	pathItemNode := ensureMappingKey(g.pathsNode, route.NormalizedPath)
	methodKey := strings.ToLower(route.HTTPMethod)
	if lookupMappingValue(pathItemNode, methodKey) != nil {
		return fmt.Errorf("contract: duplicate generated OpenAPI route %s %s", route.HTTPMethod, route.NormalizedPath)
	}
	setMappingNode(pathItemNode, methodKey, opNode)
	return nil
}

func serviceTagName(m *MethodSpec) string {
	if m.ServiceShortName != "" {
		return m.ServiceShortName
	}
	return m.LogicalService
}

func (g *openAPIGenerator) ensureTag(name, serviceFullName, logicalService string) {
	if _, ok := g.existingTags[name]; ok {
		return
	}
	g.existingTags[name] = struct{}{}
	tagObj := newMappingNode()
	setMappingScalar(tagObj, "name", name)
	desc := serviceFullName
	if logicalService != "" {
		desc = fmt.Sprintf("%s（逻辑服务：%s）", serviceFullName, logicalService)
	}
	setMappingScalar(tagObj, "description", desc)
	g.tagsNode.Content = append(g.tagsNode.Content, tagObj)
}

func (g *openAPIGenerator) allocateOperationID(route HTTPRouteSpec) string {
	base := fmt.Sprintf("%s_%s", route.Method.ServiceShortName, route.Method.Name)
	candidates := []string{base}
	if route.IsAdditionalBinding {
		candidates = []string{
			fmt.Sprintf("%s_%s", base, strings.ToUpper(route.HTTPMethod)),
			fmt.Sprintf("%s_b%d", base, route.BindingIndex+1),
			base,
		}
	}
	for _, cand := range candidates {
		if _, used := g.usedOpIDs[cand]; !used {
			g.usedOpIDs[cand] = struct{}{}
			return cand
		}
	}
	for idx := 2; ; idx++ {
		cand := fmt.Sprintf("%s_%d", base, idx)
		if _, used := g.usedOpIDs[cand]; !used {
			g.usedOpIDs[cand] = struct{}{}
			return cand
		}
	}
}

func (g *openAPIGenerator) buildOperationParameters(route HTTPRouteSpec) (*yaml.Node, map[string]bool) {
	params := newSequenceNode()
	pathBound := make(map[string]bool)
	m := route.Method
	effAuth := route.EffectiveAuth()

	if effAuth.Access != AccessPublic || effAuth.TenantMode == TenantModeRequired {
		refNode := newMappingNode()
		setMappingScalar(refNode, "$ref", openAPITenantHeaderRef)
		params.Content = append(params.Content, refNode)
	}

	if route.Binding.IdempotentMode == IdempotentHeaderKey {
		idemSchema := newMappingNode()
		setMappingScalar(idemSchema, "type", "string")
		idemParam := newMappingNode()
		setMappingScalar(idemParam, "name", "Idempotency-Key")
		setMappingScalar(idemParam, "in", "header")
		setMappingBool(idemParam, "required", false)
		setMappingNode(idemParam, "schema", idemSchema)
		setMappingScalar(idemParam, "description", "可选请求幂等防重放键")
		params.Content = append(params.Content, idemParam)
	}

	pathParamNames := extractPathParamNames(route.NormalizedPath)
	for _, paramName := range pathParamNames {
		var matched *FieldSpec
		for idx := range m.InputFields {
			spec := &m.InputFields[idx]
			if spec.Name == paramName {
				matched = spec
				break
			}
		}
		if matched == nil {
			for idx := range m.InputFields {
				spec := &m.InputFields[idx]
				if effectiveFieldJSONName(spec.Descriptor, *spec, route.Binding.JsonNaming) == paramName {
					matched = spec
					break
				}
			}
		}

		var paramSchema *yaml.Node
		if matched != nil && !matched.ServerInjected {
			pathBound[matched.Name] = true
			if matched.Descriptor != nil && !matched.Descriptor.IsList() && !matched.Descriptor.IsMap() &&
				matched.Descriptor.Kind() != protoreflect.MessageKind && matched.Descriptor.Kind() != protoreflect.GroupKind {
				paramSchema = buildScalarSchema(matched.Descriptor, *matched, schemaRoleRequest)
			}
		}
		if paramSchema == nil {
			paramSchema = newMappingNode()
			setMappingScalar(paramSchema, "type", "string")
		}

		pNode := newMappingNode()
		setMappingScalar(pNode, "name", paramName)
		setMappingScalar(pNode, "in", "path")
		setMappingBool(pNode, "required", true)
		setMappingNode(pNode, "schema", paramSchema)
		params.Content = append(params.Content, pNode)
	}

	switch route.Binding.RequestMode {
	case RequestModeQuery:
		for _, spec := range m.InputFields {
			if spec.ServerInjected || pathBound[spec.Name] {
				continue
			}
			fd := spec.Descriptor
			qName := effectiveFieldJSONName(fd, spec, route.Binding.JsonNaming)
			qSchema := g.buildQueryFieldSchema(fd, spec)
			qNode := newMappingNode()
			setMappingScalar(qNode, "name", qName)
			setMappingScalar(qNode, "in", "query")
			setMappingBool(qNode, "required", spec.Required)
			setMappingNode(qNode, "schema", qSchema)
			params.Content = append(params.Content, qNode)
		}
	case RequestModeIDList:
		idsParamSchema := newMappingNode()
		setMappingScalar(idsParamSchema, "type", "string")
		idsParam := newMappingNode()
		setMappingScalar(idsParam, "name", "ids")
		setMappingScalar(idsParam, "in", "query")
		setMappingBool(idsParam, "required", false)
		setMappingNode(idsParam, "schema", idsParamSchema)
		setMappingScalar(idsParam, "description", "逗号分隔的正整数雪花 ID 列表（也可通过请求体 ids / ids_str 提交）")
		params.Content = append(params.Content, idsParam)

		for _, spec := range m.InputFields {
			if spec.ServerInjected || pathBound[spec.Name] {
				continue
			}
			fd := spec.Descriptor
			if spec.Name == "ids" || spec.Name == "ids_str" {
				continue
			}
			if fd.IsList() || fd.IsMap() || fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				continue
			}
			qName := effectiveFieldJSONName(fd, spec, route.Binding.JsonNaming)
			if qName == "ids" || qName == "ids_str" {
				continue
			}
			qNode := newMappingNode()
			setMappingScalar(qNode, "name", qName)
			setMappingScalar(qNode, "in", "query")
			setMappingBool(qNode, "required", false)
			setMappingNode(qNode, "schema", buildScalarSchema(fd, spec, schemaRoleRequest))
			params.Content = append(params.Content, qNode)
		}
	}

	return params, pathBound
}

func (g *openAPIGenerator) buildQueryFieldSchema(fd protoreflect.FieldDescriptor, spec FieldSpec) *yaml.Node {
	if fd.IsList() {
		itemSchema := buildScalarSchema(fd, spec, schemaRoleRequest)
		arr := newMappingNode()
		setMappingScalar(arr, "type", "array")
		setMappingNode(arr, "items", itemSchema)
		if spec.WriteOnly {
			setMappingBool(arr, "writeOnly", true)
		}
		return arr
	}
	schema := buildScalarSchema(fd, spec, schemaRoleRequest)
	if spec.WriteOnly {
		setMappingBool(schema, "writeOnly", true)
	}
	return schema
}

func (g *openAPIGenerator) buildOperationRequestBody(route HTTPRouteSpec, pathBound map[string]bool) *yaml.Node {
	if strings.EqualFold(route.HTTPMethod, "GET") {
		return nil
	}

	m := route.Method
	var schemaName string
	var required bool

	switch route.Binding.RequestMode {
	case RequestModeJSONStrict:
		schemaName = g.ensureMessageSchema(m.Input, schemaRoleRequest, route.Binding.JsonNaming, true, false, pathBound)
		required = true
	case RequestModeJSON:
		schemaName = g.ensureMessageSchema(m.Input, schemaRoleRequest, route.Binding.JsonNaming, false, false, pathBound)
		required = true
	case RequestModeIDList:
		schemaName = g.ensureMessageSchema(m.Input, schemaRoleIDListRequest, route.Binding.JsonNaming, false, false, pathBound)
		required = false
	case RequestModeCustom:
		if !hasVisibleRequestFields(m.Input, pathBound) {
			return nil
		}
		schemaName = g.ensureMessageSchema(m.Input, schemaRoleRequest, route.Binding.JsonNaming, false, true, pathBound)
		required = false
	default:
		return nil
	}

	schemaRef := newMappingNode()
	setMappingScalar(schemaRef, "$ref", openAPISchemaRefPrefix+schemaName)

	mediaType := newMappingNode()
	setMappingNode(mediaType, "schema", schemaRef)

	content := newMappingNode()
	setMappingNode(content, "application/json", mediaType)

	reqBody := newMappingNode()
	setMappingBool(reqBody, "required", required)
	setMappingNode(reqBody, "content", content)
	return reqBody
}

func hasVisibleRequestFields(msg protoreflect.MessageDescriptor, pathBound map[string]bool) bool {
	if msg == nil {
		return false
	}
	for _, spec := range FieldsOf(msg) {
		if spec.ServerInjected || pathBound[spec.Name] {
			continue
		}
		return true
	}
	return false
}

func (g *openAPIGenerator) buildOperationResponses(route HTTPRouteSpec) *yaml.Node {
	responses := newMappingNode()
	m := route.Method

	envelopeName := g.ensureResponseEnvelopeSchema(m.Output, route.Binding.JsonNaming, route.Binding.ResponseMode == ResponseModeVOAdapter)

	resp200 := newMappingNode()
	if route.Binding.ResponseMode == ResponseModeCustom {
		setMappingScalar(resp200, "description", "自定义或流式响应")
	} else {
		setMappingScalar(resp200, "description", "统一响应")
	}

	if route.Binding.NoStore {
		ccSchema := newMappingNode()
		setMappingScalar(ccSchema, "type", "string")
		setMappingNode(ccSchema, "enum", newStringFlowSequence("no-store"))
		ccHeader := newMappingNode()
		setMappingNode(ccHeader, "schema", ccSchema)
		headers := newMappingNode()
		setMappingNode(headers, "Cache-Control", ccHeader)
		setMappingNode(resp200, "headers", headers)
	}

	envRef := newMappingNode()
	setMappingScalar(envRef, "$ref", openAPISchemaRefPrefix+envelopeName)
	jsonMedia := newMappingNode()
	setMappingNode(jsonMedia, "schema", envRef)

	content := newMappingNode()
	setMappingNode(content, "application/json", jsonMedia)
	if route.Binding.ResponseMode == ResponseModeCustom {
		binSchema := newMappingNode()
		setMappingScalar(binSchema, "type", "string")
		setMappingScalar(binSchema, "format", "binary")
		binMedia := newMappingNode()
		setMappingNode(binMedia, "schema", binSchema)
		setMappingNode(content, "application/octet-stream", binMedia)
	}
	setMappingNode(resp200, "content", content)
	setMappingNode(responses, "200", resp200)

	if route.EffectiveAuth().Access != AccessPublic {
		resp401 := newMappingNode()
		setMappingScalar(resp401, "description", "未认证或令牌失效")
		setMappingNode(responses, "401", resp401)

		resp403 := newMappingNode()
		setMappingScalar(resp403, "description", "权限或租户校验失败")
		setMappingNode(responses, "403", resp403)
	}

	if route.Binding.MaxBodyBytes > 0 {
		resp413 := newMappingNode()
		setMappingScalar(resp413, "description", "请求体超出允许的最大字节数")
		setMappingNode(responses, "413", resp413)
	}

	resp503 := newMappingNode()
	setMappingScalar(resp503, "description", "上游业务服务或授权服务暂不可用")
	setMappingNode(responses, "503", resp503)

	return responses
}

func (g *openAPIGenerator) ensureResponseEnvelopeSchema(output protoreflect.MessageDescriptor, naming JsonNaming, isVOAdapter bool) string {
	dataSchema, payloadSchemaName := g.buildFieldMessageSchemaOrInline(output, schemaRoleResponse, naming, false, false)

	var baseName string
	if payloadSchemaName != "" {
		if isVOAdapter {
			baseName = payloadSchemaName + "VOResponse"
		} else {
			baseName = payloadSchemaName + "Response"
		}
	} else {
		pkgPrefix := packagePascalPrefix(output)
		msgName := "Empty"
		if output != nil {
			msgName = messageShortCompositeName(output)
		}
		if isVOAdapter {
			baseName = pkgPrefix + msgName + "VOResponse"
		} else {
			baseName = pkgPrefix + msgName + "Response"
		}
	}

	outputFullName := "nil"
	if output != nil {
		outputFullName = string(output.FullName())
	}
	key := schemaVariantKey{
		msgFullName: "__envelope__:" + outputFullName + ":" + fmt.Sprintf("vo=%v", isVOAdapter),
		role:        schemaRoleResponse,
		naming:      naming,
	}
	if existing, ok := g.variantSchemas[key]; ok {
		return existing
	}

	schemaName := g.allocateSchemaName(key, baseName, output)
	g.variantSchemas[key] = schemaName

	props := newMappingNode()
	codeProp := newMappingNode()
	setMappingScalar(codeProp, "type", "integer")
	setMappingNode(props, "code", codeProp)

	successProp := newMappingNode()
	setMappingScalar(successProp, "type", "boolean")
	setMappingNode(props, "success", successProp)

	msgProp := newMappingNode()
	setMappingScalar(msgProp, "type", "string")
	setMappingNode(props, "msg", msgProp)

	dataProp := makeNullableSchemaNode(dataSchema)
	setMappingNode(props, "data", dataProp)

	envNode := newMappingNode()
	setMappingScalar(envNode, "type", "object")
	setMappingNode(envNode, "required", newStringFlowSequence("code", "success", "msg", "data"))
	setMappingBool(envNode, "additionalProperties", false)
	if isVOAdapter {
		setMappingBool(envNode, "x-vo-adapter", true)
	}
	setMappingNode(envNode, "properties", props)

	setMappingNode(g.schemasNode, schemaName, envNode)
	return schemaName
}

func (g *openAPIGenerator) ensureMessageSchema(
	msg protoreflect.MessageDescriptor,
	role schemaRole,
	naming JsonNaming,
	strict bool,
	custom bool,
	excludedPathFields map[string]bool,
) string {
	excludedKey := ""
	if len(excludedPathFields) > 0 {
		keys := make([]string, 0, len(excludedPathFields))
		for k := range excludedPathFields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		excludedKey = strings.Join(keys, ",")
	}
	key := schemaVariantKey{
		msgFullName:        string(msg.FullName()),
		role:               role,
		naming:             naming,
		strict:             strict,
		custom:             custom,
		excludedPathFields: excludedKey,
	}
	if existing, ok := g.variantSchemas[key]; ok {
		return existing
	}

	baseName := messageShortCompositeName(msg)
	if role == schemaRoleIDListRequest && !strings.HasSuffix(baseName, "IDListRequest") {
		if _, claimed := g.claimedSchemas[baseName]; claimed {
			baseName = baseName + "_IDListRequest"
		}
	}

	schemaName := g.allocateSchemaName(key, baseName, msg)
	g.variantSchemas[key] = schemaName

	// 先占位注册到 components.schemas，再递归解析子字段，避免自引用或循环依赖消息导致无限递归。
	schemaObj := newMappingNode()
	setMappingNode(g.schemasNode, schemaName, schemaObj)

	if role == schemaRoleIDListRequest {
		g.populateIDListSchemaObject(schemaObj, msg, naming, excludedPathFields)
		return schemaName
	}

	g.populateMessageSchemaObject(schemaObj, msg, role, naming, strict, custom, excludedPathFields)
	return schemaName
}

func (g *openAPIGenerator) populateIDListSchemaObject(
	schemaObj *yaml.Node,
	msg protoreflect.MessageDescriptor,
	naming JsonNaming,
	excludedPathFields map[string]bool,
) {
	setMappingScalar(schemaObj, "type", "object")
	setMappingBool(schemaObj, "additionalProperties", false)

	props := newMappingNode()
	var requiredFields []string
	hasIDsStr := false

	for _, spec := range FieldsOf(msg) {
		if spec.ServerInjected || excludedPathFields[spec.Name] {
			continue
		}
		fd := spec.Descriptor
		if spec.Name == "ids" {
			itemSchema := buildScalarSchema(fd, spec, schemaRoleRequest)
			idsArr := newMappingNode()
			setMappingScalar(idsArr, "type", "array")
			setMappingNode(idsArr, "items", itemSchema)
			setMappingScalar(idsArr, "description", "正整数雪花 ID 列表（与 ids_str 二选一）")
			setMappingNode(props, "ids", idsArr)
			continue
		}
		propName := effectiveFieldJSONName(fd, spec, naming)
		if propName == "ids_str" {
			hasIDsStr = true
		}
		propSchema := g.buildFieldSchema(fd, spec, schemaRoleRequest, naming, true)
		if spec.WriteOnly {
			setMappingBool(propSchema, "writeOnly", true)
		}
		setMappingNode(props, propName, propSchema)
		if spec.Required {
			requiredFields = append(requiredFields, propName)
		}
	}

	if !hasIDsStr && lookupMappingValue(props, "ids_str") == nil {
		idsStrSchema := newMappingNode()
		setMappingScalar(idsStrSchema, "type", "string")
		setMappingScalar(idsStrSchema, "description", "可选逗号分隔的正整数 ID 字符串（与 ids 二选一）")
		setMappingNode(props, "ids_str", idsStrSchema)
	}

	if len(requiredFields) > 0 {
		setMappingNode(schemaObj, "required", newStringFlowSequence(requiredFields...))
	}
	if len(props.Content) > 0 {
		setMappingNode(schemaObj, "properties", props)
	}
}

func (g *openAPIGenerator) populateMessageSchemaObject(
	schemaObj *yaml.Node,
	msg protoreflect.MessageDescriptor,
	role schemaRole,
	naming JsonNaming,
	strict bool,
	custom bool,
	excludedPathFields map[string]bool,
) {
	setMappingScalar(schemaObj, "type", "object")
	if !custom {
		setMappingBool(schemaObj, "additionalProperties", false)
	}

	props := newMappingNode()
	var requiredFields []string

	for _, spec := range FieldsOf(msg) {
		if role == schemaRoleRequest && spec.ServerInjected {
			continue
		}
		if role == schemaRoleResponse && (spec.WriteOnly || spec.ServerInjected) {
			continue
		}
		fd := spec.Descriptor
		propName := effectiveFieldJSONName(fd, spec, naming)
		propSchema := g.buildFieldSchema(fd, spec, role, naming, strict)

		if role == schemaRoleRequest && spec.WriteOnly {
			setMappingBool(propSchema, "writeOnly", true)
		}
		if role == schemaRoleResponse && spec.Mask != "" {
			setMappingScalar(propSchema, "x-mask", spec.Mask)
		}
		if role == schemaRoleRequest && !strict && !custom && !spec.Required {
			propSchema = makeNullableSchemaNode(propSchema)
		}

		setMappingNode(props, propName, propSchema)
		if spec.Required && !(role == schemaRoleRequest && excludedPathFields[spec.Name]) {
			requiredFields = append(requiredFields, propName)
		}
	}

	if len(requiredFields) > 0 {
		setMappingNode(schemaObj, "required", newStringFlowSequence(requiredFields...))
	}
	if len(props.Content) > 0 {
		setMappingNode(schemaObj, "properties", props)
	}
}

func (g *openAPIGenerator) buildFieldSchema(
	fd protoreflect.FieldDescriptor,
	spec FieldSpec,
	role schemaRole,
	naming JsonNaming,
	strict bool,
) *yaml.Node {
	if fd.IsMap() {
		valFD := fd.MapValue()
		var valSchema *yaml.Node
		if valFD != nil && (valFD.Kind() == protoreflect.MessageKind || valFD.Kind() == protoreflect.GroupKind) {
			valSchema, _ = g.buildFieldMessageSchemaOrInline(valFD.Message(), role, naming, strict, false)
		} else if valFD != nil {
			valSchema = buildScalarSchema(valFD, FieldSpec{Descriptor: valFD}, role)
		} else {
			valSchema = newMappingNode()
		}
		mapObj := newMappingNode()
		setMappingScalar(mapObj, "type", "object")
		setMappingNode(mapObj, "additionalProperties", valSchema)
		return mapObj
	}

	if fd.IsList() {
		var itemSchema *yaml.Node
		if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
			itemSchema, _ = g.buildFieldMessageSchemaOrInline(fd.Message(), role, naming, strict, false)
		} else {
			itemSchema = buildScalarSchema(fd, spec, role)
		}
		arr := newMappingNode()
		setMappingScalar(arr, "type", "array")
		setMappingNode(arr, "items", itemSchema)
		return arr
	}

	if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
		msgSchema, _ := g.buildFieldMessageSchemaOrInline(fd.Message(), role, naming, strict, false)
		return msgSchema
	}

	return buildScalarSchema(fd, spec, role)
}

func (g *openAPIGenerator) buildFieldMessageSchemaOrInline(
	msg protoreflect.MessageDescriptor,
	role schemaRole,
	naming JsonNaming,
	strict bool,
	custom bool,
) (*yaml.Node, string) {
	if msg == nil {
		emptyObj := newMappingNode()
		setMappingScalar(emptyObj, "type", "object")
		return emptyObj, ""
	}
	if inline := buildWellKnownMessageSchema(msg); inline != nil {
		return inline, ""
	}
	schemaName := g.ensureMessageSchema(msg, role, naming, strict, custom, nil)
	refNode := newMappingNode()
	setMappingScalar(refNode, "$ref", openAPISchemaRefPrefix+schemaName)
	return refNode, schemaName
}

func buildWellKnownMessageSchema(msg protoreflect.MessageDescriptor) *yaml.Node {
	switch string(msg.FullName()) {
	case "google.protobuf.Timestamp":
		n := newMappingNode()
		setMappingScalar(n, "type", "string")
		setMappingScalar(n, "format", "date-time")
		return n
	case "google.protobuf.Duration":
		n := newMappingNode()
		setMappingScalar(n, "type", "string")
		return n
	case "google.protobuf.Empty":
		n := newMappingNode()
		setMappingScalar(n, "type", "object")
		setMappingBool(n, "additionalProperties", false)
		return n
	case "google.protobuf.Struct":
		n := newMappingNode()
		setMappingScalar(n, "type", "object")
		setMappingBool(n, "additionalProperties", true)
		return n
	case "google.protobuf.Value":
		return newMappingNode()
	case "google.protobuf.ListValue":
		n := newMappingNode()
		setMappingScalar(n, "type", "array")
		setMappingNode(n, "items", newMappingNode())
		return n
	case "google.protobuf.BoolValue":
		n := newMappingNode()
		setMappingScalar(n, "type", "boolean")
		setMappingBool(n, "nullable", true)
		return n
	case "google.protobuf.StringValue":
		n := newMappingNode()
		setMappingScalar(n, "type", "string")
		setMappingBool(n, "nullable", true)
		return n
	case "google.protobuf.BytesValue":
		n := newMappingNode()
		setMappingScalar(n, "type", "string")
		setMappingScalar(n, "format", "byte")
		setMappingBool(n, "nullable", true)
		return n
	case "google.protobuf.Int32Value", "google.protobuf.UInt32Value":
		n := newMappingNode()
		setMappingScalar(n, "type", "integer")
		setMappingScalar(n, "format", "int32")
		setMappingBool(n, "nullable", true)
		return n
	case "google.protobuf.Int64Value", "google.protobuf.UInt64Value":
		n := newMappingNode()
		setMappingScalar(n, "type", "string")
		setMappingScalar(n, "format", "int64")
		setMappingBool(n, "nullable", true)
		return n
	case "google.protobuf.FloatValue":
		n := newMappingNode()
		setMappingScalar(n, "type", "number")
		setMappingScalar(n, "format", "float")
		setMappingBool(n, "nullable", true)
		return n
	case "google.protobuf.DoubleValue":
		n := newMappingNode()
		setMappingScalar(n, "type", "number")
		setMappingScalar(n, "format", "double")
		setMappingBool(n, "nullable", true)
		return n
	case "google.protobuf.FieldMask":
		n := newMappingNode()
		setMappingScalar(n, "type", "string")
		return n
	default:
		return nil
	}
}

func buildScalarSchema(fd protoreflect.FieldDescriptor, spec FieldSpec, _ schemaRole) *yaml.Node {
	n := newMappingNode()
	if spec.IDString {
		setMappingScalar(n, "type", "string")
		setMappingScalar(n, "pattern", idStringPattern)
		setMappingScalar(n, "description", idStringDescriptionText)
		return n
	}

	switch fd.Kind() {
	case protoreflect.BoolKind:
		setMappingScalar(n, "type", "boolean")
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		setMappingScalar(n, "type", "integer")
		setMappingScalar(n, "format", "int32")
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		setMappingScalar(n, "type", "integer")
		setMappingScalar(n, "format", "int64")
		setMappingInt(n, "minimum", 0)
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		setMappingScalar(n, "type", "string")
		setMappingScalar(n, "format", "int64")
	case protoreflect.FloatKind:
		setMappingScalar(n, "type", "number")
		setMappingScalar(n, "format", "float")
	case protoreflect.DoubleKind:
		setMappingScalar(n, "type", "number")
		setMappingScalar(n, "format", "double")
	case protoreflect.StringKind:
		setMappingScalar(n, "type", "string")
	case protoreflect.BytesKind:
		setMappingScalar(n, "type", "string")
		setMappingScalar(n, "format", "byte")
	case protoreflect.EnumKind:
		setMappingScalar(n, "type", "string")
		ed := fd.Enum()
		if ed != nil && ed.Values().Len() > 0 {
			vals := make([]string, 0, ed.Values().Len())
			for i := 0; i < ed.Values().Len(); i++ {
				vals = append(vals, string(ed.Values().Get(i).Name()))
			}
			setMappingNode(n, "enum", newStringFlowSequence(vals...))
		}
	default:
		setMappingScalar(n, "type", "string")
	}
	return n
}

func (g *openAPIGenerator) allocateSchemaName(key schemaVariantKey, baseName string, msg protoreflect.MessageDescriptor) string {
	var candidates []string
	candidates = append(candidates, baseName)

	pkgPrefix := packagePascalPrefix(msg)
	if pkgPrefix != "" {
		candidates = append(candidates, pkgPrefix+baseName)
	}

	var variantParts []string
	if key.naming == JsonNamingCamelCase {
		variantParts = append(variantParts, "Camel")
	}
	switch key.role {
	case schemaRoleRequest:
		if key.strict {
			variantParts = append(variantParts, "StrictRequest")
		} else {
			variantParts = append(variantParts, "Request")
		}
	case schemaRoleResponse:
		variantParts = append(variantParts, "Response")
	case schemaRoleIDListRequest:
		variantParts = append(variantParts, "IDListRequest")
	}
	if len(variantParts) > 0 {
		suffix := strings.Join(variantParts, "_")
		candidates = append(candidates, baseName+"_"+suffix)
		if pkgPrefix != "" {
			candidates = append(candidates, pkgPrefix+baseName+"_"+suffix)
		}
	}

	for _, cand := range candidates {
		if _, taken := g.claimedSchemas[cand]; !taken {
			g.claimedSchemas[cand] = key.msgFullName
			return cand
		}
	}

	for idx := 2; ; idx++ {
		cand := fmt.Sprintf("%s_%d", baseName, idx)
		if _, taken := g.claimedSchemas[cand]; !taken {
			g.claimedSchemas[cand] = key.msgFullName
			return cand
		}
	}
}

func messageShortCompositeName(msg protoreflect.MessageDescriptor) string {
	if msg == nil {
		return ""
	}
	var parts []string
	for cur := protoreflect.Descriptor(msg); cur != nil; cur = cur.Parent() {
		md, ok := cur.(protoreflect.MessageDescriptor)
		if !ok {
			break
		}
		parts = append(parts, string(md.Name()))
	}
	slices.Reverse(parts)
	return strings.Join(parts, "_")
}

func packagePascalPrefix(msg protoreflect.MessageDescriptor) string {
	if msg == nil || msg.ParentFile() == nil {
		return ""
	}
	pkg := string(msg.ParentFile().Package())
	if pkg == "" {
		return ""
	}
	var b strings.Builder
	for _, seg := range strings.Split(pkg, ".") {
		for _, part := range strings.Split(seg, "_") {
			if part == "" {
				continue
			}
			b.WriteString(strings.ToUpper(part[:1]))
			if len(part) > 1 {
				b.WriteString(part[1:])
			}
		}
	}
	b.WriteByte('_')
	return b.String()
}

func effectiveFieldJSONName(fd protoreflect.FieldDescriptor, spec FieldSpec, naming JsonNaming) string {
	if spec.JSONNameOverride != "" {
		return spec.JSONNameOverride
	}
	if naming == JsonNamingCamelCase {
		return fd.JSONName()
	}
	return string(fd.Name())
}

func extractPathParamNames(normalizedPath string) []string {
	matches := openAPIPathParamPattern.FindAllStringSubmatch(normalizedPath, -1)
	if len(matches) == 0 {
		return nil
	}
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		if len(m) > 1 {
			out = append(out, m[1])
		}
	}
	return out
}

func makeNullableSchemaNode(schema *yaml.Node) *yaml.Node {
	if schema == nil {
		n := newMappingNode()
		setMappingBool(n, "nullable", true)
		return n
	}
	if lookupMappingValue(schema, "$ref") != nil {
		wrap := newMappingNode()
		setMappingNode(wrap, "allOf", newSequenceNode(schema))
		setMappingBool(wrap, "nullable", true)
		return wrap
	}
	setMappingBool(schema, "nullable", true)
	return schema
}

func sortOpenAPIDocument(root *yaml.Node) {
	if root == nil || root.Kind != yaml.MappingNode {
		return
	}

	if components := lookupMappingValue(root, "components"); components != nil && components.Kind == yaml.MappingNode {
		if schemas := lookupMappingValue(components, "schemas"); schemas != nil && schemas.Kind == yaml.MappingNode {
			sortMappingKeysAlphabetical(schemas)
		}
		if params := lookupMappingValue(components, "parameters"); params != nil && params.Kind == yaml.MappingNode {
			sortMappingKeysAlphabetical(params)
		}
		if secSchemes := lookupMappingValue(components, "securitySchemes"); secSchemes != nil && secSchemes.Kind == yaml.MappingNode {
			sortMappingKeysAlphabetical(secSchemes)
		}
		sortMappingKeysByOrder(components, map[string]int{
			"securitySchemes": 0,
			"parameters":      1,
			"schemas":         2,
		})
	}

	if paths := lookupMappingValue(root, "paths"); paths != nil && paths.Kind == yaml.MappingNode {
		sortMappingKeysAlphabetical(paths)
		for i := 0; i+1 < len(paths.Content); i += 2 {
			pathItem := paths.Content[i+1]
			if pathItem != nil && pathItem.Kind == yaml.MappingNode {
				sortMappingKeysByOrder(pathItem, canonicalHTTPMethodRank)
			}
		}
	}

	sortMappingKeysByOrder(root, map[string]int{
		"openapi":    0,
		"info":       1,
		"servers":    2,
		"tags":       3,
		"security":   4,
		"components": 5,
		"paths":      6,
	})
}

func verifyGeneratedOpenAPI(raw []byte) error {
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("contract: 校验生成的 OpenAPI YAML 失败: %w", err)
	}
	if oa, _ := doc["openapi"].(string); oa != openAPIVersion303 {
		return fmt.Errorf("contract: 生成的 OpenAPI 版本异常 %q", oa)
	}

	var visit func(any) error
	visit = func(val any) error {
		switch node := val.(type) {
		case map[string]any:
			if refRaw, ok := node["$ref"]; ok {
				ref, ok := refRaw.(string)
				if !ok || !strings.HasPrefix(ref, "#/") {
					return fmt.Errorf("contract: 非法 OpenAPI 内部引用 %v", refRaw)
				}
				var target any = doc
				for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					m, ok := target.(map[string]any)
					if !ok {
						return fmt.Errorf("contract: 无法解析 OpenAPI 引用 %s", ref)
					}
					part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
					next, exists := m[part]
					if !exists {
						return fmt.Errorf("contract: 未定义 OpenAPI 引用 %s", ref)
					}
					target = next
				}
			}
			keys := make([]string, 0, len(node))
			for k := range node {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if err := visit(node[k]); err != nil {
					return err
				}
			}
		case []any:
			for _, item := range node {
				if err := visit(item); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return visit(doc)
}

func newMappingNode() *yaml.Node {
	return &yaml.Node{
		Kind: yaml.MappingNode,
		Tag:  "!!map",
	}
}

func newSequenceNode(items ...*yaml.Node) *yaml.Node {
	return &yaml.Node{
		Kind:    yaml.SequenceNode,
		Tag:     "!!seq",
		Content: items,
	}
}

func newStringFlowSequence(items ...string) *yaml.Node {
	content := make([]*yaml.Node, 0, len(items))
	for _, s := range items {
		content = append(content, newStringScalar(s))
	}
	return &yaml.Node{
		Kind:    yaml.SequenceNode,
		Tag:     "!!seq",
		Style:   yaml.FlowStyle,
		Content: content,
	}
}

func newBladeAuthSecuritySeq() *yaml.Node {
	entry := newMappingNode()
	setMappingNode(entry, "BladeAuth", &yaml.Node{
		Kind:  yaml.SequenceNode,
		Tag:   "!!seq",
		Style: yaml.FlowStyle,
	})
	return newSequenceNode(entry)
}

func newStringScalar(val string) *yaml.Node {
	return &yaml.Node{
		Kind:  yaml.ScalarNode,
		Tag:   "!!str",
		Value: val,
	}
}

func lookupMappingValue(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func setMappingNode(m *yaml.Node, key string, val *yaml.Node) {
	if m == nil || m.Kind != yaml.MappingNode {
		return
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1] = val
			return
		}
	}
	m.Content = append(m.Content, newStringScalar(key), val)
}

func setMappingScalar(m *yaml.Node, key, val string) {
	setMappingNode(m, key, newStringScalar(val))
}

func setMappingBool(m *yaml.Node, key string, val bool) {
	v := "false"
	if val {
		v = "true"
	}
	setMappingNode(m, key, &yaml.Node{
		Kind:  yaml.ScalarNode,
		Tag:   "!!bool",
		Value: v,
	})
}

func setMappingInt(m *yaml.Node, key string, val int64) {
	setMappingNode(m, key, &yaml.Node{
		Kind:  yaml.ScalarNode,
		Tag:   "!!int",
		Value: fmt.Sprintf("%d", val),
	})
}

func ensureMappingKey(m *yaml.Node, key string) *yaml.Node {
	if existing := lookupMappingValue(m, key); existing != nil && existing.Kind == yaml.MappingNode {
		return existing
	}
	created := newMappingNode()
	setMappingNode(m, key, created)
	return created
}

func ensureSequenceKey(m *yaml.Node, key string) *yaml.Node {
	if existing := lookupMappingValue(m, key); existing != nil && existing.Kind == yaml.SequenceNode {
		return existing
	}
	created := newSequenceNode()
	setMappingNode(m, key, created)
	return created
}

type yamlKV struct {
	key *yaml.Node
	val *yaml.Node
}

func sortMappingKeysAlphabetical(m *yaml.Node) {
	if m == nil || m.Kind != yaml.MappingNode || len(m.Content) < 4 {
		return
	}
	pairs := make([]yamlKV, 0, len(m.Content)/2)
	for i := 0; i+1 < len(m.Content); i += 2 {
		pairs = append(pairs, yamlKV{key: m.Content[i], val: m.Content[i+1]})
	}
	sort.SliceStable(pairs, func(i, j int) bool {
		return pairs[i].key.Value < pairs[j].key.Value
	})
	m.Content = m.Content[:0]
	for _, p := range pairs {
		m.Content = append(m.Content, p.key, p.val)
	}
}

func sortMappingKeysByOrder(m *yaml.Node, order map[string]int) {
	if m == nil || m.Kind != yaml.MappingNode || len(m.Content) < 4 {
		return
	}
	pairs := make([]yamlKV, 0, len(m.Content)/2)
	for i := 0; i+1 < len(m.Content); i += 2 {
		pairs = append(pairs, yamlKV{key: m.Content[i], val: m.Content[i+1]})
	}
	sort.SliceStable(pairs, func(i, j int) bool {
		ka, kb := pairs[i].key.Value, pairs[j].key.Value
		ra, okA := order[strings.ToLower(ka)]
		rb, okB := order[strings.ToLower(kb)]
		if okA && okB {
			if ra != rb {
				return ra < rb
			}
			return ka < kb
		}
		if okA {
			return true
		}
		if okB {
			return false
		}
		return ka < kb
	})
	m.Content = m.Content[:0]
	for _, p := range pairs {
		m.Content = append(m.Content, p.key, p.val)
	}
}
