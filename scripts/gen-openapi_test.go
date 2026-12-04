package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"gopkg.in/yaml.v3"
)

func buildAnnotatedReportFile(t *testing.T, mutate func(fdp *descriptorpb.FileDescriptorProto)) protoreflect.FileDescriptor {
	t.Helper()
	fdp := protodesc.ToFileDescriptorProto(reportv1.File_api_proto_report_v1_report_proto)
	for _, sd := range fdp.Service {
		if sd.GetName() != "ReportService" {
			continue
		}
		so := &descriptorpb.ServiceOptions{}
		proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
			LogicalService:     "desk",
			DefaultRpcScope:    "blade.rpc.desk.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
			DefaultHttpProfile: &bladev1.HttpProfile{
				JsonNaming: bladev1.JsonNaming_SNAKE_CASE,
				TenantMode: bladev1.TenantMode_REQUIRED,
			},
		})
		sd.Options = so
		for _, md := range sd.Method {
			mo := &descriptorpb.MethodOptions{}
			switch md.GetName() {
			case "ListReports":
				proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{
						Method:       "GET",
						Path:         "/blade-report/report/list",
						RequestMode:  bladev1.RequestMode_QUERY,
						ResponseMode: bladev1.ResponseMode_PROTO_JSON,
					},
					Auth: &bladev1.AuthPolicy{
						Access:      bladev1.AccessLevel_PERMISSION,
						Permissions: []string{"report:list"},
					},
				})
			case "RemoveReport":
				proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{
						Method:       "POST",
						Path:         "/blade-report/report/remove",
						RequestMode:  bladev1.RequestMode_ID_LIST,
						ResponseMode: bladev1.ResponseMode_PROTO_JSON,
					},
					Auth: &bladev1.AuthPolicy{
						Access:      bladev1.AccessLevel_PERMISSION,
						Permissions: []string{"report:remove"},
					},
				})
			default:
				proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
					Rpc: &bladev1.RpcPolicy{
						Identity: bladev1.RpcIdentity_INHERIT,
						Callers:  []string{"desk"},
					},
				})
			}
			md.Options = mo
		}
	}
	if mutate != nil {
		mutate(fdp)
	}
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, files.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	fd, err := protodesc.NewFile(fdp, files)
	require.NoError(t, err)
	return fd
}

func assertAllYAMLRefsResolve(t *testing.T, raw []byte) {
	t.Helper()
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	var visit func(any)
	visit = func(val any) {
		switch node := val.(type) {
		case map[string]any:
			if ref, ok := node["$ref"].(string); ok {
				require.True(t, strings.HasPrefix(ref, "#/"), "invalid ref %q", ref)
				var target any = doc
				for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					m, ok := target.(map[string]any)
					require.True(t, ok, "missing parent for ref %s", ref)
					part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
					next, exists := m[part]
					require.True(t, exists, "missing ref target %s", ref)
					target = next
				}
			}
			for _, child := range node {
				visit(child)
			}
		case []any:
			for _, child := range node {
				visit(child)
			}
		}
	}
	visit(doc)
}

func buildUnannotatedReportFile(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	fdp := protodesc.ToFileDescriptorProto(reportv1.File_api_proto_report_v1_report_proto)
	fdp.Dependency = nil
	for _, sd := range fdp.Service {
		sd.Options = nil
		for _, md := range sd.Method {
			md.Options = nil
		}
	}
	for _, msg := range fdp.MessageType {
		for _, f := range msg.Field {
			f.Options = nil
		}
	}
	files := new(protoregistry.Files)
	fd, err := protodesc.NewFile(fdp, files)
	require.NoError(t, err)
	return fd
}

func TestGenOpenAPI_ZeroAnnotationBaselineAndCheck(t *testing.T) {
	legacyBytes := []byte(`openapi: "3.0.3"
info:
  title: Synthetic Baseline
  version: "1.0.0"
paths:
  /ping:
    get:
      x-access: public
      security: []
      responses:
        "200":
          description: ok
`)

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "openapi.yaml")
	legacyPath := filepath.Join(tmpDir, "legacy.yaml")
	require.NoError(t, os.WriteFile(legacyPath, legacyBytes, 0o644))

	unannotated := []protoreflect.FileDescriptor{buildUnannotatedReportFile(t)}
	var stdout bytes.Buffer
	require.NoError(t, runGenOpenAPI(cliOptions{
		write:      true,
		outPath:    outPath,
		legacyPath: legacyPath,
	}, unannotated, &stdout))

	written, err := os.ReadFile(outPath)
	require.NoError(t, err)
	require.Equal(t, legacyBytes, written, "零注解基线 -write 必须与 inline legacy.yaml 100% 逐字节一致")

	stdout.Reset()
	require.NoError(t, runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: legacyPath,
	}, unannotated, &stdout))
	require.Contains(t, stdout.String(), "校验通过")

	// 校验当前仓库已提交的 openapi.yaml 与当前全仓描述符无漂移（兼容 legacy.yaml 存在或已删除两种阶段）。
	repoOpenAPIPath := filepath.Join("..", "api", "openapi", "openapi.yaml")
	repoLegacyPath := filepath.Join("..", "api", "openapi", "legacy.yaml")
	stdout.Reset()
	require.NoError(t, runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    repoOpenAPIPath,
		legacyPath: repoLegacyPath,
	}, repoProtoFiles(), &stdout))
	require.Contains(t, stdout.String(), "校验通过")

	// CLI 参数互斥与空路径校验。
	_, err = parseCLIOptions([]string{})
	require.Error(t, err)
	_, err = parseCLIOptions([]string{"-write", "-check"})
	require.Error(t, err)
	_, err = parseCLIOptions([]string{"-check", "-out", "  "})
	require.Error(t, err)
	_, err = parseCLIOptions([]string{"-check", "extra-arg"})
	require.Error(t, err)
}

func TestGenOpenAPI_TamperDriftDetection(t *testing.T) {
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "openapi.yaml")
	missingLegacy := filepath.Join(tmpDir, "absent-legacy.yaml")

	require.NoError(t, runGenOpenAPI(cliOptions{
		write:      true,
		outPath:    outPath,
		legacyPath: missingLegacy,
	}, repoProtoFiles(), nil))

	baselineBytes, err := os.ReadFile(outPath)
	require.NoError(t, err)

	// 人为篡改目标 openapi.yaml 触发 -check 漂移失败。
	tampered := append(append([]byte(nil), baselineBytes...), []byte("\n# tampered-openapi\n")...)
	require.NoError(t, os.WriteFile(outPath, tampered, 0o644))

	err = runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: missingLegacy,
	}, repoProtoFiles(), nil)
	require.Error(t, err)
	msg := err.Error()
	require.Contains(t, msg, "openapi.yaml")
	require.Contains(t, msg, "drift")
	require.Contains(t, msg, "mismatch")

	// 执行 -write 恢复逐字节一致后，-check 重新通过。
	require.NoError(t, runGenOpenAPI(cliOptions{
		write:      true,
		outPath:    outPath,
		legacyPath: missingLegacy,
	}, repoProtoFiles(), nil))
	require.NoError(t, runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: missingLegacy,
	}, repoProtoFiles(), nil))
}

func TestGenOpenAPI_ZeroLegacyEmitsGatewayNativeRoutesAndSchemas(t *testing.T) {
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "openapi.yaml")
	missingLegacy := filepath.Join(tmpDir, "absent-legacy.yaml")

	require.NoError(t, runGenOpenAPI(cliOptions{
		write:      true,
		outPath:    outPath,
		legacyPath: missingLegacy,
	}, repoProtoFiles(), nil))
	require.NoError(t, runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: missingLegacy,
	}, repoProtoFiles(), nil))

	generated, err := os.ReadFile(outPath)
	require.NoError(t, err)
	assertAllYAMLRefsResolve(t, generated)

	var doc struct {
		OpenAPI    string           `yaml:"openapi"`
		Tags       []map[string]any `yaml:"tags"`
		Components struct {
			Schemas map[string]map[string]any `yaml:"schemas"`
		} `yaml:"components"`
		Paths map[string]map[string]map[string]any `yaml:"paths"`
	}
	require.NoError(t, yaml.Unmarshal(generated, &doc))
	require.Equal(t, "3.0.3", doc.OpenAPI)

	tagSet := make(map[string]bool)
	for _, tg := range doc.Tags {
		if name, ok := tg["name"].(string); ok {
			tagSet[name] = true
		}
	}
	require.True(t, tagSet["Health & Observability"])
	require.True(t, tagSet["Auth"])
	require.True(t, tagSet["System - User"])

	require.Contains(t, doc.Components.Schemas, "ApiResponse")
	require.Contains(t, doc.Components.Schemas, "UserImportResult")

	for _, p := range []string{"/ping", "/healthz/live", "/healthz/ready", "/metrics", "/openapi.yaml"} {
		op := doc.Paths[p]["get"]
		require.NotNil(t, op, "missing native infra route GET %s", p)
		require.Equal(t, "public", op["x-access"])
		require.Empty(t, op["security"])
	}

	csrfOp := doc.Paths["/blade-auth/session/csrf"]["get"]
	require.NotNil(t, csrfOp)
	require.Equal(t, "public", csrfOp["x-access"])
	require.Empty(t, csrfOp["security"])

	valOp := doc.Paths["/blade-auth/oauth/validate-token"]["get"]
	require.NotNil(t, valOp)
	require.Equal(t, "authenticated", valOp["x-access"])

	expOp := doc.Paths["/blade-system/user/export"]["get"]
	require.NotNil(t, expOp)
	require.Equal(t, "permission", expOp["x-access"])
	require.Equal(t, []any{"user:export"}, expOp["x-permissions"])

	impOp := doc.Paths["/blade-system/user/import"]["post"]
	require.NotNil(t, impOp)
	require.Equal(t, "permission", impOp["x-access"])
	require.Equal(t, []any{"user:add"}, impOp["x-permissions"])
}

func TestGenOpenAPI_AnnotatedDescriptorsWriteCheckAndRefResolve(t *testing.T) {
	fd := buildAnnotatedReportFile(t, nil)
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "openapi.yaml")
	legacyPath := filepath.Join(tmpDir, "legacy.yaml")

	legacyYAML := `openapi: "3.0.3"
info:
  title: Legacy
  version: "1.0.0"
paths:
  /ping:
    get:
      x-access: public
      security: []
      responses:
        "200":
          description: ok
`
	require.NoError(t, os.WriteFile(legacyPath, []byte(legacyYAML), 0o644))

	require.NoError(t, runGenOpenAPI(cliOptions{
		write:      true,
		outPath:    outPath,
		legacyPath: legacyPath,
	}, []protoreflect.FileDescriptor{fd}, nil))

	generated, err := os.ReadFile(outPath)
	require.NoError(t, err)
	assertAllYAMLRefsResolve(t, generated)

	var doc struct {
		OpenAPI string                               `yaml:"openapi"`
		Paths   map[string]map[string]map[string]any `yaml:"paths"`
	}
	require.NoError(t, yaml.Unmarshal(generated, &doc))
	require.Equal(t, "3.0.3", doc.OpenAPI)
	require.Contains(t, doc.Paths, "/ping")
	require.Contains(t, doc.Paths, "/blade-report/report/list")
	require.Contains(t, doc.Paths, "/blade-report/report/remove")
	require.Equal(t, "/report.v1.ReportService/ListReports", doc.Paths["/blade-report/report/list"]["get"]["x-rpc"])

	require.NoError(t, runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: legacyPath,
	}, []protoreflect.FileDescriptor{fd}, nil))

	// 变更契约路径后，旧 openapi.yaml 必须触发 -check 漂移失败。
	mutatedFD := buildAnnotatedReportFile(t, func(fdp *descriptorpb.FileDescriptorProto) {
		for _, sd := range fdp.Service {
			for _, md := range sd.Method {
				if md.GetName() == "ListReports" {
					mo := proto.GetExtension(md.Options, bladev1.E_Method).(*bladev1.MethodOptions)
					mo.Http.Path = "/blade-report/report/list-v2"
					proto.SetExtension(md.Options, bladev1.E_Method, mo)
				}
			}
		}
	})
	err = runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: legacyPath,
	}, []protoreflect.FileDescriptor{mutatedFD}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "drift")
}

func TestGenOpenAPI_LegacyPathConflictFails(t *testing.T) {
	fd := buildAnnotatedReportFile(t, nil)
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "openapi.yaml")
	legacyPath := filepath.Join(tmpDir, "legacy.yaml")

	conflictLegacy := `paths:
  /blade-report/report/list:
    get:
      responses:
        "200":
          description: duplicate
`
	require.NoError(t, os.WriteFile(legacyPath, []byte(conflictLegacy), 0o644))

	for _, checkMode := range []bool{false, true} {
		err := runGenOpenAPI(cliOptions{
			write:      !checkMode,
			check:      checkMode,
			outPath:    outPath,
			legacyPath: legacyPath,
		}, []protoreflect.FileDescriptor{fd}, nil)
		require.Error(t, err)
		msg := strings.ToLower(err.Error())
		require.Contains(t, msg, "conflict")
		require.Contains(t, msg, "duplicate")
		require.Contains(t, msg, "legacy")
		require.Contains(t, msg, "/blade-report/report/list")
	}
}

func TestGenOpenAPI_InvalidContractFailsClosed(t *testing.T) {
	badFD := buildAnnotatedReportFile(t, func(fdp *descriptorpb.FileDescriptorProto) {
		for _, sd := range fdp.Service {
			if sd.GetName() == "ReportService" {
				so := proto.GetExtension(sd.Options, bladev1.E_Service).(*bladev1.ServiceOptions)
				so.LogicalService = "INVALID_SVC!"
				proto.SetExtension(sd.Options, bladev1.E_Service, so)
			}
		}
	})

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "openapi.yaml")
	legacyPath := filepath.Join(tmpDir, "legacy.yaml")
	require.NoError(t, os.WriteFile(legacyPath, []byte("openapi: 3.0.3\npaths:\n  /ping:\n    get:\n      responses:\n        '200': {description: ok}\n"), 0o644))

	err := runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: legacyPath,
	}, []protoreflect.FileDescriptor{badFD}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "logical_service")
	require.Contains(t, err.Error(), "INVALID_SVC!")
}

func TestGenOpenAPI_MissingLegacyWithoutAnnotationsFailsClosed(t *testing.T) {
	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "openapi.yaml")
	missingLegacy := filepath.Join(tmpDir, "does-not-exist.yaml")

	err := runGenOpenAPI(cliOptions{
		check:      true,
		outPath:    outPath,
		legacyPath: missingLegacy,
	}, []protoreflect.FileDescriptor{buildUnannotatedReportFile(t)}, nil)
	require.Error(t, err)
}
