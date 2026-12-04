// Package main 根据 pkg/contract 契约注册表与过渡期 legacy.yaml 基线生成 OpenAPI 3.0.3 规范，并提供 -check 漂移门禁。
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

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
	"github.com/go-blade/pkg/contract"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type cliOptions struct {
	write      bool
	check      bool
	outPath    string
	legacyPath string
}

func main() {
	opts, err := parseCLIOptions(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := runGenOpenAPI(opts, repoProtoFiles(), os.Stdout); err != nil {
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

func parseCLIOptions(args []string) (cliOptions, error) {
	var opts cliOptions
	fs := flag.NewFlagSet("gen-openapi", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.BoolVar(&opts.write, "write", false, "重新生成并写入 OpenAPI 3.0.3 契约文件")
	fs.BoolVar(&opts.check, "check", false, "仅在内存中生成并与目标 OpenAPI 文件逐字节校验是否存在漂移")
	fs.StringVar(&opts.outPath, "out", filepath.Join("api", "openapi", "openapi.yaml"), "OpenAPI YAML 输出文件路径")
	fs.StringVar(&opts.legacyPath, "legacy", filepath.Join("api", "openapi", "legacy.yaml"), "过渡期存量 OpenAPI YAML 片段文件路径")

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
	if opts.write == opts.check {
		return errors.New("必须且只能指定 -write 或 -check 之一")
	}
	if strings.TrimSpace(opts.outPath) == "" {
		return errors.New("-out 不能为空")
	}
	return nil
}

func runGenOpenAPI(opts cliOptions, files []protoreflect.FileDescriptor, stdout io.Writer) error {
	if err := validateCLIOptions(opts); err != nil {
		return err
	}

	generated, err := generateOpenAPIFromDescriptors(files, opts.legacyPath)
	if err != nil {
		return err
	}

	if opts.check {
		return checkOpenAPIFile(opts.outPath, generated, stdout)
	}
	return writeOpenAPIFile(opts.outPath, generated, stdout)
}

func generateOpenAPIFromDescriptors(files []protoreflect.FileDescriptor, legacyPath string) ([]byte, error) {
	var legacyYAML []byte
	if strings.TrimSpace(legacyPath) != "" {
		raw, err := os.ReadFile(legacyPath)
		if err != nil {
			if !os.IsNotExist(err) {
				return nil, fmt.Errorf("读取 legacy OpenAPI 文件 %q 失败: %w", legacyPath, err)
			}
		} else {
			legacyYAML = raw
		}
	}

	reg, err := contract.Load(files...)
	if err != nil {
		// 仅在契约过渡期（0 个已标注 service 且存在非空 legacy.yaml）允许退回 nil 注册表处理；
		// 任何结构/语义校验错误或 legacy.yaml 为空时保持 Fail-Closed。
		if !contract.IsNoAnnotatedServicesError(err) || len(bytes.TrimSpace(legacyYAML)) == 0 {
			return nil, err
		}
		reg = nil
	} else if len(bytes.TrimSpace(legacyYAML)) == 0 {
		// legacy.yaml 清零退场后，为非 gRPC 网关原生路由提供确定的 OpenAPI 基线。
		legacyYAML = gatewayNativeOpenAPIBaseline()
	}

	generated, err := reg.GenerateOpenAPI(legacyYAML)
	if err != nil {
		return nil, err
	}
	return generated, nil
}

func gatewayNativeOpenAPIBaseline() []byte {
	return []byte(`openapi: "3.0.3"
info:
  title: go-blade 云原生微服务统一网关 API 契约
  description: |
    对标 SpringBlade / Saber 企业级规范的 ` + "`go-blade`" + ` 统一网关 HTTP OpenAPI 3.0 契约规范。
    - 所有 ` + "`snowflake.ID`" + ` 雪花主键统一以 JSON 字符串（` + "`string`" + `）传输，防止前端 JavaScript 64 位整数精度丢失；
    - 多租户请求头通过 ` + "`Blade-Tenant-Id`" + ` 传递（缺省 ` + "`\"000000\"`" + `）；
    - 登录态凭证通过 ` + "`Blade-Auth: bearer <access_token>`" + ` 或 ` + "`Authorization: Bearer <access_token>`" + ` 传递。
  version: "1.2.0"
servers:
  - url: http://127.0.0.1:8080
    description: 本地开发环境统一网关
tags:
  - name: Health & Observability
    description: 存活探针、全依赖就绪探针、Prometheus 指标与 OpenAPI 契约
  - name: Auth
    description: 图形验证码、双 Token 登录/刷新、Token 黑名单登出及 Ory Hydra OAuth 2.1 Challenge
  - name: System - User
    description: 用户管理、自助改密与按租户动态参数重置密码
security:
  - BladeAuth: []
components:
  securitySchemes:
    BladeAuth:
      type: apiKey
      in: header
      name: Blade-Auth
      description: 访问令牌，格式为 ` + "`bearer <access_token>`" + `
  parameters:
    TenantHeader:
      name: Blade-Tenant-Id
      in: header
      required: false
      schema:
        type: string
        default: "000000"
      description: 租户编号（默认顶级管理租户 000000）
  schemas:
    ApiResponse:
      type: object
      required: [code, success, msg]
      properties:
        code:
          type: integer
          example: 200
        success:
          type: boolean
          example: true
        msg:
          type: string
          example: 操作成功
        data: {}
    UserImportResult:
      type: object
      nullable: true
      required: [imported, ids, errors]
      properties:
        imported:
          type: integer
          minimum: 0
        ids:
          type: array
          items:
            type: string
            example: "1123598821738675201"
        errors:
          type: array
          items:
            type: object
            required: [row, message]
            properties:
              row:
                type: integer
                minimum: 2
                description: 原始 CSV 文件中的起始行号，包含空行与多行单元格
              message:
                type: string
paths:
  /ping:
    get:
      operationId: Gateway_Ping
      x-access: public
      tags: [Health & Observability]
      summary: 网关探活心跳
      security: []
      responses:
        "200":
          description: 返回 pong
  /healthz/live:
    get:
      operationId: Gateway_HealthzLive
      x-access: public
      tags: [Health & Observability]
      summary: Kubernetes Liveness 存活探针
      security: []
      responses:
        "200":
          description: 进程存活
  /healthz/ready:
    get:
      operationId: Gateway_HealthzReady
      x-access: public
      tags: [Health & Observability]
      summary: Kubernetes Readiness 全依赖就绪探针
      security: []
      responses:
        "200":
          description: 所有核心依赖就绪
        "503":
          description: 存在不可用的下游或中间件依赖
  /metrics:
    get:
      operationId: Gateway_Metrics
      x-access: public
      tags: [Health & Observability]
      summary: Prometheus 防高基数监控指标暴露端点
      security: []
      responses:
        "200":
          description: Prometheus 文本格式指标
  /openapi.yaml:
    get:
      operationId: Gateway_OpenAPIYAML
      x-access: public
      tags: [Health & Observability]
      summary: 获取网关在线 OpenAPI 3.0 契约规范 (YAML)
      security: []
      responses:
        "200":
          description: OpenAPI 3.0.3 YAML 文档
  /blade-auth/session/csrf:
    get:
      operationId: Auth_GetBrowserSessionCSRF
      x-access: public
      tags: [Auth]
      summary: 按精确来源初始化与当前 Cookie 绑定的 CSRF token
      security: []
      responses:
        "200":
          description: 统一响应包含 csrfToken；设置 HttpOnly CSRF Cookie；no-store
        "403":
          description: 来源不允许或会话配置不安全
  /blade-auth/oauth/validate-token:
    get:
      operationId: Auth_ValidateToken
      x-access: authenticated
      tags: [Auth]
      summary: 校验当前访问令牌并返回 BladeClaims
      parameters:
        - $ref: "#/components/parameters/TenantHeader"
      responses:
        "200":
          description: 校验通过
        "401":
          description: 未认证或令牌失效
        "403":
          description: 权限或租户校验失败
  /blade-system/user/export:
    get:
      operationId: System_ExportUsers
      x-access: permission
      x-permissions: ["user:export"]
      tags: [System - User]
      summary: 导出当前租户及五级 DataScope 范围内的系统用户列表为 UTF-8 BOM CSV/Excel 表格（需权限码 user:export）
      parameters:
        - $ref: "#/components/parameters/TenantHeader"
      responses:
        "200":
          description: text/csv 表格流
        "401":
          description: 未认证或令牌失效
        "403":
          description: 权限或租户校验失败
  /blade-system/user/import:
    post:
      operationId: System_ImportUsers
      x-access: permission
      x-permissions: ["user:add"]
      tags: [System - User]
      summary: 上传表格文件批量导入系统用户，内置逐行 validator 校验与应用租户初始密码（需权限码 user:add）
      parameters:
        - $ref: "#/components/parameters/TenantHeader"
      requestBody:
        required: true
        content:
          text/csv:
            schema:
              type: string
          multipart/form-data:
            schema:
              type: object
              required: [file]
              properties:
                file:
                  type: string
                  format: binary
      responses:
        "200":
          description: 导入结果汇总。data.imported 为成功数，data.ids 为成功用户的字符串 ID，data.errors 含失败行号与安全提示。校验失败时不写入；保存阶段逐行处理，失败行不影响其他合法行，部分成功时 success 为 false，code 与 msg 表示首个错误。重试时只提交失败行。
          content:
            application/json:
              schema:
                allOf:
                  - $ref: "#/components/schemas/ApiResponse"
                  - type: object
                    properties:
                      data:
                        $ref: "#/components/schemas/UserImportResult"
        "401":
          description: 未认证或令牌失效
        "403":
          description: 权限或租户校验失败
`)
}

func checkOpenAPIFile(outPath string, expected []byte, stdout io.Writer) error {
	actual, err := os.ReadFile(outPath)
	if err != nil {
		return fmt.Errorf("读取 %s 失败（存在缺失或漂移 drift）: %w", outPath, err)
	}
	if !bytes.Equal(actual, expected) {
		line, bytePos := firstDiffLocation(actual, expected)
		return fmt.Errorf(
			"gen-openapi: %s drift detected (byte mismatch at line %d, offset %d; actual=%d bytes, expected=%d bytes); run `go run ./scripts/gen-openapi.go -write`",
			outPath, line, bytePos, len(actual), len(expected),
		)
	}
	if stdout != nil {
		fmt.Fprintf(stdout, "%s 校验通过（无漂移，共 %d 字节）\n", outPath, len(expected))
	}
	return nil
}

func writeOpenAPIFile(outPath string, expected []byte, stdout io.Writer) error {
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return fmt.Errorf("创建 OpenAPI 输出目录失败: %w", err)
	}
	if err := os.WriteFile(outPath, expected, 0o644); err != nil {
		return fmt.Errorf("写入 %s 失败: %w", outPath, err)
	}
	if stdout != nil {
		fmt.Fprintf(stdout, "已写入 %s（共 %d 字节）\n", outPath, len(expected))
	}
	return nil
}

func firstDiffLocation(actual, expected []byte) (line int, offset int) {
	limit := min(len(actual), len(expected))
	idx := limit
	for i := 0; i < limit; i++ {
		if actual[i] != expected[i] {
			idx = i
			break
		}
	}
	line = 1 + bytes.Count(expected[:idx], []byte("\n"))
	return line, idx
}
