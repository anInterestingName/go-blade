// Package integration 在独立 Compose 项目中编排运行时服务验证与全服务 PostgreSQL 集成测试。
//
// 八服务覆盖定位：
//   - 容器级实网验证（runtimeServices）：auth、system、desk、resource、ai、gateway（以及 acceptance 下的 gateway-two）；
//   - 独立数据库与隔离依赖验证（-tags=integration）：commerce（./services/commerce/...）与 vpn（./services/vpn/internal/server），
//     因其强依赖本地支付/卡密密钥环、Marzban/Hydra 面板夹具，故在独立 PostgreSQL 迁移后直接执行包级集成验证而不放入 testing.yml。
package integration

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/nacosv3"
)

const (
	integrationNacosUser  = "nacos"
	integrationNacosPass  = "blade-test-nacos-pass"
	integrationRPCTenants = "000000,100001,100002,200001,200002,300001,300002,300003,310001,310002,320001,330001"
)

var runtimeServices = []string{"auth", "system", "desk", "resource", "ai", "gateway"}

// targetGOARCH 返回集成测试容器二进制构建的目标架构；优先读取 BLADE_INTEGRATION_GOARCH 与 GOARCH，缺省回落至宿主架构 runtime.GOARCH。
func targetGOARCH() string {
	if arch := strings.TrimSpace(os.Getenv("BLADE_INTEGRATION_GOARCH")); arch != "" {
		return arch
	}
	if arch := strings.TrimSpace(os.Getenv("GOARCH")); arch != "" {
		return arch
	}
	return runtime.GOARCH
}

// Main 是容器级集成验证编排 CLI 的主入口。
func Main() {
	minimal := flag.Bool("minimal", false, "disable Redis and MQ and verify the minimal runtime")
	acceptance := flag.Bool("acceptance", false, "also verify MinIO storage and two Gateway replicas")
	review := flag.Bool("review", false, "keep the verified runtime for browser review until review.done is created")
	reviewDuration := flag.Duration("review-duration", 2*time.Hour, "maximum time to keep the isolated review runtime (1m to 24h)")
	flag.Parse()
	if *minimal && *acceptance {
		fmt.Fprintln(os.Stderr, "--minimal and --acceptance cannot be combined")
		os.Exit(1)
	}
	if *reviewDuration < time.Minute || *reviewDuration > 24*time.Hour {
		fmt.Fprintln(os.Stderr, "--review-duration must be between 1m and 24h")
		os.Exit(1)
	}
	if err := runIntegration(*minimal, *acceptance, *review, *reviewDuration); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runIntegration(minimal, acceptance, review bool, reviewDuration time.Duration) error {
	root, err := os.Getwd()
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(root, "go.work")); err != nil {
		return fmt.Errorf("run from repository root: %w", err)
	}
	runID := fmt.Sprintf("postgres-%s-%d", time.Now().UTC().Format("20060102-150405"), os.Getpid())
	if minimal {
		runID += "-minimal"
	}
	runDir := filepath.Join(root, "dist", "integration", runID)
	for _, sub := range []string{"bin", "config"} {
		if err := os.MkdirAll(filepath.Join(runDir, sub), 0755); err != nil {
			return err
		}
	}
	report, err := os.Create(filepath.Join(runDir, "runner.log"))
	if err != nil {
		return err
	}
	defer report.Close()
	stdout, stderr := io.MultiWriter(os.Stdout, report), io.MultiWriter(os.Stderr, report)
	fmt.Fprintln(stdout, "Integration reports:", runDir)
	os.Setenv("BLADE_TEST_RUN_DIR", filepath.ToSlash(runDir))
	project := "blade-test-" + runID
	os.Setenv("BLADE_TEST_COMPOSE_PROJECT", project)
	os.Setenv("BLADE_TEST_NACOS_USERNAME", integrationNacosUser)
	os.Setenv("BLADE_TEST_NACOS_PASSWORD", integrationNacosPass)
	composeArgs := []string{"compose", "-p", project, "-f", filepath.Join(root, "deploy", "docker-compose", "testing.yml")}
	if !minimal {
		composeArgs = append(composeArgs, "--profile", "with-redis")
	}
	if acceptance {
		composeArgs = append(composeArgs, "--profile", "acceptance")
	}
	run := func(dir, name string, args ...string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, name, args...)
		cmd.Dir, cmd.Stdout, cmd.Stderr = dir, stdout, stderr
		return cmd.Run()
	}
	compose := func(args ...string) error {
		return run(root, "docker", append(append([]string{}, composeArgs...), args...)...)
	}
	composePhase := func(name string, args ...string) error {
		logFile, err := os.Create(filepath.Join(runDir, name+".log"))
		if err != nil {
			return err
		}
		defer logFile.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "docker", append(append([]string{}, composeArgs...), args...)...)
		cmd.Stdout, cmd.Stderr = io.MultiWriter(stdout, logFile), io.MultiWriter(stderr, logFile)
		return cmd.Run()
	}
	port := func(service, containerPort string) (string, error) {
		cmd := exec.Command("docker", append(append([]string{}, composeArgs...), "port", service, containerPort)...)
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), err
	}
	buildArch := targetGOARCH()
	for _, service := range runtimeServices {
		fmt.Fprintf(stdout, "Building integration binary: %s (linux/%s)\n", service, buildArch)
		cmd := exec.Command("go", "build", "-o", filepath.Join(runDir, "bin", service), "./cmd/api")
		cmd.Dir = filepath.Join(root, "services", service)
		cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+buildArch, "CGO_ENABLED=0")
		cmd.Stdout, cmd.Stderr = stdout, stderr
		if err := cmd.Run(); err != nil {
			return err
		}
		config := runtimeConfig(service, minimal)
		if err := os.WriteFile(filepath.Join(runDir, "config", service+".yaml"), []byte(config), 0644); err != nil {
			return err
		}
	}
	fmt.Fprintf(stdout, "Building integration binary: rpc-bootstrap (linux/%s)\n", buildArch)
	bootstrapBuild := exec.Command("go", "build", "-o", filepath.Join(runDir, "bin", "rpc-bootstrap"), "./scripts/rpc-bootstrap.go")
	bootstrapBuild.Dir = root
	bootstrapBuild.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+buildArch, "CGO_ENABLED=0")
	bootstrapBuild.Stdout, bootstrapBuild.Stderr = stdout, stderr
	if err := bootstrapBuild.Run(); err != nil {
		return err
	}
	policiesRaw, err := os.ReadFile(filepath.Join(root, "deploy", "rpc", "policies.json"))
	if err != nil {
		return fmt.Errorf("read rpc policies: %w", err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "policies.json"), policiesRaw, 0644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(runDir, "config", "bootstrap.yaml"), []byte(nacosBootstrapConfig()), 0644); err != nil {
		return err
	}

	defer func() {
		logFile, err := os.Create(filepath.Join(runDir, "containers.log"))
		if err == nil {
			cmd := exec.Command("docker", append(append([]string{}, composeArgs...), "logs", "--no-color")...)
			cmd.Stdout, cmd.Stderr = logFile, logFile
			_ = cmd.Run()
			_ = logFile.Close()
		}
		if err := compose("down", "--volumes", "--remove-orphans"); err != nil {
			fmt.Fprintln(os.Stderr, "test container cleanup failed:", err)
		}
		fmt.Fprintln(stdout, "Integration reports:", runDir)
	}()
	if err := run(root, "go", "version"); err != nil {
		return err
	}
	if err := run(root, "docker", "version", "--format", "{{.Server.Version}}"); err != nil {
		return err
	}
	dependencies := []string{"postgres", "nacos", "hydra"}
	if !minimal {
		dependencies = append(dependencies, "redis")
	}
	if err := composePhase("dependencies", append([]string{"up", "-d", "--wait", "--wait-timeout", "180"}, dependencies...)...); err != nil {
		return err
	}
	dbAddr, err := port("postgres", "5432")
	if err != nil {
		return err
	}
	nacosAddr, err := port("nacos", "8848")
	if err != nil {
		return err
	}
	var redisAddr string
	if !minimal {
		redisAddr, err = port("redis", "6379")
		if err != nil {
			return err
		}
	}
	if err := publishIntegrationNacosConfigs(nacosAddr, minimal, stdout); err != nil {
		return fmt.Errorf("publish Nacos configs: %w", err)
	}
	if err := composePhase("rpc-bootstrap", "--profile", "init", "run", "--rm", "rpc-bootstrap"); err != nil {
		return fmt.Errorf("run rpc-bootstrap: %w", err)
	}

	migrationDSN := postgresDSN("blade_migration:blade-local-migration", dbAddr)
	runtimeDSN := postgresDSN("blade_runtime:blade-local-runtime", dbAddr)
	os.Setenv("BLADE_TEST_POSTGRES_DSN", postgresDSN("postgres:blade-test-password", dbAddr))
	os.Setenv("BLADE_TEST_RUNTIME_DSN", runtimeDSN)
	os.Setenv("BLADE_TEST_REDIS_ADDR", redisAddr)
	os.Setenv("BLADE_PASSWORD_RESET_REDIS_ADDR", redisAddr)
	migrationLog, err := os.Create(filepath.Join(runDir, "migration.jsonl"))
	if err != nil {
		return err
	}
	migrationCtx, cancelMigration := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancelMigration()
	migrate := func() error {
		cmd := exec.CommandContext(migrationCtx, "go", "run", "./scripts/cmd/migrate")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "BLADE_MIGRATION_DSN="+migrationDSN)
		cmd.Stdout, cmd.Stderr = migrationLog, migrationLog
		return cmd.Run()
	}
	err = migrate()
	if err == nil {
		err = migrate()
		if err == nil {
			grant := exec.CommandContext(migrationCtx, "docker", append(append([]string{}, composeArgs...), "exec", "-T", "-e", "PGPASSWORD=blade-local-migration", "postgres", "psql", "-X", "-h", "127.0.0.1", "-U", "blade_migration", "-d", "blade_test", "-v", "ON_ERROR_STOP=1", "-1")...)
			sql, openErr := os.Open(filepath.Join(root, "deploy", "sql", "postgresql", "local", "runtime-grants.sql"))
			if openErr != nil {
				_ = migrationLog.Close()
				return openErr
			}
			grant.Stdin, grant.Stdout, grant.Stderr = sql, migrationLog, migrationLog
			err = grant.Run()
			_ = sql.Close()
		}
		if err == nil && !minimal && !acceptance && !review {
			verify := exec.CommandContext(migrationCtx, "go", "test", "-tags=integration",
				"-run=^(TestPostgreSQL|TestIntegration_(AuthPostgreSQL|SystemPostgreSQL|VPNPanelInventory|VPNPanelWriteRaces|PasswordResetPostgreSQLRedis)|TestIntegrationDatabaseDrivers)",
				"-count=1", "-timeout=5m", "-json", "./pkg/migration", "./pkg/database",
				"./services/auth/internal/server", "./services/system/internal/server", "./services/system/internal/svc",
				"./services/commerce/...", "./services/vpn/internal/server", "./services/gateway/test",
				"./services/desk/test", "./services/desk/internal/report",
				"./services/resource/test", "./services/resource/internal/server", "./services/ai/test", "./services/system/test")
			verify.Dir, verify.Stdout, verify.Stderr = root, migrationLog, migrationLog
			err = verify.Run()
		}
	}
	_ = migrationLog.Close()
	if err != nil {
		return fmt.Errorf("PostgreSQL deployment migration or verification failed; inspect migration.jsonl: %w", err)
	}
	if err := composePhase("startup", "up", "-d", "--wait", "--wait-timeout", "150"); err != nil {
		return err
	}
	gatewayAddr, err := port("gateway", "8080")
	if err != nil {
		return err
	}
	os.Setenv("BLADE_TEST_GATEWAY_URL", "http://"+gatewayAddr)
	if acceptance {
		for service, envName := range map[string]string{"gateway-two": "BLADE_TEST_GATEWAY_SECOND_URL", "minio": "BLADE_TEST_MINIO_URL"} {
			containerPort := "8080"
			if service == "minio" {
				containerPort = "9000"
			}
			addr, err := port(service, containerPort)
			if err != nil {
				return err
			}
			os.Setenv(envName, "http://"+addr)
		}
	}
	file, err := os.Create(filepath.Join(runDir, "integration.jsonl"))
	if err != nil {
		return err
	}
	testName := "TestIntegration_(FiveServicesPostgreSQLRedis|AIPromptLifecycle)"
	if minimal {
		testName = "TestIntegration_(WithoutOptionalComponents|AIPromptLifecycle)"
	}
	if acceptance {
		testName = "TestIntegration_(FiveServicesPostgreSQLRedis|AIPromptLifecycle|Acceptance.*)"
	}
	cmd := exec.Command("go", "test", "./test", "-tags=integration", "-run=^"+testName+"$", "-count=1", "-timeout=5m", "-json")
	cmd.Dir = filepath.Join(root, "services", "gateway")
	cmd.Stdout, cmd.Stderr = file, file
	err = cmd.Run()
	_ = file.Close()
	if err != nil {
		return fmt.Errorf("integration tests failed; inspect %s: %w", filepath.Join(runDir, "integration.jsonl"), err)
	}
	if review {
		gatewayAddr, err = port("gateway", "8080")
		if err != nil {
			return err
		}
		os.Setenv("BLADE_TEST_GATEWAY_URL", "http://"+gatewayAddr)
		fmt.Fprintln(stdout, "Browser review Gateway:", os.Getenv("BLADE_TEST_GATEWAY_URL"))
		fmt.Fprintln(stdout, "Review deadline UTC:", time.Now().UTC().Add(reviewDuration).Format(time.RFC3339))
		fmt.Fprintln(stdout, "Create", filepath.Join(runDir, "review.done"), "to finish review and clean up.")
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		timeout := time.NewTimer(reviewDuration)
		defer timeout.Stop()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
	reviewLoop:
		for {
			select {
			case <-ctx.Done():
				break reviewLoop
			case <-timeout.C:
				break reviewLoop
			case <-tick.C:
				if _, err := os.Stat(filepath.Join(runDir, "review.done")); err == nil {
					break reviewLoop
				}
			}
		}
	}
	shutdownServices := append([]string{}, runtimeServices...)
	if acceptance {
		shutdownServices = append(shutdownServices, "gateway-two")
	}
	if err := composePhase("shutdown", append([]string{"stop", "-t", "20"}, shutdownServices...)...); err != nil {
		return err
	}
	for _, service := range shutdownServices {
		idCmd := exec.Command("docker", append(append([]string{}, composeArgs...), "ps", "-a", "-q", service)...)
		id, err := idCmd.Output()
		if err != nil {
			return err
		}
		state, err := exec.Command("docker", "inspect", "--format", "{{.State.ExitCode}}", strings.TrimSpace(string(id))).Output()
		if err != nil {
			return err
		}
		if strings.TrimSpace(string(state)) != "0" {
			return fmt.Errorf("%s failed graceful shutdown: exit %s", service, state)
		}
		fmt.Fprintln(stdout, "Graceful shutdown:", service, "exit=0")
	}
	fmt.Fprintln(stdout, "Six-service integration and graceful shutdown passed.")
	return nil
}

func publishIntegrationNacosConfigs(nacosAddr string, minimal bool, stdout io.Writer) error {
	host, portStr, err := net.SplitHostPort(strings.TrimSpace(nacosAddr))
	if err != nil {
		return fmt.Errorf("invalid nacos address %q: %w", nacosAddr, err)
	}
	portNum, err := strconv.ParseUint(portStr, 10, 64)
	if err != nil || portNum == 0 {
		return fmt.Errorf("invalid nacos port in %q", nacosAddr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 首次启动 Nacos 3.x 时初始化管理员口令，已初始化场景忽略非 2xx 响应。
	adminClient := &http.Client{Timeout: 5 * time.Second}
	initURL := fmt.Sprintf("http://%s/nacos/v3/auth/user/admin", net.JoinHostPort(host, portStr))
	form := url.Values{"password": {integrationNacosPass}}
	if req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, initURL, strings.NewReader(form.Encode())); reqErr == nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if res, doErr := adminClient.Do(req); doErr == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
			_ = res.Body.Close()
		}
	}

	ep := nacosv3.ServerEndpoint{
		Scheme:      "http",
		IPAddr:      host,
		Port:        portNum,
		ContextPath: "/nacos",
	}
	var sess *nacosv3.Session
	for attempt := 0; attempt < 5; attempt++ {
		sess, err = nacosv3.Connect(ctx, ep, integrationNacosUser, integrationNacosPass, nacosv3.ClientOptions{
			IsDev:   true,
			Timeout: 5 * time.Second,
		})
		if err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	if _, err := sess.EnsureNamespace(ctx, "dev", "dev", "go-blade integration test namespace"); err != nil {
		return err
	}
	if err := sess.PublishAdminConfig(ctx, "dev", "DEFAULT_GROUP", "blade-common-dev.yaml", nacosCommonConfig(minimal), "yaml", ""); err != nil {
		return fmt.Errorf("publish blade-common-dev.yaml: %w", err)
	}
	for _, svc := range runtimeServices {
		dataID := svc + "-api-dev.yaml"
		if err := sess.PublishAdminConfig(ctx, "dev", "DEFAULT_GROUP", dataID, nacosServiceConfig(svc), "yaml", ""); err != nil {
			return fmt.Errorf("publish %s: %w", dataID, err)
		}
	}
	fmt.Fprintln(stdout, "Published Nacos integration configs to namespace dev (RPCSecurityGroup=BLADE_RPC).")
	return nil
}

func nacosBootstrapConfig() string {
	return `Profile: dev
Nacos:
  ServerConfigs:
    - IPAddr: nacos
      Port: 8848
  ClientConfig:
    NamespaceID: dev
  Group: DEFAULT_GROUP
`
}

func nacosCommonConfig(minimal bool) string {
	return fmt.Sprintf(`Mode: test
RPCSecurityGroup: BLADE_RPC
Logging:
  Level: info
  Format: json
  AddSource: false
Telemetry:
  Disabled: true
Auth:
  AccessSecret: integration-secret-for-five-services
  AccessExpire: 3600
  RefreshExpire: 86400
  Issuer: blade
Redis:
  Enabled: %t
  Host: redis:6379
  Type: node
DB:
  Driver: postgres
  DSN: %s
MQ:
  Enabled: %t
  Driver: redis
OSS:
  Driver: memory
  BucketName: blade-test
`, !minimal, postgresDSN("blade_runtime:blade-local-runtime", "postgres:5432"), !minimal)
}

func nacosServiceConfig(service string) string {
	config := fmt.Sprintf(`Name: %s-api
Host: 0.0.0.0
Port: 8080
Timeout: 10000
MQ:
  ServiceName: test-%s
`, service, service)
	if service == "gateway" {
		config += `Auth:
  Whitelist:
    - /blade-auth/oauth/captcha
    - /blade-auth/oauth/token
    - /blade-auth/oauth/refresh-token
    - /ping
    - /health
    - /healthz/live
    - /healthz/ready
CommerceTenantID: "000000"
Upstreams:
  Auth:
    Timeout: 5000
    NonBlock: true
    MaxRetries: 2
  System:
    Timeout: 5000
    NonBlock: true
    MaxRetries: 2
  Desk:
    Enabled: true
    Timeout: 5000
    NonBlock: true
    MaxRetries: 2
  Resource:
    Enabled: true
    Timeout: 5000
    NonBlock: true
    MaxRetries: 2
  AI:
    Enabled: true
    Timeout: 5000
    NonBlock: true
    MaxRetries: 2
  Commerce:
    Enabled: false
  VPN:
    Enabled: false
`
		return config
	}
	config += `RpcServer:
  ListenOn: 0.0.0.0:9000
  Timeout: 10000
`
	switch service {
	case "system":
		config += `RuntimeSettings:
  Callers:
    - Caller: service-commerce
      Namespaces: [commerce, commerce-roster]
      TenantIDs: ["000000"]
    - Caller: service-vpn
      Namespaces: [vpn]
      TenantIDs: ["000000"]
    - Caller: service-auth
      Namespaces: [auth]
`

	case "auth", "desk", "ai":
		config += `Upstreams:
  System:
    Timeout: 5000
    NonBlock: true
`
	case "resource":
		config += `OSS:
  Driver: memory
  BucketName: blade-test
  AllowedEndpointHosts:
    - minio:9000
CryptoMasterKey: integration-resource-crypto-master-key
`
	}
	if service == "auth" {
		config += `Auth:
  ClientSecretKey: test-auth-client-secret-key-32b!
`
	}
	return config
}

func postgresDSN(credentials, address string) string {
	return "postgres://" + credentials + "@" + address + "/blade_test?sslmode=disable&TimeZone=UTC"
}

func runtimeConfig(service string, minimal bool) string {
	config := fmt.Sprintf("Name: test-%s\nHost: 0.0.0.0\nPort: 8080\nMode: test\nTimeout: 10000\nAuth:\n  AccessSecret: integration-secret-for-five-services\n  AccessExpire: 3600\n  RefreshExpire: 86400\n  Issuer: blade\nRedis:\n  Enabled: %t\n  Host: redis:6379\n  Type: node\nDB:\n  Driver: postgres\n  DSN: %s\nMQ:\n  Enabled: %t\n  Driver: redis\n  ServiceName: test-%s\nOSS:\n  Driver: memory\n  BucketName: blade-test\n", service, !minimal, postgresDSN("blade_runtime:blade-local-runtime", "postgres:5432"), !minimal, service)
	if service == "resource" {
		config += "  AllowedEndpointHosts:\n    - minio:9000\nCryptoMasterKey: integration-resource-crypto-master-key\n"
	}
	if service == "gateway" {
		config = strings.Replace(config, "Auth:\n", "Auth:\n  Whitelist:\n    - /blade-auth/oauth/captcha\n    - /blade-auth/oauth/token\n    - /blade-auth/oauth/refresh-token\n", 1)
		config += "Upstreams:\n  Auth:\n    Target: auth:9000\n  System:\n    Target: system:9000\n  Desk:\n    Target: desk:9000\n  Resource:\n    Target: resource:9000\n  AI:\n    Target: ai:9000\n"
	} else {
		config += "RpcServer:\n  ListenOn: 0.0.0.0:9000\n  Timeout: 10000\n"
	}
	if service == "ai" {
		config += "Upstreams:\n  System:\n    Target: system:9000\n"
	}
	return config
}
