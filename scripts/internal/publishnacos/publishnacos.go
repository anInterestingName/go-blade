// Package publishnacos 将仓库中的服务配置补发到引导文件指定的 Nacos 命名空间。
package publishnacos

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/nacosv3"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"gopkg.in/yaml.v3"
)

type configPublisher interface {
	GetConfig(vo.ConfigParam) (string, error)
	PublishConfig(vo.ConfigParam) (bool, error)
}

type closableConfigPublisher interface {
	configPublisher
	CloseClient()
}

type clientFactory func(pkgconfig.NacosConfig) (closableConfigPublisher, error)

type publishOptions struct {
	bootstrapPath string
	sourcePath    string
	dirPath       string
	env           string
	service       string
	checkOnly     bool
	preserve      bool
}

// Main 是 Nacos 配置补发 CLI 的主入口。
func Main() {
	opts, err := parsePublishOptions(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := runPublisherWithOptions(context.Background(), opts, defaultClientFactory); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func defaultClientFactory(nc pkgconfig.NacosConfig) (closableConfigPublisher, error) {
	return pkgconfig.CreateNacosClient(nc)
}

func parsePublishOptions(args []string) (publishOptions, error) {
	var opts publishOptions
	fs := flag.NewFlagSet("publish-nacos", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&opts.bootstrapPath, "f", "", "服务 Nacos 引导配置路径")
	fs.StringVar(&opts.sourcePath, "source", "", "待发布 YAML 路径，文件名必须与 DataID 一致")
	fs.StringVar(&opts.dirPath, "dir", "", "Nacos 模板根目录路径（包含 base/ 与 overlays/<env>/）")
	fs.StringVar(&opts.env, "env", "", "模板环境名称（仅 -dir 模式允许：dev、compose、prod）")
	fs.StringVar(&opts.service, "service", "", "可选逻辑服务名（仅 -dir 模式允许，指定时同时发布公共层与目标服务）")
	fs.BoolVar(&opts.checkOnly, "check", false, "只校验远端配置，不写入")
	fs.BoolVar(&opts.preserve, "preserve-existing", false, "仅初始化缺失配置，保留已发布的配置")
	if err := fs.Parse(args); err != nil {
		return publishOptions{}, err
	}
	if fs.NArg() > 0 {
		return publishOptions{}, fmt.Errorf("存在未识别的位置参数: %s", strings.Join(fs.Args(), " "))
	}
	if err := validatePublishOptions(opts); err != nil {
		return publishOptions{}, err
	}
	return opts, nil
}

func validatePublishOptions(opts publishOptions) error {
	if strings.TrimSpace(opts.bootstrapPath) == "" {
		return errors.New("必须通过 -f 指定引导配置文件")
	}
	hasSource := strings.TrimSpace(opts.sourcePath) != ""
	hasDir := strings.TrimSpace(opts.dirPath) != ""
	if hasSource == hasDir {
		return errors.New("-source 与 -dir 必须且只能指定一个")
	}
	if opts.checkOnly && opts.preserve {
		return errors.New("-check 与 -preserve-existing 不能同时使用")
	}
	if hasSource {
		if strings.TrimSpace(opts.env) != "" || strings.TrimSpace(opts.service) != "" {
			return errors.New("-env 与 -service 仅允许在 -dir 模式下使用")
		}
		return nil
	}
	if strings.TrimSpace(opts.env) == "" {
		return errors.New("-dir 模式必须通过 -env 指定目标环境（dev、compose 或 prod）")
	}
	if _, err := pkgconfig.ExpectedProfileForEnv(opts.env); err != nil {
		return err
	}
	if svc := strings.TrimSpace(opts.service); svc != "" && !pkgconfig.IsValidServiceName(svc) {
		return fmt.Errorf("无效的逻辑服务名 %q", opts.service)
	}
	return nil
}

func runPublisher(ctx context.Context, bootstrapPath, sourcePath string, checkOnly, preserve bool) error {
	opts := publishOptions{
		bootstrapPath: bootstrapPath,
		sourcePath:    sourcePath,
		checkOnly:     checkOnly,
		preserve:      preserve,
	}
	if err := validatePublishOptions(opts); err != nil {
		return err
	}
	return runPublisherWithOptions(ctx, opts, defaultClientFactory)
}

func runPublisherWithOptions(ctx context.Context, opts publishOptions, factory clientFactory) error {
	if err := validatePublishOptions(opts); err != nil {
		return err
	}
	if strings.TrimSpace(opts.dirPath) != "" {
		return runBatchPublisher(ctx, opts, factory)
	}
	return runSinglePublisher(ctx, opts, factory)
}

func runSinglePublisher(ctx context.Context, opts publishOptions, factory clientFactory) error {
	nc, err := pkgconfig.ReadNacosBootstrap(opts.bootstrapPath)
	if err != nil {
		return err
	}
	nc, err = resolvePublishConfig(nc, opts.sourcePath)
	if err != nil {
		return err
	}
	content, err := os.ReadFile(opts.sourcePath)
	if err != nil {
		return errors.New("读取配置源文件失败")
	}
	if err := validateConfigYAML(string(content)); err != nil {
		return err
	}
	if err := validateZeroSecrets(nc.DataID, nc.Group, string(content)); err != nil {
		return err
	}
	if !opts.checkOnly {
		if err := ensureTargetNamespace(ctx, nc); err != nil {
			return err
		}
	}
	client, err := factory(nc)
	if err != nil {
		return errors.New("连接 Nacos 配置中心失败，请检查地址和认证设置")
	}
	defer client.CloseClient()
	created, err := publishMissingConfig(ctx, client, nc, string(content), opts.checkOnly, opts.preserve)
	if err != nil {
		return err
	}
	printPublishResult(nc, created, opts.preserve)
	return nil
}

func runBatchPublisher(ctx context.Context, opts publishOptions, factory clientFactory) error {
	nc, items, err := prepareBatchPublish(opts)
	if err != nil {
		return err
	}
	if !opts.checkOnly {
		if err := ensureTargetNamespace(ctx, nc); err != nil {
			return err
		}
	}
	client, err := factory(nc)
	if err != nil {
		return errors.New("连接 Nacos 配置中心失败，请检查地址和认证设置")
	}
	defer client.CloseClient()
	return publishRenderedConfigs(ctx, client, nc, items, opts.checkOnly, opts.preserve)
}

func prepareBatchPublish(opts publishOptions) (pkgconfig.NacosConfig, []pkgconfig.RenderedNacosConfig, error) {
	nc, err := pkgconfig.ReadNacosBootstrap(opts.bootstrapPath)
	if err != nil {
		return pkgconfig.NacosConfig{}, nil, err
	}
	if nc.DataID != "" {
		return pkgconfig.NacosConfig{}, nil, errors.New("-dir 批量模式不接受绑定单个服务 DataID 的引导文件")
	}
	expectedProfile, err := pkgconfig.ExpectedProfileForEnv(opts.env)
	if err != nil {
		return pkgconfig.NacosConfig{}, nil, err
	}
	actualProfile := nc.EffectiveProfile()
	if actualProfile != expectedProfile {
		return pkgconfig.NacosConfig{}, nil, fmt.Errorf(
			"引导文件 profile=%q 与目标环境 -env %q（要求 profile=%q）不一致",
			actualProfile, strings.ToLower(strings.TrimSpace(opts.env)), expectedProfile,
		)
	}
	items, err := pkgconfig.RenderNacosTemplates(opts.dirPath, opts.env, actualProfile)
	if err != nil {
		return pkgconfig.NacosConfig{}, nil, err
	}
	if targetService := strings.TrimSpace(opts.service); targetService != "" {
		filtered := make([]pkgconfig.RenderedNacosConfig, 0, 3)
		foundService := false
		for _, item := range items {
			if item.Service == "" {
				filtered = append(filtered, item)
				continue
			}
			if item.Service == targetService {
				filtered = append(filtered, item)
				foundService = true
			}
		}
		if !foundService {
			return pkgconfig.NacosConfig{}, nil, fmt.Errorf("环境 %q 中未找到服务 %q 的 Nacos 配置模板", opts.env, targetService)
		}
		items = filtered
	}
	// 发布前统一执行零密钥检查，仅输出 DataID、Group 与键路径，不回显任何配置值。
	for _, item := range items {
		if err := validateZeroSecrets(item.DataID, nc.Group, item.Content); err != nil {
			return pkgconfig.NacosConfig{}, nil, err
		}
	}
	return nc, items, nil
}

// validateZeroSecrets 统一执行 Nacos 零密钥门禁，仅输出 DataID、Group 与敏感键路径，严禁回显配置值。
func validateZeroSecrets(dataID, group, content string) error {
	forbidden, err := pkgconfig.FindForbiddenNacosSecretKeys(content)
	if err != nil {
		return fmt.Errorf("配置 %s 零密钥检查失败: %w", dataID, err)
	}
	if len(forbidden) > 0 {
		return fmt.Errorf(
			"配置 %s 包含禁止写入 Nacos %s 的非空敏感键: %s",
			dataID, group, strings.Join(forbidden, ", "),
		)
	}
	return nil
}

func publishRenderedConfigs(ctx context.Context, client configPublisher, nc pkgconfig.NacosConfig, items []pkgconfig.RenderedNacosConfig, checkOnly, preserve bool) error {
	if checkOnly {
		var checkErrs []error
		for _, item := range items {
			itemNC := nc
			itemNC.DataID = item.DataID
			itemNC.SharedConfigs = item.SharedConfigs
			if err := checkRenderedConfig(ctx, client, itemNC, item.Content); err != nil {
				checkErrs = append(checkErrs, err)
				continue
			}
			printPublishResult(itemNC, false, false)
		}
		if len(checkErrs) > 0 {
			return errors.Join(checkErrs...)
		}
		return nil
	}
	for _, item := range items {
		itemNC := nc
		itemNC.DataID = item.DataID
		itemNC.SharedConfigs = item.SharedConfigs
		created, err := publishMissingConfig(ctx, client, itemNC, item.Content, false, preserve)
		if err != nil {
			return err
		}
		printPublishResult(itemNC, created, preserve)
	}
	return nil
}

func checkRenderedConfig(ctx context.Context, client configPublisher, nc pkgconfig.NacosConfig, content string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateConfigYAML(content); err != nil {
		return err
	}
	existing, err := client.GetConfig(vo.ConfigParam{DataId: nc.DataID, Group: nc.Group})
	if err != nil {
		return fmt.Errorf("读取远端配置 %s 失败", nc.DataID)
	}
	if strings.TrimSpace(existing) == "" {
		return fmt.Errorf("远端配置 %s 不存在（namespace=%s group=%s）", nc.DataID, nc.ClientConfig.NamespaceID, nc.Group)
	}
	if normalizedConfig(existing) != normalizedConfig(content) {
		return fmt.Errorf("远端配置 %s 已存在且内容不同（namespace=%s group=%s）", nc.DataID, nc.ClientConfig.NamespaceID, nc.Group)
	}
	return nil
}

func printPublishResult(nc pkgconfig.NacosConfig, created, preserve bool) {
	action := "配置一致，无需发布"
	if created {
		action = "配置已发布并回读校验通过"
	} else if preserve {
		action = "保留已发布配置"
	}
	fmt.Printf("%s：profile=%s namespace=%s group=%s dataId=%s\n", action, nc.EffectiveProfile(), nc.ClientConfig.NamespaceID, nc.Group, nc.DataID)
}

func ensureTargetNamespace(ctx context.Context, nc pkgconfig.NacosConfig) error {
	ns := strings.TrimSpace(nc.ClientConfig.NamespaceID)
	if ns == "" || ns == "public" {
		return nil
	}
	timeout := 5 * time.Second
	if nc.ClientConfig.TimeoutMs > 0 {
		timeout = time.Duration(nc.ClientConfig.TimeoutMs) * time.Millisecond
	}
	var lastErr error
	for _, server := range nc.ServerConfigs {
		if err := ctx.Err(); err != nil {
			return err
		}
		ep := nacosv3.ServerEndpoint{
			Scheme:      server.Scheme,
			IPAddr:      server.IPAddr,
			Port:        server.Port,
			ContextPath: server.ContextPath,
		}
		sess, err := nacosv3.Connect(ctx, ep, nc.ClientConfig.Username, nc.ClientConfig.Password, nacosv3.ClientOptions{
			IsDev:   nc.IsDevProfile(),
			Timeout: timeout,
		})
		if err != nil {
			lastErr = err
			continue
		}
		if _, err := sess.EnsureNamespace(ctx, ns, ns, "go-blade "+nc.EffectiveProfile()+" environment"); err != nil {
			lastErr = err
			continue
		}
		return nil
	}
	if lastErr != nil {
		return fmt.Errorf("确保 Nacos 命名空间 %s 存在失败: %w", ns, lastErr)
	}
	return nil
}

func resolvePublishConfig(nc pkgconfig.NacosConfig, sourcePath string) (pkgconfig.NacosConfig, error) {
	dataID := filepath.Base(sourcePath)
	if nc.DataID != "" {
		if dataID != nc.DataID {
			return pkgconfig.NacosConfig{}, errors.New("源文件名必须与引导配置中的 Nacos.DataID 一致")
		}
		return nc, nil
	}
	profile := nc.EffectiveProfile()
	sharedProfileID := pkgconfig.SharedProfileDataID(profile)
	nc.DataID = dataID
	switch {
	case dataID == pkgconfig.SharedServiceDataID, dataID == sharedProfileID:
		nc.SharedConfigs = nil
		return nc, nil
	default:
		suffix := "-api-" + profile + ".yaml"
		if !strings.HasSuffix(dataID, suffix) {
			return pkgconfig.NacosConfig{}, fmt.Errorf("源文件名必须为 %s、%s 或 <服务名>-api-%s.yaml", pkgconfig.SharedServiceDataID, sharedProfileID, profile)
		}
		service := strings.TrimSuffix(dataID, suffix)
		if !pkgconfig.IsValidServiceName(service) {
			return pkgconfig.NacosConfig{}, fmt.Errorf("源文件名 %q 包含无效的逻辑服务名", dataID)
		}
		nc.SharedConfigs = []string{sharedProfileID}
		return nc, nil
	}
}

func publishMissingConfig(ctx context.Context, client configPublisher, nc pkgconfig.NacosConfig, content string, checkOnly, preserve bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := validateConfigYAML(content); err != nil {
		return false, err
	}
	for _, id := range nc.SharedConfigs {
		shared, err := client.GetConfig(vo.ConfigParam{DataId: id, Group: nc.Group})
		if err != nil {
			return false, fmt.Errorf("读取共享配置 %s 失败", id)
		}
		if err := validateConfigYAML(shared); err != nil {
			return false, fmt.Errorf("共享配置 %s 缺失或格式无效，请先配置共享依赖", id)
		}
	}
	param := vo.ConfigParam{DataId: nc.DataID, Group: nc.Group}
	existing, err := client.GetConfig(param)
	if err != nil {
		return false, fmt.Errorf("读取远端配置 %s 失败", nc.DataID)
	}
	if strings.TrimSpace(existing) != "" {
		if preserve {
			if err := validateConfigYAML(existing); err != nil {
				return false, fmt.Errorf("远端配置 %s 格式无效，请在 Nacos 中核对", nc.DataID)
			}
			return false, nil
		}
		if normalizedConfig(existing) != normalizedConfig(content) {
			return false, fmt.Errorf("远端配置 %s 已存在且内容不同，拒绝覆盖；请在 Nacos 中审阅差异", nc.DataID)
		}
		return false, nil
	}
	if checkOnly {
		return false, fmt.Errorf("远端配置 %s 不存在（namespace=%s group=%s）", nc.DataID, nc.ClientConfig.NamespaceID, nc.Group)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	param.Content, param.Type = content, "yaml"
	ok, err := client.PublishConfig(param)
	if err != nil || !ok {
		return false, fmt.Errorf("发布配置 %s 失败", nc.DataID)
	}
	if err := verifyPublishedConfig(ctx, client, nc, content); err != nil {
		return false, err
	}
	return true, nil
}

func verifyPublishedConfig(ctx context.Context, client configPublisher, nc pkgconfig.NacosConfig, content string) error {
	verifyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		actual, err := client.GetConfig(vo.ConfigParam{DataId: nc.DataID, Group: nc.Group})
		if err == nil && normalizedConfig(actual) == normalizedConfig(content) {
			return nil
		}
		if err == nil && strings.TrimSpace(actual) != "" {
			return fmt.Errorf("配置 %s 发布后的回读内容不一致，请检查 Nacos", nc.DataID)
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-verifyCtx.Done():
			timer.Stop()
			return fmt.Errorf("配置 %s 发布后的回读校验超时，请检查 Nacos", nc.DataID)
		case <-timer.C:
		}
	}
}

func validateConfigYAML(content string) error {
	var document map[string]any
	if strings.TrimSpace(content) == "" || yaml.Unmarshal([]byte(content), &document) != nil || len(document) == 0 {
		return errors.New("配置必须为非空 YAML 对象")
	}
	return nil
}

func normalizedConfig(content string) string {
	return strings.TrimSpace(strings.ReplaceAll(content, "\r\n", "\n"))
}
