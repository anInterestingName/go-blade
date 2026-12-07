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

// Main 是 Nacos 配置补发 CLI 的主入口。
func Main() {
	bootstrapPath := flag.String("f", "", "服务 Nacos 引导配置路径")
	sourcePath := flag.String("source", "", "待发布 YAML 路径，文件名必须与 DataID 一致")
	checkOnly := flag.Bool("check", false, "只校验远端配置，不写入")
	preserve := flag.Bool("preserve-existing", false, "仅初始化缺失配置，保留已发布的配置")
	flag.Parse()
	if err := runPublisher(context.Background(), *bootstrapPath, *sourcePath, *checkOnly, *preserve); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runPublisher(ctx context.Context, bootstrapPath, sourcePath string, checkOnly, preserve bool) error {
	if bootstrapPath == "" || sourcePath == "" {
		return errors.New("必须通过 -f 和 -source 指定引导文件及配置源文件")
	}
	if checkOnly && preserve {
		return errors.New("-check 与 -preserve-existing 不能同时使用")
	}
	nc, err := pkgconfig.ReadNacosBootstrap(bootstrapPath)
	if err != nil {
		return err
	}
	nc, err = resolvePublishConfig(nc, sourcePath)
	if err != nil {
		return err
	}
	content, err := os.ReadFile(sourcePath)
	if err != nil {
		return errors.New("读取配置源文件失败")
	}
	if err := validateConfigYAML(string(content)); err != nil {
		return err
	}
	if !checkOnly {
		if err := ensureTargetNamespace(ctx, nc); err != nil {
			return err
		}
	}
	client, err := pkgconfig.CreateNacosClient(nc)
	if err != nil {
		return errors.New("连接 Nacos 配置中心失败，请检查地址和认证设置")
	}
	defer client.CloseClient()
	created, err := publishMissingConfig(ctx, client, nc, string(content), checkOnly, preserve)
	if err != nil {
		return err
	}
	action := "配置一致，无需发布"
	if created {
		action = "配置已发布并回读校验通过"
	} else if preserve {
		action = "保留已发布配置"
	}
	fmt.Printf("%s：profile=%s namespace=%s group=%s dataId=%s\n", action, nc.EffectiveProfile(), nc.ClientConfig.NamespaceID, nc.Group, nc.DataID)
	return nil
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
