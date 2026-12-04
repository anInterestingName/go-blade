# go-blade 的 Nacos 注册发现与 gRPC 寻址

当前开发 Compose 使用 Nacos Server `v3.2.2`，公共模块声明 Nacos Go SDK `v2.3.5` 和 gRPC-Go `v1.67.3`。本文依据当前工作区和上游文档、源码核对行为，尚未运行现场服务或集成测试。 [开发 Compose](../../deploy/docker-compose/nacos-postgresql-dev.yml) · [公共模块依赖](../../pkg/go.mod)

## 官方能力和项目适配

| 环节 | 当前实现 | 上游依据 |
| --- | --- | --- |
| 注册与注销 | `NacosRegistry` 创建官方 Naming 客户端，调用 `RegisterInstance` 和 `DeregisterInstance`。项目启动层负责服务名、可达地址和停机时机，注册参数使用 `Ephemeral: true`。 | 这些方法和临时实例参数均出现在 Nacos 3.2 Go SDK 文档示例中。临时实例由 Nacos 按 SDK 连接管理，SDK 重连后重做注册和订阅。 [项目注册封装](../../pkg/discovery/nacos.go#L50) · [项目启动与注销编排](../../pkg/serviceboot/boot.go#L51) · [Nacos Go SDK 用法](https://nacos.io/en/docs/v3.2/manual/user/go-sdk/usage/) · [Nacos 实例生命周期](https://nacos.io/en/docs/v3.2/manual/user/naming/instance-lifecycle/) |
| 查询与订阅 | 项目用官方 `SelectInstances(HealthyOnly: true)` 初始化，通过官方 `Subscribe` 获取后续实例变化。 | Nacos 3.2 支持通过 SDK 查询和监听，并建议有推送订阅需求时使用官方 SDK。 [项目查找和订阅](../../pkg/discovery/resolver.go#L39) · [Nacos 订阅文档](https://www.nacos.io/docs/v3.2/manual/user/naming/subscription-and-ops/) |
| gRPC 寻址 | `pkg/discovery` 注册项目自己的 `nacos` scheme，因此 `nacos:///service-system` 能将 Nacos 返回的实例地址交给 gRPC 的 `ClientConn.UpdateState`。 | gRPC 官方支持这个自定义 Resolver 扩展点。查阅的 Nacos Go SDK 使用文档与 gRPC 内置寻址说明未将 `nacos:///service-system` 列为内置目标。该写法的具体语义由 go-blade 定义。 [项目 Resolver](../../pkg/discovery/resolver.go#L19) · [gRPC 自定义解析](https://grpc.io/docs/guides/custom-name-resolution/) |
| 业务 RPC 负载均衡 | 项目为 gRPC 客户端配置 `round_robin`。当前 Resolver 将 `Weight > 0` 用作实例筛选，正权重的大小未传给 gRPC。 | gRPC `round_robin` 在可用连接间轮询。Nacos SDK 的单实例加权选择另有 `SelectOneHealthyInstance`，项目这条链路使用的是返回多实例的 `SelectInstances`。 [项目客户端配置](../../pkg/rpc/rpc.go#L343) · [实例筛选](../../pkg/discovery/resolver.go#L120) · [gRPC 负载均衡](https://grpc.io/docs/guides/custom-load-balancing/) · [Nacos SDK 源码](https://github.com/nacos-group/nacos-sdk-go/blob/v2.3.5/clients/naming_client/naming_client.go#L239-L315) |

go-zero 项目还维护 `zero-contrib/zrpc/registry/nacos`，提供可参考的注册和解析插件。它的文档将 Nacos 地址放在 `nacos://host:port/service` 中。go-blade 从进程的引导配置创建共享 Naming 客户端，目标里只写服务名。两者的配置约定不同，替换前需要核对命名空间、分组、凭据和客户端版本。 [go-zero 插件用法](https://github.com/zeromicro/zero-contrib/blob/main/zrpc/registry/nacos/README.md) · [项目装配](../../pkg/serviceboot/boot.go#L21)

## 已确认的取消订阅偏差

`Build()` 给 `Subscribe` 传入带闭包的 `*vo.SubscribeParam`，`Close()` 则新建另一份参数，省略回调字段。当前 SDK 在两次调用中都取 `&param.SubscribeCallback`，移除回调时匹配该字段的地址以及选择器。由此可确认当前 `Close()` 无法移除原回调。只要这条回调仍在 SDK 的订阅表中，`Unsubscribe` 就会跳过对应的底层取消订阅。重复创建和关闭连接时，旧回调可能继续收到更新。 [项目订阅](../../pkg/discovery/resolver.go#L58) · [项目取消订阅](../../pkg/discovery/resolver.go#L97) · [SDK 订阅与退订](https://github.com/nacos-group/nacos-sdk-go/blob/v2.3.5/clients/naming_client/naming_client.go#L317-L337) · [SDK 回调匹配](https://github.com/nacos-group/nacos-sdk-go/blob/v2.3.5/clients/naming_client/naming_cache/subscribe_callback.go#L53-L66)

## 在现有 Compose 上收敛

保留 Nacos 作为统一配置中心和注册中心，继续使用官方 Naming 客户端和一层 gRPC Resolver。优先修正 Resolver 的生命周期，保存原始 `*vo.SubscribeParam` 并用同一指针取消订阅。用两个连接订阅同一个服务，关闭其中一个后确认留下的连接继续收到更新，关闭最后一个后确认原回调已移除。再通过现有真实 Nacos 集成测试覆盖实例替换，并验证 Nacos 重连和最后一个健康实例下线后的寻址行为。 [现有实例替换集成测试](../../pkg/serviceboot/nacos_integration_test.go#L25) · [Nacos 重连行为](https://nacos.io/en/docs/v3.2/manual/user/naming/instance-lifecycle/)
