# Commerce D 批次网关、权限与审计交接

> 本文为 D 批次历史记录。现行开关、权限和调用方式见[商城 RPC 说明](commerce-rpc.md)。

日期：2026-11-18。范围：[11工单](../../.scratch/commerce-points/issues/11-gateway-rbac-and-audit.md)。承接[C批次](commerce-points-c.md)，本批完成HTTP及可信后台授权；页面12–17、部署18和正式验收19仍待实施。商城默认关闭。

## 已实现

- [35条HTTP映射](../../api/proto/commerce/v1/http-contract.json)全部注册，复用泛型桥接、统一Response、显式DTO/VO和IPage分页；ID复用snowflake.ID编码，积分及修订保留字符串。核对包含cursor/page_size。写请求拒绝未知、大小写别名、重复、null字段及尾随JSON；买家GET拒绝buyer_id/account_id/status等不允许字段，查询参数不得重复。
- System新增内部ResolveBusinessAccess，仅接受经证书链核验、URI为`spiffe://go-blade/commerce`的调用方及唯一明确身份Metadata。当前租户/账号/角色/action/菜单状态在同一REPEATABLE READ只读事务核验；角色范围按既有规则合并部门与本人。数据库当前管理员身份可授权，Metadata角色名不能授权。不提供该内部RPC的HTTP映射。
- Commerce生产运行装配BusinessPolicy，后台逐次取精确action和范围，失败关闭。积分目标验证只用于asset:adjust，不要求资产人员具有通用用户管理权限；新账户按目标当前部门授权，存量账户仍按开户部门快照授权。本人路径仍按真实用户确定归属。
- 新增000022菜单种子：6个菜单、14个精确按钮，仅为默认管理租户的指定administrator角色增加关系，不授予普通user资产/Resource权限。Gateway在用户信息和菜单响应中保留冒号action，同时显式追加14个对应下划线按钮；不修改Saber现有权限转换器。

## 请求号与敏感材料

兑换、调账、冲正和导入使用body.request_id或Idempotency-Key；两者同时提供必须一致，格式为16–64位ASCII字母、数字、下划线或连字符。四条路径绕过通用HTTP十秒短锁，仍由Commerce成功请求表永久回放，参数冲突返回48211。其他路径沿用既有防重复提交。CORS允许Idempotency-Key。

全部Commerce响应（包括失败）设置Cache-Control: no-store。导入仅接受JSON contents数组，4MiB正文上限；文件内容转换为数组由后续库存页面负责。无直接CSV HTTP上传接口。商城审计及错误采集在读取正文之前启用通用PayloadOmitted策略；省略正文、查询串和原始异常。审计保留租户、真实actor、路径/操作、对象ID、确认号、结果码、耗时和trace，敏感取货GET也采集安全元数据。通用JSON脱敏另覆盖contents/card_content/csv/preview_digest/download_url。采集器不缓存响应材料。

Gateway主入口禁用go-zero自带Log中间件，防止其在慢请求、错误或Verbose模式复制正文/响应；保留本工程Trace、Metrics及安全审计。其他宿主嵌入RegisterHandlers时同样不得开启会采集正文的外围日志。下载签名和通用附件旁路保护沿用C批Resource能力；本批不新增通用签名白名单或发布专用Resource内部RPC。积分账本独立落库，MQ关闭不影响资产变动依据。

## 配置与发布

默认`services/gateway/etc/gateway.yaml`保持CommerceEnabled=false、CommerceTenantID为空。启用须提供同一经营租户、Commerce目标和必填mTLS凭据；缺失配置拒绝启动，不回退明文。配置片段中的路径为部署挂载位置，不含密钥：

```yaml
CommerceEnabled: false # 完成18部署与页面交接后再显式开放
CommerceTenantID: "<经营租户>"
Upstreams:
  Commerce:
    Target: commerce:9006
    Timeout: 15000
    NonBlock: true
    MaxRetries: 0
  CommerceTLS:
    CAFile: /run/certs/ca.pem
    CertFile: /run/certs/gateway.pem
    KeyFile: /run/certs/gateway.key
    ServerName: commerce.internal
```

Commerce RPC截止时间15秒，HTTP路由总超时20秒，覆盖前置实时授权及8秒事务；上下游部署可进一步缩短，但过短会产生已提交而响应超时，必须保留原确认号重试。System监听的TLS切换会影响全部调用方，仍由18统一部署；本批未切换现有服务或Nacos配置。

000022只新增菜单/授权种子，无新增列、枚举或历史业务回填。先发布迁移再部署新增System契约、Commerce和Gateway，最后在页面与部署验证完成后启用。已执行000001–000021保持原校验和；失败可重复执行000022，只补缺失记录、不覆盖自定义菜单。若占用固定ID或action，应停止并审查归属，不删除历史配置。应用账号不执行迁移。回退关闭入口、摘流后回滚代码/配置，保留菜单和全部业务事实，不删除账本、订单或密钥。

全量初始化使用01_schema.sql＋02_seed_data.sql。本批真实MySQL检查发现全量种子原有两条自表UPDATE触发1093，改为带GROUP BY的物化派生表保留相同存在性判断；不改历史迁移。菜单快照与增量两条路径一致，重复种子不扩权。

## 工程证据与剩余范围

[结构化结果](../../.scratch/commerce-points/evidence/batch-d-check.json)登记实际命令、日志和限制。工程验证覆盖35路由的登录/买家/匹配权限/其他租户/依赖故障、严格字段、空上游、错误安全转换、按钮映射、OpenAPI双向覆盖、真实System/Commerce双mTLS、直接RPC拒绝、提交响应丢失后的HTTP同号回放、本人重复取卡、其他买家拒绝、目标调岗与历史部门快照、后台范围排除及审计无正文。真实MySQL使用本任务独立容器及随机库，验证1–21升级到22、重复执行、完整快照与种子，以及真实兑换链路；不连接现有业务库。

E批次从12–17承接现有HTTP字段和按钮映射；不能以菜单种子存在推断Saber页面已完成。18仍负责真实部署、配置、完整回归和交接，19由用户进行正式页面验收。现有Resource仅持久本地私有托管，C批的远端桶及内存拒绝边界保持。没有为真实用户发积分，没有启用商城，也没有执行正式页面业务验收。
