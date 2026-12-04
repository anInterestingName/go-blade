# 客户端、邮箱登录和部门月报

邮箱认证已增加受控严格策略：启用 `AUTH_PASSWORD_EMAIL_REQUIRED` 后执行密码与邮箱码联合认证、首次补绑、两阶段改绑及审计恢复。下文邮箱免密码方式描述兼容策略；新策略的配置、真实验收与切换见[两种登录方式部署手册](two-method-login.md)及[Saber REQ-2026-021](../../Saber/doc/requirements/REQ-2026-021-two-method-login.md)。

更新：2026-11-11。对应工单32-A/B、49、38、39；工程实现与目标环境验收分别记录。未连接生产邮件、Hydra或jsreport，未发布服务。前端需求、设计与18项手工验收见[Saber REQ-2026-020](../../Saber/doc/requirements/REQ-2026-020-clients-email-reports.md)。

## 配置与发布

先应用`deploy/sql/migrations/000013_clients_and_email_login.up.sql`和`000014_report_catalog.up.sql`，再发布Auth、System、Desk、Gateway与Saber。使用工程既有迁移入口，保留迁移校验和，不修改已执行历史SQL。所有新ID通过snowflake生成，HTTP中使用字符串。默认不启用邮件或报表外部服务。

| 服务 | 配置/环境变量 | 含义 |
| --- | --- | --- |
| Auth、Desk | `UPSTREAM_SYSTEM_TARGET` | 实时身份、RBAC和受控数据集服务；本地YAML已给出默认System连接，容器使用服务地址 |
| Auth | `HYDRA_ADMIN_URL` | 私有Hydra Admin地址；仅Auth访问，不能暴露给浏览器 |
| Auth | `AUTH_CLIENT_SECRET_KEY` | 独立随机密钥，至少32字节；所有副本一致，妥善备份；存在未完成操作时不得更换 |
| Auth | `AUTH_CLIENT_SCOPES` | 逗号分隔的协议scope白名单；不授予Blade RBAC |
| Auth | `AUTH_CLIENT_REDIRECT_URIS` | 逗号分隔的完整回调白名单；区分路径、端口和query；拒绝通配符/fragment/userinfo；生产HTTPS，本地仅localhost/127.0.0.1允许HTTP |
| Auth | `EMAIL_LOGIN_ENABLED`、`EMAIL_HMAC_SECRET` | 显式启用邮箱登录与独立摘要密钥，至少32字节、跨副本一致 |
| Auth | `SMTP_HOST`、`SMTP_PORT`、`SMTP_USERNAME`、`SMTP_PASSWORD`、`SMTP_FROM` | 真实邮件服务，默认587，强制STARTTLS及证书验证；不支持明文SMTP或465隐式TLS |
| Gateway | `GATEWAY_TRUSTED_PROXY_CIDRS` | 逗号分隔的可信反向代理CIDR；缺省使用连接对端IP。仅在对端属于白名单时，从右向左剥离可信X-Forwarded-For代理链，忽略伪造的左侧前缀 |
| Desk | `REPORT_ENABLED`、`REPORT_URL`、`REPORT_USERNAME`、`REPORT_PASSWORD` | 显式启用私有jsreport适配；Basic凭据仅驻服务端；禁止通过重定向携带凭据 |
| Saber | `VITE_EMAIL_LOGIN_ENABLED=true` | 构建时开启邮箱登录/绑定入口；登录页同时查询后端开关，默认关闭 |

密钥经部署Secret或安全注入配置，不进入前端、Git、工单、日志或截图。Gateway使用TLS；外部引擎置于无业务数据库凭据、限制出网/资源的私有网络。已有候选探针使用Hydra v2.3.0和jsreport 4.15.0，见[既有样板证据](research/batch6-confirmed-decisions.md)；本轮仅通过替身/隔离数据库工程测试，实际引擎、Web授权交换、许可适用性和生产运维仍须目标环境确认。

## 客户端管理

Saber“系统管理 → 客户端管理”调用`/blade-auth/client/list|detail|operation`。Auth每次通过System.GetUser重新检查操作者、账号状态、租户和`client:view/create/edit/delete/rotate`。Gateway再做入口权限检查。管理对象只有本地注册映射，不导入或猜测Hydra已有客户端归属。

- `machine`只启用`client_credentials`；`web`启用`authorization_code`及选配`refresh_token`。两者均为`client_secret_basic`，不接受public SPA或implicit/password grant。
- tenant/record/client_id映射不可变，客户端类型创建后不可变。远端metadata再次检查租户和记录归属。
- 列表、详情和审计不返回secret；创建/轮换第一次完成时单独展示。派生凭据不落库；操作键、动作、请求摘要、无凭据恢复请求和操作者持久化。重放已完成请求不再返回secret；响应遗失时请执行一次新的轮换。
- 操作先落`pending`并取得30秒数据库租约，再调用10秒有界远端接口；故障落`failed`，原操作键回查/重试。相同操作键不能替换请求或操作者。原操作者撤权后不能继续；管理员需先恢复其必要权限，再由原操作者完成原操作，不得直接改表跳过状态。
- 轮换替换密钥后显式调用Hydra令牌撤销；删除先撤销再真实删除注册。没有伪造的disabled字段。opaque令牌依赖内省的撤销效果与离线JWT验签不同；离线JWT可能持续有效至过期，不能宣称删除/轮换立即清除所有现有会话。

## 邮箱身份与验证码

个人信息“登录邮箱”要求当前会话、当前密码重新认证和图形验证码，验证目标邮箱后才能建立绑定。绑定邮箱可与资料邮箱不同；资料邮箱、历史重复邮箱均不会自动升级为登录身份。每租户同一邮箱只绑定一名用户，每用户一个有效绑定；两个租户可以独立绑定同一地址。

验证码为安全随机6位、5分钟有效，仅保存HMAC摘要、随机nonce、用户、租户、用途、资料修订与错误次数；同一用途重发替换旧码。数据库事务原子单次消费，最多5次错误；绑定/改绑/解绑递增修订，资料邮箱改变或用户删除也递增修订，旧绑定和未用验证码即失效。历史失效绑定允许在再次验证后重新认领；不自动注册用户。登录签发既有双Token，复用刷新、吊销、冻结和锁定规则。

发送接口先消费图形验证码，再按可信IP（20/小时）、租户（500/小时）、邮箱（1/分钟）执行共享数据库频控。生产投递使用2个worker、64个缓冲任务的内存队列，公开接口不等待SMTP；`accepted`仅表示请求受理，不证明存在账号或已发送成功。未配置真实邮件服务统一返回不可用；投递失败/队列满会删除对应nonce的验证码并写无敏感信息的故障日志。进程退出前排空队列；崩溃时未投递任务可能丢失，用户可在限频窗口后重发。验证码和频控跨副本共享；图形验证码多副本需启用既有Redis存储，否则其本地回退需要路由到原实例。

## 报表目录与设计

独立`report.v1.ReportService`首期托管在Desk进程的`internal/report`，Gateway复用Desk连接调用，不读取System私有表。后续拆独立进程不改变契约。精确权限为`report:view/create/design/preview/delete`；菜单和按钮由迁移登记，仅给既有管理角色补种子，普通角色需明确授权。

目录保存租户、雪花ID、模板、修订和操作状态。引擎名称由tenant/id摘要生成，浏览器不能提交引擎URL、模板内部ID、SQL、脚本或原始data。保存先落`sync_pending`及原内容/操作键，远端同步后CAS推进修订；失败保留`sync_failed`并可回读恢复。删除使用`delete_pending/delete_failed/deleted`，远端已删而本地未提交时可同版本重试，不从失败响应直接移除前端记录。

设计使用Saber的受控HTML文本编辑器。只允许无属性的基础文本/表格标签、`title`、`month`以及单个`each rows`中的`deptName/totalUsers/newUsers/activeUsers`；无脚本、自由helper、网络资源或数据库配置。已有报表需要10分钟设计会话，绑定当前用户、租户、访问Token JTI、报表和版本，所有读写重新复核权限。会话仅通过认证POST传输，不进入URL，不把原生Studio或Admin API暴露给浏览器。Token刷新、过期、登出、撤权或换租户后需要重新打开；保存冲突保留输入供人工合并。

首个数据集由System按当前Tenant/DataScope查询最多5000名可见用户后聚合。月份按Asia/Shanghai自然月计算：月末前创建人数、本月新增人数、这些用户中的当前启用人数；不表示历史状态快照。引擎只收到部门名称与计数。预览使用目录的已提交内容快照，防止并发编辑改变标注版本；输出限制2MiB、10秒。Saber通过认证请求取得HTML，放入无权限sandbox iframe，附加限制资源/表单的CSP。首期不含PDF/XLSX、历史XML、网页单元格设计、调度或邮件订阅。

## 验证与恢复

统一Go检查、Proto再生成一致性、Saber类型检查和生产构建分别记录在[执行记录](../.scratch/frontend-microservices-integration/batch7-execution.md)。这些检查不证明真实Hydra换票、SMTP投递、共享jsreport多租户或浏览器流程已通过。

出现pending状态时先等待原30秒租约结束，再使用原操作键重试；失败响应不表示远端没有执行。不要在恢复过程中重配凭据派生密钥。回滚优先关闭可选开关和入口，保留新表、绑定修订与墓碑，避免降级恢复历史邮箱身份或遗失远端注册/模板映射。
