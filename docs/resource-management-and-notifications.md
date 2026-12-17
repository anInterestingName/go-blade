# 资源管理与公告实时通知（Batch 5）

2026-11-09。46/45/47工程已实现；正式目标环境验收待执行。37交付[报表引擎研究](research/report-engine-selection.md)，38/39仍待选型和环境决定。

## 资源归属与升级

先演练并应用000011_batch5_resource_management.up.sql，再更新Resource/Gateway和Saber。迁移新增附件storage_config_id、storage_fingerprint及OSS active_tenant唯一约束，补资源管理导航和attach:list。只授予默认管理员新增导航；普通角色由管理员明确分配所需action，不自动扩权。

新上传附件持久化原配置ID及无密钥的位置摘要。启用切换只影响新上传，旧附件读取、签名和删除仍使用原位置；查不到或位置不符就报错，不回退到当前启用存储。配置每次从DB读取，Provider按配置内容摘要复用，其他副本不依赖本地启用状态缓存失效。

被引用的驱动、端点、桶与区域不能原地修改，请新建配置后切换。启用中或有未删除附件引用的配置不能删。凭据可轮换，更新秘密密钥为空或******表示保留，其他值替换；新增不能用掩码；RPC和HTTP查询都只返回掩码。自 `REQ-2026-058` 起生产存储统一收敛为 `s3`/`minio` 单轨（`local`/`memory` 驱动已退出生产代码，单测改用 `pkg/oss/osstest` 离线 Mock S3）。默认部署存储可留空由租户在后台 `/resource/oss` 启用配置；若配置了默认 S3/MinIO，其位置变更也会阻止旧文件访问，须先保留历史位置或明确迁移。

升级前的记录没有可信的原存储字段，迁移保留unbound状态，禁止猜测。先保留全部历史配置和上传证据，再在附件页“核对归属”输入原配置ID（0表示原部署默认）。该操作同时需要oss:add及attach:delete，只允许未绑定记录；服务验证对象存在和大小后一次性绑定。同名同大小不证明来源，管理员仍须核对历史证据。尚有unbound记录时，保护可能相关的配置，禁止提前删除或改位置。若旧配置已丢失，需要从安全备份恢复，不能绑定到当前桶掩盖缺失。

## 删除响应及权限

附件列表新增attach:list；删除需attach:delete。OSS列表/维护/删除分别为oss:list、oss:add、oss:delete；启用复用oss:add。短期下载先校验当前租户元数据，再用原Provider签名；不会把访问Token放URL。

附件删除先处理对象，成功后再软删元数据。HTTP data现在包含affected和results，各ID返回deleted、already_deleted、not_found、object_failed、metadata_failed或storage_unavailable。部分失败时统一响应仍表示批处理已完成，调用方必须检查逐项结果。对象失败保留元数据；对象已删但SQL失败时可幂等重试。整批失败前端保留选择；部分成功后刷新并留下失败明细。删除会使引用该文件的公告图片或头像不可读取，确认仅允许处理指定专用数据。

## 公告流

Saber随主布局启动通知流，公告页可关闭和手动重试。使用统一Axios的fetch adapter，以Blade-Auth和Blade-Tenant-Id Header认证；统一Token刷新、会话代际和登出机制保持有效。

客户端处理分块UTF-8、CR/LF、多行data、256KiB帧限制和256项消息ID去重；同一公告再次保存使用新的MQ消息ID。45秒无字节中止，最多六次退避重连（约1/2/4/8/16/30秒加抖动），之后暂停等待重试；Token更新、切身份/租户、退出及卸载取消旧流。connected或resync提示用户刷新列表，正在编辑的公告不被覆盖；不承诺断线消息重放。

服务端每15秒心跳、32项队列溢出断开；流在JWT到期或最多5分钟后重连鉴权。当前go-zero 1.7的零超时会继承全局值，流路由显式设6分钟，并据此扩展HTTP服务器写期限；底层包装器支持时尽力设置10秒单次写截止，不能将其视为完整网关链的保证。反向代理须支持不缓冲SSE。Gateway配置sseEnabled=false（需重启并重连）或MQ关闭时返回统一JSON503，前端停止自动重试并保留列表功能。VITE_APP_NOTICE_SSE=false使前端初始关闭；前端开关也能立即取消连接。

跨进程实时通知必须配置真实Redis Streams或Kafka广播。Memory Broker只有本地测试/开发语义，不能证明独立Desk/Gateway和多副本互通；目前工程测试覆盖共享内存Broker、真实gRPC和HTTP协议/生命周期，真实跨进程链路仍需手工验收。

## 验证与验收

2026-11-10 Batch 6 阶段已在隔离 MySQL、真实 MinIO、独立 Desk、Redis Streams 和两个 Gateway 中验证原存储读取/物理删除、同名哨兵保留、未绑定保护及一次绑定、密钥保留与故障重试、启用唯一约束、广播及租户隔离（Batch 5/Batch 6 过程日志留存于本地归档目录）。审计/异常日志对无法结构化脱敏的请求正文只保留省略标识，避免 CSV 密码列落日志。

Saber REQ-2026-018 的12项完整手工用例仍未执行；上述后端子步骤通过不代表整项通过。真实浏览器 Console/Network、主题/视口、Token恢复/退出/切租户、慢消费者及MySQL并发切换仍须按文档执行。

生产发布、外部账号接入和旧业务库迁移均未执行。回退应保留新增归属数据，禁止退回忽略对象失败或按当前配置删除历史文件的实现。

---

## 预签名直传、下载分流与文件记录管理（`REQ-2026-057`）

### 1. 迁移 `000038` 与权限号段

- 部署前先执行 `000038_resource_presign_and_attach_crud.up.sql`（严格保持 0 外键、0 业务 `CHECK`、0 触发器、0 生成列），再更新 `service-resource`、`service-gateway` 与 `Saber` 前端：
  - `blade_oss` 增补 `public_endpoint`、`use_path_style`（默认 `1` Path-Style）与 `max_file_size`（`0` 表示默认 `100 MiB`，允许 `[1 MiB, 500 MiB]`）；
  - `blade_attach` 增补 `remark` 与部分索引 `idx_attach_tenant_status_id (tenant_id, status, id DESC) WHERE is_deleted = 0`；
  - 新建 `blade_attach_upload_session` 及部分索引 `ux_attach_upload_session_key`、`idx_attach_upload_session_pending`；
  - `blade_menu` 新增 `1123598815738681520`（`attach:add`）与 `1123598815738681521`（`attach:edit`）挂于 `1123598815738675378`，条件将 `1123598815738675332`（`attach:delete`）收敛至同一父节点，且 `blade_role_menu` 仅向默认管理员角色幂等补授；`000038.down.sql` 回滚时条件将 `1123598815738675332` 还原至 `parent_id = 1123598815738675200, sort = 9`。

### 2. S3/MinIO 单轨预签名直传闭环与并发安全

1. **通道能力探测与直传初始化**：
   - `GET /blade-resource/oss/endpoint/upload-channel`（`AUTHENTICATED`）读取当前租户有效 S3/MinIO 配置，仅返回 `mode`（固定 `presigned_put`）、`storage_driver`（`s3`/`minio`）、`oss_code` 与 `max_file_size`，严禁返回密钥、内网端点或桶名；未启用有效 S3/MinIO 配置时明确返回前置错误提示，不再回退代理上传；
   - **直传初始化（`POST /blade-resource/oss/endpoint/direct-upload/init`）**：
     - 校验当前租户已启用支持 `oss.DirectPresigner` 的 `s3`/`minio` 配置且文件大小不超过配置上限（默认 `100 MiB`，封顶 `500 MiB`）后写入 `blade_attach_upload_session`（`status=1 pending`，默认 15 分钟过期，绑定 `create_user`、`storage_config_id` 与 `storage_fingerprint`），签发包含 `content-length;host` 的 SigV4 `PUT` 预签名链接（优先使用 `public_endpoint`，回退内网 `endpoint`），返回 `mode="presigned_put"`；
     - 历史代理接口 `POST /blade-resource/oss/endpoint/put-file`、`GET /blade-resource/attach/content`、`POST /blade-commerce/product/cover/upload` 与 `GET /blade-commerce/shop/cover` 已在 `REQ-2026-058` 中彻底下线（网关返回 `404`）。
2. **浏览器直传与中止（`AbortDirectUpload`）**：
   - 前端对 `presigned_put` 使用独立原生 `XMLHttpRequest` 直接 `PUT` 到 `upload_url`（不经全局 Axios，不携带 `Blade-Auth`/`Blade-Tenant-Id`/`Accept-Language`，透传 `required_headers` 时跳过浏览器禁止头 `content-length` 与 `host`）；
   - 用户取消时调用 `POST /blade-resource/oss/endpoint/direct-upload/abort`：**先在短事务内加 `FOR UPDATE` 校验归属与 `status == 1` 并原子更新 `status: 1 -> 3`（`RowsAffected == 1`）**，仅在事务提交成功后才在事务外尽力删除远端对象（404 视为已清理），彻底避免与 `CompleteDirectUpload` 并发丢文件。
3. **直传确认与并发锁序（`POST /blade-resource/oss/endpoint/direct-upload/complete`）**：
   - 严格校验 `tenant_id` 与 `create_user == 当前登录用户 ID`（不匹配返回 `48501`）；对已 `completed` 会话重复调用幂等返回对应 `AttachInfo`；事务外预检若 `!session.ExpiresAt.After(now)` 则原子 CAS `status: 1 -> 4`，仅当 `RowsAffected == 1` 时补偿清理远端对象并返回 `48502`（`RowsAffected == 0` 绝不删对象并复查最新状态）；
   - **事务外**按原绑定 `Provider` 执行 `StatObject` 核验对象存在（`48504`）与实际字节数匹配（不符立即补偿删对象并返回 `48505`），再调用 `ReadObjectHead(512B)`（S3 使用 `Range: bytes=0-511`）结合 `oss.ResolveSafeContentType` 核验文件头魔数（非法立即补偿删对象并返回 `48506`）；
   - **短事务内**先对 `blade_oss` 加 `FOR SHARE` 核验 `storage_fingerprint` 未漂移（漂移返回 `48509`），再对 `blade_attach_upload_session` 加 `FOR UPDATE` 二次复核 `!locked.ExpiresAt.After(txNow)`（若过期则提交 `status=4` 且绝不插入 `blade_attach`，事务外清理对象并返回 `48502`），确认未过期后 CAS 更新 `status: 1 -> 2` 并插入 `blade_attach`。
4. **过期会话清理器（`UploadSessionCleaner`）**：
   - 由 `lifecycle.Manager` 托管周期执行（默认每 5 分钟、分布式锁互斥、单批上限 50 条、默认 `30s` 安全宽限期 `gracePeriod`），扫描 `expires_at < now - grace` 的 `pending` 会话；
   - **先执行原子 CAS `status: 1 -> 4`**，仅当 `RowsAffected == 1` 时才在事务外解析原 `Provider` 尽力删除远端残留对象（404 视为已清理，瞬态失败记 `Warn` 由桶生命周期兜底）。

### 3. 纯直链下载、封面 512B 校验与 `commerce_private` S3 托管（含 `REQ-2026-058`）

- **预签名直链下载与安全响应头**：
  - `GET /blade-resource/oss/endpoint/presigned-url` 支持 `attach_id`（优先）或 `objectKey` 与 `disposition`（`attachment` / `inline`），拦截已停用（`48507`）、`unbound` 与 `commerce_private`（`48508`）记录，固定返回 `direct=true` 与 `storage_driver`（`s3`/`minio`）；
  - 强制签入安全 `response-content-type`（非安全白名单收敛为 `application/octet-stream`）；`disposition="attachment"` 签入基于最新展示名的 RFC 5987 `response-content-disposition`，`disposition="inline"` 仅对安全白名单（`image/png`、`image/jpeg`、`image/gif`、`image/webp`、`application/pdf`）放行 `inline`，其余类型一律强制降级为 `attachment`；前端图片/头像渲染与文件下载均直连对象存储，不经网关代理与 Axios Blob 读入内存。
- **商品封面零全量拉取校验与商城 `FILE` 私有资料 S3 托管**：
  - `ValidateCommerceCover` 事务外执行 `StatObject` + `ReadObjectHead(512B)` 核验 PNG/JPEG/WebP 魔数、≤ 2 MiB 体积与 WebP 20B RIFF 总长（0 次全量 GET），事务内 `FOR UPDATE` + 5s `StatObject` 防 TOCTOU 冻结为 `public_cover`；
  - `RegisterCommerceAsset` 与 `SignCommerceAsset` 彻底解除本地磁盘与独立下载签名密钥依赖：事务外 `StatObject(Size+ETag)` + `ReadObjectHead(512B)` 计算确定性 `s3-object-v1` SHA-256 指纹写入 `content_sha256`，事务内 `FOR UPDATE` 复核 Size 与 ETag 后冻结 `commerce_private`；买家下载时纯本地签发 60 秒 S3/MinIO `attachment` 预签名直链（无 20 MiB 上限）。
- **附件详情、汇总、改名、启停与配置更新**：
  - `GET /blade-resource/attach/summary`（`attach:list`）单条 SQL 聚合返回 `all`、`enabled`、`disabled`、`unbound` 计数（排除 `commerce_private`）；
  - `GET /blade-resource/attach/detail`（`attach:list`）、`POST /blade-resource/attach/update`（`attach:edit`）、`POST /blade-resource/attach/status`（`attach:edit`）均隔离 `commerce_private`（`48508`）；`UpdateAttach` 仅修改经过安全文件名与白名单扩展名校验的 `original_name`、`extension` 与 `remark`，禁止跨类型更改既有附件扩展名，底层 `name`（多租户对象 Key）永不改写；
  - `SaveOssConfig` 编辑已有配置时若省略 `use_path_style`，保留原数据库中的 `use_path_style` 值（新增未传默认 `1`）。
- **`storageFingerprint` 稳定性**：
  - `storageFingerprint` 仅基于 `driver + endpoint + bucket + region`（保留第 5 位空串兼容存量 S3/MinIO 附件）计算，不纳入 `public_endpoint`、`use_path_style` 或 `max_file_size`；修改外网域名或直传上限不会导致存量附件指纹失配。

### 4. 对象存储 CORS 与桶生命周期运维建议

- **CORS 放行**：启用浏览器预签名直传的 S3/MinIO 存储桶必须配置 CORS 规则：允许站点来源（`AllowedOrigins`），放行 `PUT`、`GET`、`HEAD` 方法，允许业务请求所需的非禁止头（如 `Content-Type`），并按需暴露 `ETag`、`Content-Length`、`Content-Disposition` 响应头。
- **PublicEndpoint 与 Path-Style**：内网 `endpoint` 供 `service-resource` 服务端执行 `StatObject`/`ReadObjectHead`/`DeleteObject`（受 `httputil.SafeDialContext` 防 SSRF 保护）；`public_endpoint` 仅允许合法 `http`/`https` 根地址（禁止凭据、Query 与 Fragment，非法返回 `48510`）用于浏览器预签名签发；MinIO 等保持 `use_path_style=1`，阿里云 OSS / AWS S3 虚拟主机风格配置为 `use_path_style=0`。
- **桶生命周期兜底**：除应用层 `UploadSessionCleaner` 与 `AbortDirectUpload` 清理未确认对象外，建议在对象存储侧为未完成分片/临时前缀配置兜底生命周期规则，同时避免误删已落库业务前缀。

