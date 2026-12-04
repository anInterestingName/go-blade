# 资源管理与公告实时通知（Batch 5）

2026-11-09。46/45/47工程已实现；正式目标环境验收待执行。37交付[报表引擎研究](research/report-engine-selection.md)，38/39仍待选型和环境决定。

## 资源归属与升级

先演练并应用000011_batch5_resource_management.up.sql，再更新Resource/Gateway和Saber。迁移新增附件storage_config_id、storage_fingerprint及OSS active_tenant唯一约束，补资源管理导航和attach:list。只授予默认管理员新增导航；普通角色由管理员明确分配所需action，不自动扩权。

新上传附件持久化原配置ID及无密钥的位置摘要。启用切换只影响新上传，旧附件读取、签名和删除仍使用原位置；查不到或位置不符就报错，不回退到当前启用存储。配置每次从DB读取，Provider按配置内容摘要复用，其他副本不依赖本地启用状态缓存失效。

被引用的驱动、端点、桶、区域和目录不能原地修改，请新建配置后切换。启用中或有未删除附件引用的配置不能删。凭据可轮换，更新秘密密钥为空或******表示保留，其他值替换；新增不能用掩码；RPC和HTTP查询都只返回掩码。memory用于单进程开发/测试，重启不保留对象，有附件时禁止用更换密钥重建内存实例。默认部署存储的位置变更也会阻止旧文件访问，须先保留历史位置或明确迁移，不可直接改目录后当作迁移完成。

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

工程日志见.scratch/frontend-microservices-integration/batch5-execution.md。2026-11-10 的 [Batch 6](../.scratch/frontend-microservices-integration/batch6-execution.md) 已在隔离 MySQL、真实 MinIO、独立 Desk、Redis Streams 和两个 Gateway 中验证原存储读取/物理删除、同名哨兵保留、未绑定保护及一次绑定、密钥保留与故障重试、启用唯一约束、广播及租户隔离。审计/异常日志对无法结构化脱敏的请求正文只保留省略标识，避免 CSV 密码列落日志。

Saber REQ-2026-018 的12项完整手工用例仍未执行；上述后端子步骤通过不代表整项通过。真实浏览器 Console/Network、主题/视口、Token恢复/退出/切租户、慢消费者及MySQL并发切换仍须按文档执行。

生产发布、外部账号接入和旧业务库迁移均未执行。回退应保留新增归属数据，禁止退回忽略对象失败或按当前配置删除历史文件的实现。
