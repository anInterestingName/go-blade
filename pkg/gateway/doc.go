// Package gateway 提供基于 Protobuf 契约描述符的声明式网关运行时内核。
//
// 该包封装了统一的四段式 HTTP-to-gRPC 请求处理管道：
//  1. 治理前置层（no-store 响应头、审计载荷省略、请求体大小限制、幂等键治理、认证与精确 RBAC 校验、租户一致性校验）；
//  2. 基于 protoreflect.MessageDescriptor 的严格输入解码（JSON_STRICT、JSON、QUERY、ID_LIST、路径参数绑定、审计元数据提取与 BeforeInvoke 前置钩子）；
//  3. 强类型下游 gRPC 调用（空客户端 503 守卫、超时控制、不可重试禁用与出站策略 503 收敛）；
//  4. 响应编码与脱敏（PROTO_JSON 蛇形/驼峰与字段别名输出、write_only 泄露拦截、mask 脱敏、VO_ADAPTER 适配及统一响应信封包装）。
//
// 本包严禁依赖任何 services/ 业务子包，所有网关运行时基础设施能力均通过 RuntimeAdapters 注入。
package gateway
