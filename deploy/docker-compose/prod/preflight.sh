#!/usr/bin/env bash
# =============================================================================
# StarAtlas / go-blade Linux 生产上线前只读预检脚本
# 用法：
#   bash ./preflight.sh [--root /opt/staratlas] [--role all|infra|app|edge]
#                       [--infra-env PATH] [--app-env PATH]
#                       [--with-vpn] [--check-nacos] [--nacos-url URL]
# 说明：仅执行只读检查与 Compose 配置渲染校验，不修改配置、不启动或重启任何容器，
#       且所有日志输出均不回显任何明文密钥。
# =============================================================================

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STARATLAS_ROOT="${STARATLAS_ROOT:-/opt/staratlas}"
ROLE="all"
INFRA_ENV=""
APP_ENV=""
WITH_VPN=0
CHECK_NACOS=0
NACOS_URL="http://127.0.0.1:18880"

PASS_COUNT=0
WARN_COUNT=0
FAIL_COUNT=0

log_pass() {
    PASS_COUNT=$((PASS_COUNT + 1))
    printf '[PASS] %s\n' "$1"
}

log_warn() {
    WARN_COUNT=$((WARN_COUNT + 1))
    printf '[WARN] %s\n' "$1"
}

log_fail() {
    FAIL_COUNT=$((FAIL_COUNT + 1))
    printf '[FAIL] %s\n' "$1"
}

usage() {
    cat <<'EOF'
用法: bash ./preflight.sh [选项]

选项:
  --root <dir>         宿主机标准部署根目录（默认 $STARATLAS_ROOT 或 /opt/staratlas）
  --role <role>        检查角色：all | infra | app | edge（默认 all）
  --infra-env <path>   基础设施环境文件路径（默认 <root>/env/infra.env）
  --app-env <path>     应用环境文件路径（默认 <root>/env/app.env）
  --with-vpn           包含可选 VPN 模块与 service-vpn 证书/密钥环检查
  --check-nacos        在线探测 Nacos v3 登录及 prod 命名空间基础配置就绪情况
  --nacos-url <url>    Nacos 控制台访问基址（默认 http://127.0.0.1:18880）
  -h, --help           显示此帮助信息
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --root)
            STARATLAS_ROOT="${2:?--root 需要目录参数}"
            shift 2
            ;;
        --role)
            ROLE="${2:?--role 需要角色参数}"
            shift 2
            ;;
        --infra-env)
            INFRA_ENV="${2:?--infra-env 需要路径参数}"
            shift 2
            ;;
        --app-env)
            APP_ENV="${2:?--app-env 需要路径参数}"
            shift 2
            ;;
        --with-vpn)
            WITH_VPN=1
            shift
            ;;
        --check-nacos)
            CHECK_NACOS=1
            shift
            ;;
        --nacos-url)
            NACOS_URL="${2:?--nacos-url 需要 URL 参数}"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            printf '未知参数: %s\n' "$1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

case "$ROLE" in
    all|infra|app|edge) ;;
    *)
        printf '不支持的 --role 值 %q（仅支持 all|infra|app|edge）\n' "$ROLE" >&2
        exit 2
        ;;
esac

INFRA_ENV="${INFRA_ENV:-${STARATLAS_ROOT}/env/infra.env}"
APP_ENV="${APP_ENV:-${STARATLAS_ROOT}/env/app.env}"

# 只读安全解析 KEY=VALUE，严禁对不可信/外部 env 文件执行 source 或 eval。
declare -A ENV_MAP=()
parse_env_file() {
    local file="$1"
    ENV_MAP=()
    local raw_line line key val
    while IFS= read -r raw_line || [[ -n "$raw_line" ]]; do
        line="${raw_line%$'\r'}"
        line="${line#"${line%%[![:space:]]*}"}"
        [[ -z "$line" || "$line" == \#* ]] && continue
        [[ "$line" == export[[:space:]]* ]] && line="${line#export[[:space:]]}"
        [[ "$line" != *=* ]] && continue
        key="${line%%=*}"
        key="${key%"${key##*[![:space:]]}"}"
        val="${line#*=}"
        val="${val#"${val%%[![:space:]]*}"}"
        val="${val%"${val##*[![:space:]]}"}"
        if [[ ${#val} -ge 2 ]]; then
            if [[ "${val:0:1}" == '"' && "${val: -1}" == '"' ]]; then
                val="${val:1:${#val}-2}"
            elif [[ "${val:0:1}" == "'" && "${val: -1}" == "'" ]]; then
                val="${val:1:${#val}-2}"
            fi
        fi
        ENV_MAP["$key"]="$val"
    done < "$file"
}

check_file_perm_strict() {
    local path="$1"
    local expected_max="$2"
    if ! command -v stat >/dev/null 2>&1; then
        return 0
    fi
    local mode
    mode="$(stat -c '%a' "$path" 2>/dev/null || true)"
    [[ -z "$mode" ]] && return 0
    if (( 8#$mode > 8#$expected_max )); then
        log_warn "$path 当前权限为 $mode，建议收敛为 <= $expected_max（chmod $expected_max $path）"
    else
        log_pass "$path 权限为 $mode（符合最小权限基线）"
    fi
}

require_nonempty_var() {
    local file_label="$1"
    local var_name="$2"
    local min_len="${3:-1}"
    local val="${ENV_MAP[$var_name]:-}"
    if [[ -z "$val" ]]; then
        log_fail "$file_label 缺少必填变量 $var_name"
        return 1
    fi
    if [[ "$val" == *"<替换"* || "$val" == *"changeme"* || "$val" == *"example"* ]]; then
        log_fail "$file_label 变量 $var_name 仍包含未替换的占位符"
        return 1
    fi
    if (( ${#val} < min_len )); then
        log_fail "$file_label 变量 $var_name 长度不足（当前 ${#val}，要求 >= ${min_len}）"
        return 1
    fi
    log_pass "$file_label 已配置 $var_name（长度 >= ${min_len}）"
    return 0
}

verify_cert_pair() {
    local label="$1"
    local cert="$2"
    local key="$3"
    local ca_file="${4:-}"
    local expected_san="${5:-}"

    if [[ ! -r "$cert" || ! -s "$cert" ]]; then
        log_fail "$label 证书文件缺失或为空：$cert"
        return 1
    fi
    if [[ ! -r "$key" || ! -s "$key" ]]; then
        log_fail "$label 私钥文件缺失或为空：$key"
        return 1
    fi

    if ! openssl x509 -in "$cert" -noout >/dev/null 2>&1; then
        log_fail "$label 证书格式无效：$cert"
        return 1
    fi
    if ! openssl x509 -in "$cert" -noout -checkend 604800 >/dev/null 2>&1; then
        log_fail "$label 证书已过期或将于 7 天内过期：$cert"
        return 1
    fi

    local cert_pub key_pub
    cert_pub="$(openssl x509 -in "$cert" -noout -pubkey 2>/dev/null || true)"
    key_pub="$(openssl pkey -in "$key" -pubout 2>/dev/null || true)"
    if [[ -z "$cert_pub" || -z "$key_pub" || "$cert_pub" != "$key_pub" ]]; then
        log_fail "$label 证书与私钥公钥不匹配（$cert / $key）"
        return 1
    fi

    if [[ -n "$ca_file" ]]; then
        if ! openssl verify -CAfile "$ca_file" "$cert" >/dev/null 2>&1; then
            log_fail "$label 证书未通过 CA 链校验（CA: $ca_file）"
            return 1
        fi
    fi

    if [[ -n "$expected_san" ]]; then
        local san_out
        san_out="$(openssl x509 -in "$cert" -noout -ext subjectAltName 2>/dev/null || true)"
        if [[ "$san_out" != *"$expected_san"* ]]; then
            log_fail "$label 证书 SAN 缺少 $expected_san：$cert"
            return 1
        fi
    fi

    log_pass "$label 证书与私钥校验通过（有效期 > 7 天、公私钥匹配${expected_san:+、含 SAN $expected_san}）"
    return 0
}

check_host_prereqs() {
    printf '\n=== 1. 宿主机工具与目录结构检查 ===\n'

    if command -v docker >/dev/null 2>&1; then
        log_pass "已安装 docker: $(docker --version 2>/dev/null | head -n1)"
    else
        log_fail "未找到 docker 命令"
    fi

    if docker compose version >/dev/null 2>&1; then
        log_pass "已安装 docker compose 插件: $(docker compose version 2>/dev/null | head -n1)"
    else
        log_fail "docker compose 插件不可用"
    fi

    if command -v openssl >/dev/null 2>&1; then
        log_pass "已安装 openssl: $(openssl version 2>/dev/null | head -n1)"
    else
        log_fail "未找到 openssl 命令（无法校验证书链与 SAN）"
    fi

    if command -v timedatectl >/dev/null 2>&1; then
        if timedatectl status 2>/dev/null | grep -qiE 'System clock synchronized:[[:space:]]*yes|NTP synchronized:[[:space:]]*yes'; then
            log_pass "宿主机系统时钟已同步（NTP）"
        else
            log_warn "未检测到宿主机 NTP 时钟同步确认（多实例与 JWT 鉴权依赖准确 UTC 时间）"
        fi
    fi

    local dir
    for dir in "$STARATLAS_ROOT" "$STARATLAS_ROOT/env" "$STARATLAS_ROOT/secrets"; do
        if [[ -d "$dir" ]]; then
            log_pass "标准目录存在：$dir"
        else
            log_fail "缺少标准部署目录：$dir"
        fi
    done

    if [[ -d "$STARATLAS_ROOT/secrets" ]]; then
        check_file_perm_strict "$STARATLAS_ROOT/secrets" "700"
    fi
    if [[ -d "$STARATLAS_ROOT/env" ]]; then
        check_file_perm_strict "$STARATLAS_ROOT/env" "700"
    fi

    if command -v df >/dev/null 2>&1 && [[ -d "$STARATLAS_ROOT" ]]; then
        local avail_kb
        avail_kb="$(df -Pk "$STARATLAS_ROOT" 2>/dev/null | awk 'NR==2 {print $4}')"
        if [[ -n "$avail_kb" && "$avail_kb" =~ ^[0-9]+$ ]]; then
            if (( avail_kb < 2097152 )); then
                log_warn "$STARATLAS_ROOT 所在分区剩余空间不足 2GiB（当前 $((avail_kb / 1024)) MiB）"
            else
                log_pass "$STARATLAS_ROOT 所在分区可用空间充足（$((avail_kb / 1024)) MiB）"
            fi
        fi
    fi
}

INFRA_NETWORK_NAME=""
INFRA_DB_USER=""
INFRA_DB_PASSWORD=""
INFRA_REDIS_PASSWORD=""
APP_NETWORK_NAME=""
APP_DB_USER=""
APP_DB_PASSWORD=""
APP_NACOS_USERNAME=""
APP_NACOS_PASSWORD=""

warn_db_password_url_chars() {
    local file_label="$1"
    local override_var="$2"
    local pw="${ENV_MAP[BLADE_DB_PASSWORD]:-}"
    local dsn_override="${ENV_MAP[$override_var]:-}"
    if [[ -n "$pw" && -z "$dsn_override" ]]; then
        if [[ "$pw" =~ [@:/\?#%+\&] ]]; then
            log_warn "$file_label 中的 BLADE_DB_PASSWORD 含 URL 保留字符且未覆盖 $override_var，建议改用 openssl rand -hex 24 生成或显式设置 URL 编码后的 $override_var"
        fi
    fi
}

check_infra_stack() {
    printf '\n=== 2. 基础设施栈（infra.env 与基础 PKI）检查 ===\n'

    if [[ ! -r "$INFRA_ENV" ]]; then
        log_fail "基础设施环境文件不存在或不可读：$INFRA_ENV"
        return 1
    fi
    check_file_perm_strict "$INFRA_ENV" "600"
    parse_env_file "$INFRA_ENV"

    INFRA_NETWORK_NAME="${ENV_MAP[BLADE_NETWORK_NAME]:-}"
    INFRA_DB_USER="${ENV_MAP[BLADE_DB_USER]:-postgres}"
    INFRA_DB_PASSWORD="${ENV_MAP[BLADE_DB_PASSWORD]:-}"
    INFRA_REDIS_PASSWORD="${ENV_MAP[BLADE_REDIS_PASSWORD]:-}"

    require_nonempty_var "infra.env" "BLADE_NETWORK_NAME" 1
    require_nonempty_var "infra.env" "BLADE_NETWORK_SUBNET" 7
    require_nonempty_var "infra.env" "BLADE_DB_PASSWORD" 12
    warn_db_password_url_chars "infra.env" "BLADE_HYDRA_DB_DSN"
    require_nonempty_var "infra.env" "BLADE_REDIS_PASSWORD" 12
    require_nonempty_var "infra.env" "BLADE_NACOS_IDENTITY_KEY" 4
    require_nonempty_var "infra.env" "BLADE_NACOS_IDENTITY_VALUE" 16
    require_nonempty_var "infra.env" "BLADE_NACOS_AUTH_TOKEN" 32
    require_nonempty_var "infra.env" "BLADE_HYDRA_SYSTEM_SECRET" 16
    require_nonempty_var "infra.env" "BLADE_RPC_PKI_DIR" 1

    local pki_dir="${ENV_MAP[BLADE_RPC_PKI_DIR]:-${STARATLAS_ROOT}/secrets/pki}"
    if [[ ! -r "$pki_dir/ca.pem" ]]; then
        log_fail "缺少内网 RPC CA 根证书：$pki_dir/ca.pem"
    elif command -v openssl >/dev/null 2>&1; then
        verify_cert_pair "infra nacos-tls" "$pki_dir/nacos-tls.pem" "$pki_dir/nacos-tls-key.pem" "$pki_dir/ca.pem" ""
        verify_cert_pair "infra hydra-rpc" "$pki_dir/hydra-rpc.pem" "$pki_dir/hydra-rpc-key.pem" "$pki_dir/ca.pem" ""
    fi

    if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
        if docker compose --env-file "$INFRA_ENV" -f "$SCRIPT_DIR/docker-compose.infra.yml" config -q >/dev/null 2>&1; then
            log_pass "docker-compose.infra.yml 配置渲染与变量校验通过"
        else
            log_fail "docker-compose.infra.yml 变量或语法校验失败"
        fi
    fi
}

check_app_stack() {
    printf '\n=== 3. 应用栈（app.env、业务密钥、非敏感开关边界、服务 PKI 与密钥环）检查 ===\n'

    if [[ ! -r "$APP_ENV" ]]; then
        log_fail "应用环境文件不存在或不可读：$APP_ENV"
        return 1
    fi
    check_file_perm_strict "$APP_ENV" "600"
    parse_env_file "$APP_ENV"

    APP_NETWORK_NAME="${ENV_MAP[BLADE_NETWORK_NAME]:-}"
    APP_DB_USER="${ENV_MAP[BLADE_DB_USER]:-postgres}"
    APP_DB_PASSWORD="${ENV_MAP[BLADE_DB_PASSWORD]:-}"
    APP_NACOS_USERNAME="${ENV_MAP[NACOS_USERNAME]:-}"
    APP_NACOS_PASSWORD="${ENV_MAP[NACOS_PASSWORD]:-}"

    require_nonempty_var "app.env" "BLADE_NETWORK_NAME" 1
    require_nonempty_var "app.env" "BLADE_IMAGE_REGISTRY" 3
    require_nonempty_var "app.env" "BLADE_IMAGE_TAG" 1
    require_nonempty_var "app.env" "SABER_IMAGE_REGISTRY" 3
    require_nonempty_var "app.env" "SABER_IMAGE_TAG" 1
    require_nonempty_var "app.env" "BLADE_RPC_PKI_DIR" 1
    require_nonempty_var "app.env" "NACOS_USERNAME" 1
    require_nonempty_var "app.env" "NACOS_PASSWORD" 8
    require_nonempty_var "app.env" "BLADE_COMMERCE_KEYRING_DIR" 1
    require_nonempty_var "app.env" "BLADE_DB_PASSWORD" 12
    warn_db_password_url_chars "app.env" "BLADE_MIGRATION_DSN"
    warn_db_password_url_chars "app.env" "BLADE_DB_DSN"
    require_nonempty_var "app.env" "BLADE_RPC_BOOTSTRAP_SEED" 32
    require_nonempty_var "app.env" "JWT_ACCESS_SECRET" 32
    require_nonempty_var "app.env" "BLADE_CSRF_SECRET" 32
    require_nonempty_var "app.env" "AUTH_CLIENT_SECRET_KEY" 32
    require_nonempty_var "app.env" "BLADE_CRYPTO_MASTER_KEY" 32

    local app_redis_pass="${ENV_MAP[REDIS_PASS]:-}"
    if [[ -n "$app_redis_pass" && -n "$INFRA_REDIS_PASSWORD" ]]; then
        if [[ "$app_redis_pass" == "$INFRA_REDIS_PASSWORD" ]]; then
            log_pass "infra.env 的 BLADE_REDIS_PASSWORD 与 app.env 的 REDIS_PASS 一致"
        else
            log_fail "infra.env 的 BLADE_REDIS_PASSWORD 与 app.env 的 REDIS_PASS 不一致（请确认两端使用同一 Redis 口令）"
        fi
    fi

    local email_hmac_secret="${ENV_MAP[EMAIL_HMAC_SECRET]:-}"
    if [[ -n "$email_hmac_secret" ]]; then
        require_nonempty_var "app.env" "EMAIL_HMAC_SECRET" 32
    fi

    local tag
    for tag in BLADE_IMAGE_TAG SABER_IMAGE_TAG; do
        if [[ "${ENV_MAP[$tag]:-}" == "latest" ]]; then
            log_fail "app.env 中 $tag 严禁使用 latest 标签"
        fi
    done

    local forbidden forbidden_found=0
    for forbidden in REDIS_ENABLED REDIS_HOST BLADE_ADMIN_EMAIL BLADE_ADMIN_PASSWORD; do
        if [[ -n "${ENV_MAP[$forbidden]:-}" ]]; then
            log_fail "app.env 违反非敏感拓扑开关与一次性凭据边界原则：检测到禁止持久化变量 $forbidden"
            forbidden_found=1
        fi
    done
    if [[ "$forbidden_found" -eq 0 ]]; then
        log_pass "app.env 已通过非敏感开关与一次性凭据清洁边界检查"
    fi

    if [[ -n "$INFRA_NETWORK_NAME" && -n "$APP_NETWORK_NAME" ]]; then
        if [[ "$INFRA_NETWORK_NAME" == "$APP_NETWORK_NAME" ]]; then
            log_pass "infra.env 与 app.env 的 BLADE_NETWORK_NAME 一致（$APP_NETWORK_NAME）"
        else
            log_fail "infra.env（$INFRA_NETWORK_NAME）与 app.env（$APP_NETWORK_NAME）的 BLADE_NETWORK_NAME 不一致"
        fi
    fi

    if [[ -n "$INFRA_DB_USER" && -n "$APP_DB_USER" ]]; then
        if [[ "$INFRA_DB_USER" == "$APP_DB_USER" ]]; then
            log_pass "infra.env 与 app.env 的 BLADE_DB_USER 一致（$APP_DB_USER）"
        else
            log_fail "infra.env（$INFRA_DB_USER）与 app.env（$APP_DB_USER）的 BLADE_DB_USER 不一致"
        fi
    fi

    if [[ -n "$INFRA_DB_PASSWORD" && -n "$APP_DB_PASSWORD" ]]; then
        if [[ "$INFRA_DB_PASSWORD" == "$APP_DB_PASSWORD" ]]; then
            log_pass "infra.env 与 app.env 的 BLADE_DB_PASSWORD 一致"
        else
            log_fail "infra.env 与 app.env 的 BLADE_DB_PASSWORD 不一致（请确认两端使用同一数据库口令）"
        fi
    fi

    local pki_dir="${ENV_MAP[BLADE_RPC_PKI_DIR]:-${STARATLAS_ROOT}/secrets/pki}"
    if [[ ! -r "$pki_dir/ca.pem" ]]; then
        log_fail "缺少内网 RPC CA 根证书：$pki_dir/ca.pem"
    elif command -v openssl >/dev/null 2>&1; then
        local services=("auth" "system" "resource" "desk" "ai" "commerce")
        if [[ "$WITH_VPN" -eq 1 ]]; then
            services+=("vpn")
        fi
        local svc
        for svc in "${services[@]}"; do
            verify_cert_pair "service-${svc}" \
                "$pki_dir/service-${svc}.pem" \
                "$pki_dir/service-${svc}-key.pem" \
                "$pki_dir/ca.pem" \
                "service-${svc}"
        done
    fi

    local commerce_dir="${ENV_MAP[BLADE_COMMERCE_KEYRING_DIR]:-${STARATLAS_ROOT}/secrets/commerce}"
    if [[ -r "$commerce_dir/card-keyring.yaml" && -s "$commerce_dir/card-keyring.yaml" ]]; then
        log_pass "商城卡密密钥环存在：$commerce_dir/card-keyring.yaml"
    else
        log_fail "缺少商城卡密密钥环文件：$commerce_dir/card-keyring.yaml"
    fi

    if [[ "$WITH_VPN" -eq 1 ]]; then
        require_nonempty_var "app.env" "BLADE_VPN_KEYRING_DIR" 1
        local vpn_dir="${ENV_MAP[BLADE_VPN_KEYRING_DIR]:-${STARATLAS_ROOT}/secrets/vpn}"
        if [[ -r "$vpn_dir/panel-keyring.json" && -s "$vpn_dir/panel-keyring.json" ]]; then
            log_pass "VPN 面板密钥环存在：$vpn_dir/panel-keyring.json"
        else
            log_fail "已启用 --with-vpn，但缺少密钥环文件：$vpn_dir/panel-keyring.json"
        fi
    fi

    if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
        local compose_args=(--env-file "$APP_ENV" -f "$SCRIPT_DIR/docker-compose.app.yml")
        if [[ "$WITH_VPN" -eq 1 ]]; then
            compose_args+=(--profile vpn)
        fi
        if docker compose "${compose_args[@]}" config -q >/dev/null 2>&1; then
            log_pass "docker-compose.app.yml 配置渲染与变量校验通过"
        else
            log_fail "docker-compose.app.yml 变量或语法校验失败"
        fi
    fi
}

check_edge_stack() {
    printf '\n=== 4. 边缘公网 TLS（edge / ingress）检查 ===\n'

    local ingress_dir="${STARATLAS_ROOT}/secrets/ingress"
    if [[ -r "$APP_ENV" ]]; then
        parse_env_file "$APP_ENV"
        if [[ -n "${ENV_MAP[BLADE_INGRESS_TLS_DIR]:-}" ]]; then
            ingress_dir="${ENV_MAP[BLADE_INGRESS_TLS_DIR]}"
        fi
    fi

    if command -v openssl >/dev/null 2>&1; then
        verify_cert_pair "edge ingress TLS" "$ingress_dir/ingress-cert.pem" "$ingress_dir/ingress-key.pem" "" ""
    fi
}

check_nacos_live() {
    printf '\n=== 5. Nacos v3 在线连通性与 prod 配置基线检查 ===\n'

    if ! command -v curl >/dev/null 2>&1; then
        log_fail "启用了 --check-nacos 但未找到 curl 命令"
        return 1
    fi
    if [[ -z "$APP_NACOS_USERNAME" || -z "$APP_NACOS_PASSWORD" ]]; then
        log_fail "启用了 --check-nacos 但 app.env 中 NACOS_USERNAME / NACOS_PASSWORD 未填写"
        return 1
    fi

    local base_url="${NACOS_URL%/}"
    local login_resp
    # 通过进程替换传入 password，避免凭据暴露在 ps 进程命令行
    login_resp="$(curl -fsS --max-time 5 -X POST "${base_url}/nacos/v3/auth/user/login" \
        --data-urlencode "username=${APP_NACOS_USERNAME}" \
        --data-urlencode "password@"<(printf '%s' "$APP_NACOS_PASSWORD") 2>/dev/null || true)"
    if [[ -z "$login_resp" || "$login_resp" != *"accessToken"* ]]; then
        log_fail "Nacos v3 登录检查失败（URL: ${base_url}，请确认端口可达与口令正确）"
        return 1
    fi
    log_pass "Nacos v3 登录认证探测通过（${base_url}）"
}

check_host_prereqs

case "$ROLE" in
    all)
        check_infra_stack
        check_app_stack
        check_edge_stack
        ;;
    infra)
        check_infra_stack
        ;;
    app)
        check_app_stack
        ;;
    edge)
        check_edge_stack
        ;;
esac

if [[ "$CHECK_NACOS" -eq 1 ]]; then
    check_nacos_live
fi

printf '\n=== 预检汇总 ===\n'
printf 'PASS=%d  WARN=%d  FAIL=%d\n' "$PASS_COUNT" "$WARN_COUNT" "$FAIL_COUNT"
if (( FAIL_COUNT > 0 )); then
    exit 1
fi
exit 0
