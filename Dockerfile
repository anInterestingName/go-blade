# =============================================================================
# go-blade 云原生多阶段构建 Dockerfile
# 用法示例：
#   docker build --build-arg SERVICE_NAME=gateway       -t go-blade/service-gateway:latest .
#   docker build --build-arg SERVICE_NAME=auth          -t go-blade/service-auth:latest .
#   docker build --build-arg SERVICE_NAME=system        -t go-blade/service-system:latest .
#   docker build --build-arg SERVICE_NAME=desk          -t go-blade/service-desk:latest .
#   docker build --build-arg SERVICE_NAME=resource      -t go-blade/service-resource:latest .
#   docker build --build-arg SERVICE_NAME=ai            -t go-blade/service-ai:latest .
#   docker build --build-arg SERVICE_NAME=commerce      -t go-blade/service-commerce:latest .
#   docker build --build-arg SERVICE_NAME=vpn           -t go-blade/service-vpn:latest .
#   docker build --build-arg SERVICE_NAME=migrate       -t go-blade/blade-migrate:latest .
#   docker build --build-arg SERVICE_NAME=nacos-publish -t go-blade/nacos-publish:latest .
#   docker build --build-arg SERVICE_NAME=rpc-bootstrap -t go-blade/rpc-bootstrap:latest .
# =============================================================================

FROM golang:1.26-alpine AS builder

ARG SERVICE_NAME=gateway
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}

WORKDIR /workspace

# 复制 Go Workspace 与各模块源码
COPY go.work ./
COPY api ./api
COPY pkg ./pkg
COPY services ./services
COPY scripts ./scripts
COPY deploy/rpc/policies.json ./deploy/rpc/policies.json
COPY deploy/sql/postgresql/migrations ./deploy/sql/postgresql/migrations

# 编译指定微服务的静态二进制（复用 BuildKit 模块与构建缓存）
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; mkdir -p /out/etc /out/deploy; if [ "$SERVICE_NAME" = "migrate" ]; then \
      CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/app ./scripts/cmd/migrate; \
      cp -R deploy/sql /out/deploy/; \
    elif [ "$SERVICE_NAME" = "nacos-publish" ]; then \
      CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/app ./scripts/publish-nacos.go; \
    elif [ "$SERVICE_NAME" = "rpc-bootstrap" ]; then \
      CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/app ./scripts/rpc-bootstrap.go; \
      mkdir -p /out/deploy/rpc && cp deploy/rpc/policies.json /out/deploy/rpc/policies.json; \
    else \
      CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/app "./services/${SERVICE_NAME}/cmd/api"; \
    fi

# =============================================================================
# 阶段 2：极简安全运行镜像
# =============================================================================
FROM alpine:3.20

RUN apk --no-cache add ca-certificates tzdata && \
    cp /usr/share/zoneinfo/Asia/Shanghai /etc/localtime && \
    echo "Asia/Shanghai" > /etc/timezone && \
    addgroup -S -g 10001 blade && \
    adduser -S -D -H -u 10001 -G blade blade && \
    mkdir -p /app/etc /app/deploy /app/data/oss

WORKDIR /app

# 预创建并授权 /app/data/oss，确保非 root 用户在本地 OSS 与新建 Docker 卷挂载下具备写权限
COPY --from=builder --chown=blade:blade /out/app /app/server
COPY --from=builder --chown=blade:blade /out/etc /app/etc
COPY --from=builder --chown=blade:blade /out/deploy /app/deploy
RUN chown -R blade:blade /app

USER 10001:10001

EXPOSE 8080 8888 8889 8890 8891 8892 8893 8894 9001 9002 9003 9004 9005 9006 9007

ENTRYPOINT ["/app/server"]
