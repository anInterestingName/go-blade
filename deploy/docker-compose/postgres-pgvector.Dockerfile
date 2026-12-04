# 在 go-blade 既有的 postgres:18-alpine (musl) 镜像上叠加 pgvector 扩展，
# 保持与现有 blade-postgres 数据卷、PostgreSQL 18 主版本和 musl collation 100% 兼容。
FROM alpine:3.24 AS pgvector-pkg

RUN apk add --no-cache postgresql-pgvector

FROM postgres:18-alpine

COPY --from=pgvector-pkg /usr/lib/postgresql18/vector.so /usr/local/lib/postgresql/vector.so
COPY --from=pgvector-pkg /usr/share/postgresql18/extension/vector* /usr/local/share/postgresql/extension/
