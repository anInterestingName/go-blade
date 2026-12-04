#!/usr/bin/env bash
set -euo pipefail

TARGET="all"
RACE=0
COVER=0
FUZZ=0
FUZZ_TIME="2s"
TEST_TIMEOUT="3m"
REPORT_DIR="dist/test-results"
cd "$(dirname "$0")/.."

while [[ $# -gt 0 ]]; do
    case "$1" in
        -t|--target)
            TARGET="$2"
            shift 2
            ;;
        -r|--race)
            RACE=1
            shift
            ;;
        -c|--cover)
            COVER=1
            shift
            ;;
        -f|--fuzz)
            FUZZ=1
            shift
            ;;
        --fuzz-time)
            FUZZ_TIME="$2"
            shift 2
            ;;
        --timeout)
            TEST_TIMEOUT="$2"
            shift 2
            ;;
        --report-dir)
            REPORT_DIR="$2"
            shift 2
            ;;
        *)
            echo "Unknown option: $1"
            echo "Usage: ./scripts/check.sh [--target all|pkg|auth|gateway|system|desk|resource|ai|commerce|vpn] [--race] [--cover] [--fuzz] [--fuzz-time 2s]"
            exit 1
            ;;
    esac
done

case "$TARGET" in
    all|api|pkg|auth|gateway|system|desk|resource|ai|commerce|vpn|services/auth|services/gateway|services/system|services/desk|services/resource|services/ai|services/commerce|services/vpn) ;;
    *) echo "Unknown target: $TARGET" >&2; exit 1 ;;
esac
mkdir -p "$REPORT_DIR"
REPORT_DIR="$(cd "$REPORT_DIR" && pwd)/run-$(date -u +%Y%m%d-%H%M%S)-$$"
mkdir -p "$REPORT_DIR"
COVER_PACKAGES="github.com/go-blade/pkg/...,github.com/go-blade/services/auth/internal/...,github.com/go-blade/services/system/internal/...,github.com/go-blade/services/desk/internal/...,github.com/go-blade/services/resource/internal/...,github.com/go-blade/services/ai/internal/...,github.com/go-blade/services/commerce/internal/...,github.com/go-blade/services/gateway/internal/...,github.com/go-blade/services/vpn/internal/..."

echo "==> Checking gofmt..."
unformatted=$(gofmt -l pkg api services/auth services/desk services/gateway services/resource services/system services/ai services/commerce services/vpn scripts)
if [ -n "$unformatted" ]; then
    echo "The following files are not formatted with gofmt:"
    echo "$unformatted"
    exit 1
fi
echo "gofmt passed."
go vet ./scripts/coverage.go
go vet ./scripts/integration.go
go vet ./scripts/publish-nacos.go
go vet ./scripts/rpc-bootstrap.go ./scripts/rpc-bootstrap_test.go
go vet ./scripts/fulfillment-config.go ./scripts/fulfillment-config_test.go
go vet ./scripts/sync-rpc-policies.go ./scripts/sync-rpc-policies_test.go
go vet ./scripts/gen-gateway.go ./scripts/gen-gateway_test.go
go vet ./scripts/gen-openapi.go ./scripts/gen-openapi_test.go
go test ./scripts/coverage.go ./scripts/coverage_test.go
go test ./scripts/integration.go ./scripts/integration_test.go
go test ./scripts/publish-nacos.go ./scripts/publish-nacos_test.go
go test ./scripts/rpc-bootstrap.go ./scripts/rpc-bootstrap_test.go
go test ./scripts/fulfillment-config.go ./scripts/fulfillment-config_test.go
go test ./scripts/sync-rpc-policies.go ./scripts/sync-rpc-policies_test.go
go test ./scripts/gen-gateway.go ./scripts/gen-gateway_test.go
go test ./scripts/gen-openapi.go ./scripts/gen-openapi_test.go

if [[ -d "api/proto" ]]; then
    echo ""
    echo "==> Checking Protobuf contract synchronization..."
    while IFS= read -r -d '' proto; do
        pb_file="${proto%.proto}.pb.go"
        if [[ ! -f "$pb_file" ]]; then
            echo "Missing generated file for $proto: $pb_file" >&2
            exit 1
        fi
        grpc_file="${proto%.proto}_grpc.pb.go"
        if awk '
            BEGIN { in_block = 0; found = 0; sq = sprintf("%c", 39) }
            {
                line = $0
                out = ""
                n = length(line)
                i = 1
                in_str = ""
                while (i <= n) {
                    c = substr(line, i, 1)
                    c2 = (i < n) ? substr(line, i, 2) : ""
                    if (in_block) {
                        if (c2 == "*/") {
                            in_block = 0
                            out = out " "
                            i += 2
                        } else {
                            i++
                        }
                    } else if (in_str != "") {
                        out = out c
                        if (c == "\\" && i < n) {
                            out = out substr(line, i + 1, 1)
                            i += 2
                        } else {
                            if (c == in_str) {
                                in_str = ""
                            }
                            i++
                        }
                    } else {
                        if (c2 == "/*") {
                            in_block = 1
                            i += 2
                        } else if (c2 == "//") {
                            break
                        } else if (c == "\"" || c == sq) {
                            in_str = c
                            out = out c
                            i++
                        } else {
                            out = out c
                            i++
                        }
                    }
                }
                sub(/\r$/, "", out)
                if (out ~ /^[[:space:]]*service[[:space:]]+/) {
                    found = 1
                    exit 0
                }
            }
            END { exit (found ? 0 : 1) }
        ' "$proto"; then
            if [[ ! -f "$grpc_file" ]]; then
                echo "Missing gRPC generated file for $proto: $grpc_file" >&2
                exit 1
            fi
        else
            if [[ -e "$grpc_file" ]]; then
                echo "Unexpected gRPC stub for service-less proto: $grpc_file" >&2
                exit 1
            fi
        fi
    done < <(find api/proto -name '*.proto' -print0 | sort -z)
    echo "Protobuf contracts verified."
fi

echo ""
echo "==> Checking contract synchronization..."
go run ./scripts/sync-rpc-policies.go -check
go run ./scripts/gen-gateway.go -check
go run ./scripts/gen-openapi.go -check
echo "Contract gates passed."

TEST_FLAGS=("-json" "-count=1" "-timeout=$TEST_TIMEOUT")
if [[ $RACE -eq 1 ]]; then
    if command -v gcc >/dev/null 2>&1; then
        export CGO_ENABLED=1
        TEST_FLAGS+=("-race")
        echo "==> Race detector enabled."
    else
        echo "--race requires gcc; refusing to silently skip race detection." >&2
        exit 1
    fi
fi

run_module() {
    local name="$1"
    local path="$2"
    local run_test="$3"

    if [[ "$TARGET" != "all" && "$TARGET" != "$name" && "$TARGET" != "$path" ]]; then
        return
    fi
    if [[ ! -d "$path" ]]; then
        return
    fi

    echo "==> Running go vet in $path..."
    (cd "$path" && go vet ./...)
    echo "go vet in $path passed."

    if [[ "$run_test" == "1" ]]; then
        echo "==> Running go test in $path..."
        local flags=("${TEST_FLAGS[@]}")
        if [[ $COVER -eq 1 ]]; then
            flags+=("-covermode=atomic" "-coverprofile=$REPORT_DIR/$name.cover.out" "-coverpkg=$COVER_PACKAGES")
        fi
        (cd "$path" && go test "${flags[@]}" ./...) | tee "$REPORT_DIR/$name.jsonl"
        echo "go test in $path passed."
    fi
}

run_module "api" "api" "0"
run_module "pkg" "pkg" "1"
run_module "auth" "services/auth" "1"
run_module "gateway" "services/gateway" "1"
run_module "system" "services/system" "1"
run_module "desk" "services/desk" "1"
run_module "resource" "services/resource" "1"
run_module "ai" "services/ai" "1"
run_module "commerce" "services/commerce" "1"
run_module "vpn" "services/vpn" "1"

if [[ $FUZZ -eq 1 && ( "$TARGET" == "all" || "$TARGET" == "pkg" ) ]]; then
    echo "==> Running Go native Fuzz tests in pkg (fuzztime=$FUZZ_TIME)..."
    (cd pkg && go test ./auditlog -run="^$" -fuzz="^FuzzMaskJSON$" -fuzztime="$FUZZ_TIME" -timeout="$TEST_TIMEOUT" -parallel=2) | tee "$REPORT_DIR/FuzzMaskJSON.log"
    (cd pkg && go test ./job -run="^$" -fuzz="^FuzzParseCron$" -fuzztime="$FUZZ_TIME" -timeout="$TEST_TIMEOUT" -parallel=2) | tee "$REPORT_DIR/FuzzParseCron.log"
    (cd pkg && go test ./oss -run="^$" -fuzz="^FuzzBuildTenantObjectKey_NoPathTraversal$" -fuzztime="$FUZZ_TIME" -timeout="$TEST_TIMEOUT" -parallel=2) | tee "$REPORT_DIR/FuzzBuildTenantObjectKey.log"
    echo "All Fuzz tests passed."
fi

if [[ $COVER -eq 1 ]]; then
    go run ./scripts/coverage.go -dir "$REPORT_DIR"
fi
echo "Test reports: $REPORT_DIR"

echo "All checks passed successfully!"
