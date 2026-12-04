#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ "$(protoc --version)" == "libprotoc 36.0" ]]
[[ "$(protoc-gen-go --version)" == *"v1.36.12"* ]]
[[ "$(protoc-gen-go-grpc --version)" == *"1.6.2"* ]]
generated=$(mktemp -d)
trap 'rm -rf "$generated"' EXIT
mapfile -t protos < <(find api/proto -name '*.proto' | sort)
protoc -I . --go_out="$generated" --go_opt=paths=source_relative --go-grpc_out="$generated" --go-grpc_opt=paths=source_relative "${protos[@]}"
for proto in "${protos[@]}"; do
    pb_file="${proto%.proto}.pb.go"
    diff --strip-trailing-cr -u "$pb_file" "$generated/$pb_file"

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
        diff --strip-trailing-cr -u "$grpc_file" "$generated/$grpc_file"
    else
        if [[ -e "$grpc_file" || -e "$generated/$grpc_file" ]]; then
            echo "Unexpected gRPC stub for service-less proto: $grpc_file" >&2
            exit 1
        fi
    fi
done
echo "Protobuf regeneration matches all committed stubs."
