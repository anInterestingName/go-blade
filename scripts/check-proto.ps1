$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
foreach ($tool in @(
    @{ Name = "protoc"; Version = "libprotoc 36.0" },
    @{ Name = "protoc-gen-go"; Version = "v1.36.12" },
    @{ Name = "protoc-gen-go-grpc"; Version = "1.6.2" }
)) {
    $version = & $tool.Name --version
    if ($LASTEXITCODE -ne 0 -or -not $version.Contains($tool.Version)) { throw "Unexpected $($tool.Name) version: $version" }
}
$protoOutput = Join-Path (Get-Location) ("dist/proto-check/" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $protoOutput | Out-Null
try {
    $protos = @(Get-ChildItem api/proto -Recurse -Filter *.proto | ForEach-Object { [IO.Path]::GetRelativePath((Get-Location), $_.FullName).Replace('\', '/') })
    protoc -I . "--go_out=$protoOutput" --go_opt=paths=source_relative "--go-grpc_out=$protoOutput" --go-grpc_opt=paths=source_relative @protos
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    foreach ($proto in $protos) {
        $pbRelative = $proto.Replace(".proto", ".pb.go")
        $pbActualPath = Join-Path (Get-Location) $pbRelative
        $pbGeneratedPath = Join-Path $protoOutput $pbRelative
        if (-not (Test-Path -LiteralPath $pbActualPath)) { throw "Missing committed protobuf generated file: $pbRelative" }
        if (-not (Test-Path -LiteralPath $pbGeneratedPath)) { throw "Missing regenerated protobuf file: $pbRelative" }
        $actual = [IO.File]::ReadAllText($pbActualPath).Replace("`r`n", "`n")
        $generated = [IO.File]::ReadAllText($pbGeneratedPath).Replace("`r`n", "`n")
        if ($actual -cne $generated) { throw "Protobuf generated code is stale: $pbRelative" }

        $protoRaw = [IO.File]::ReadAllText((Join-Path (Get-Location) $proto))
        $protoStripped = [regex]::Replace($protoRaw, '"(?:\\.|[^"\\])*"|''(?:\\.|[^''\\])*''|/\*[\s\S]*?\*/|//[^\r\n]*', {
            param($m)
            if ($m.Value.StartsWith('//') -or $m.Value.StartsWith('/*')) { return ' ' }
            return $m.Value
        })
        $hasService = $protoStripped -match '(?m)^\s*service\s+'
        $grpcRelative = $proto.Replace(".proto", "_grpc.pb.go")
        $grpcActualPath = Join-Path (Get-Location) $grpcRelative
        $grpcGeneratedPath = Join-Path $protoOutput $grpcRelative
        if ($hasService) {
            if (-not (Test-Path -LiteralPath $grpcActualPath)) { throw "Missing committed gRPC generated file: $grpcRelative" }
            if (-not (Test-Path -LiteralPath $grpcGeneratedPath)) { throw "Missing regenerated gRPC file: $grpcRelative" }
            $grpcActual = [IO.File]::ReadAllText($grpcActualPath).Replace("`r`n", "`n")
            $grpcGenerated = [IO.File]::ReadAllText($grpcGeneratedPath).Replace("`r`n", "`n")
            if ($grpcActual -cne $grpcGenerated) { throw "Protobuf generated code is stale: $grpcRelative" }
        } else {
            if (Test-Path -LiteralPath $grpcActualPath) { throw "Unexpected committed gRPC stub for service-less proto: $grpcRelative" }
            if (Test-Path -LiteralPath $grpcGeneratedPath) { throw "Unexpected regenerated gRPC stub for service-less proto: $grpcRelative" }
        }
    }
    Write-Host "Protobuf regeneration matches all committed stubs."
} finally {
    if (Test-Path -LiteralPath $protoOutput) {
        Remove-Item -Recurse -Force -LiteralPath $protoOutput
    }
}
