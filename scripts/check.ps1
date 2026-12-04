param(
    [string]$Target = "all",
    [switch]$Race,
    [switch]$Cover,
    [switch]$Fuzz,
    [string]$FuzzTime = "2s",
    [string]$TestTimeout = "3m",
    [string]$ReportDir = "dist/test-results"
)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
$ReportPath = Join-Path ([System.IO.Path]::GetFullPath($ReportDir)) ("run-" + [DateTime]::UtcNow.ToString("yyyyMMdd-HHmmss-fff"))
New-Item -ItemType Directory -Force -Path $ReportPath | Out-Null
$CoveragePackages = "github.com/go-blade/pkg/...,github.com/go-blade/services/auth/internal/...,github.com/go-blade/services/system/internal/...,github.com/go-blade/services/desk/internal/...,github.com/go-blade/services/resource/internal/...,github.com/go-blade/services/ai/internal/...,github.com/go-blade/services/commerce/internal/...,github.com/go-blade/services/gateway/internal/...,github.com/go-blade/services/vpn/internal/..."

$AllModules = @(
    @{ Name = "api";      Path = "api";               RunTests = $false },
    @{ Name = "pkg";      Path = "pkg";               RunTests = $true  },
    @{ Name = "auth";     Path = "services/auth";     RunTests = $true  },
    @{ Name = "gateway";  Path = "services/gateway";  RunTests = $true  },
    @{ Name = "system";   Path = "services/system";   RunTests = $true  },
    @{ Name = "desk";     Path = "services/desk";     RunTests = $true  },
    @{ Name = "resource"; Path = "services/resource"; RunTests = $true  },
    @{ Name = "commerce"; Path = "services/commerce"; RunTests = $true },
    @{ Name = "ai";       Path = "services/ai";       RunTests = $true  },
    @{ Name = "vpn";      Path = "services/vpn";      RunTests = $true  }
)

# 过滤目标模块
$SelectedModules = @()
if ($Target -eq "all" -or [string]::IsNullOrWhiteSpace($Target)) {
    $SelectedModules = $AllModules
} else {
    foreach ($m in $AllModules) {
        if ($m.Name -eq $Target -or $m.Path -eq $Target) {
            $SelectedModules += $m
        }
    }
    if ($SelectedModules.Count -eq 0) {
        Write-Host "Unknown target '$Target'. Available targets: all, api, pkg, auth, gateway, system, desk, resource, ai, commerce, vpn" -ForegroundColor Red
        exit 1
    }
}

# 1. gofmt 格式检查
Write-Host "==> Checking gofmt..." -ForegroundColor Cyan
$gofmtPaths = @($SelectedModules | ForEach-Object { $_.Path } | Where-Object { Test-Path $_ })
$gofmtFiles = gofmt -l @gofmtPaths scripts
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
if ($gofmtFiles) {
    Write-Host "The following files are not formatted with gofmt:" -ForegroundColor Red
    $gofmtFiles
    exit 1
}
Write-Host "gofmt passed." -ForegroundColor Green
go vet ./scripts/coverage.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go vet ./scripts/integration.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go vet ./scripts/publish-nacos.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go vet ./scripts/rpc-bootstrap.go ./scripts/rpc-bootstrap_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go vet ./scripts/fulfillment-config.go ./scripts/fulfillment-config_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go vet ./scripts/sync-rpc-policies.go ./scripts/sync-rpc-policies_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go vet ./scripts/gen-gateway.go ./scripts/gen-gateway_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go vet ./scripts/gen-openapi.go ./scripts/gen-openapi_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/coverage.go ./scripts/coverage_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/integration.go ./scripts/integration_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/publish-nacos.go ./scripts/publish-nacos_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/rpc-bootstrap.go ./scripts/rpc-bootstrap_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/fulfillment-config.go ./scripts/fulfillment-config_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/sync-rpc-policies.go ./scripts/sync-rpc-policies_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/gen-gateway.go ./scripts/gen-gateway_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go test ./scripts/gen-openapi.go ./scripts/gen-openapi_test.go
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# 2. Protobuf 契约生成物同步检查
if (Test-Path "api/proto") {
    Write-Host "`n==> Checking Protobuf contract synchronization..." -ForegroundColor Cyan
    $protoFiles = Get-ChildItem -Path "api/proto" -Filter "*.proto" -Recurse
    foreach ($proto in $protoFiles) {
        $dir = $proto.DirectoryName
        $base = [System.IO.Path]::GetFileNameWithoutExtension($proto.Name)
        $pbFile = Join-Path $dir "$base.pb.go"
        if (-not (Test-Path $pbFile)) {
            Write-Host "Missing generated file for $($proto.FullName): $pbFile" -ForegroundColor Red
            exit 1
        }
        $protoRaw = [System.IO.File]::ReadAllText($proto.FullName)
        $protoStripped = [regex]::Replace($protoRaw, '"(?:\\.|[^"\\])*"|''(?:\\.|[^''\\])*''|/\*[\s\S]*?\*/|//[^\r\n]*', {
            param($m)
            if ($m.Value.StartsWith('//') -or $m.Value.StartsWith('/*')) { return ' ' }
            return $m.Value
        })
        $hasService = $protoStripped -match '(?m)^\s*service\s+'
        $grpcFile = Join-Path $dir "${base}_grpc.pb.go"
        if ($hasService) {
            if (-not (Test-Path $grpcFile)) {
                throw "Missing gRPC generated file for $($proto.FullName)"
            }
        } elseif (Test-Path $grpcFile) {
            throw "Unexpected gRPC stub for service-less proto: $grpcFile"
        }
    }
    Write-Host "Protobuf contracts verified." -ForegroundColor Green
}

# 3. 契约驱动生成产物一致性门禁（RPC 策略 / 网关绑定 / OpenAPI）
Write-Host "`n==> Checking contract synchronization..." -ForegroundColor Cyan
go run ./scripts/sync-rpc-policies.go -check
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go run ./scripts/gen-gateway.go -check
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
go run ./scripts/gen-openapi.go -check
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host "Contract gates passed." -ForegroundColor Green

# 4. 检测 -Race 所需的 CGO / GCC 编译器环境
$UseRace = $false
if ($Race) {
    $gccCmd = Get-Command gcc -ErrorAction SilentlyContinue
    if ($null -ne $gccCmd) {
        $env:CGO_ENABLED = "1"
        $UseRace = $true
        Write-Host "`n==> Race detector enabled (CGO_ENABLED=1, gcc found)." -ForegroundColor Cyan
    } else {
        throw "-Race requires gcc; refusing to silently skip race detection."
    }
}

$SummaryRows = @()

# 5. 逐模块执行 go vet 与 go test
foreach ($mod in $SelectedModules) {
    $modPath = $mod.Path
    $modName = $mod.Name
    if (-not (Test-Path $modPath)) {
        continue
    }

    Write-Host "`n==> Running go vet in $modPath..." -ForegroundColor Cyan
    Push-Location $modPath
    try {
        go vet ./...
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        Write-Host "go vet in $modPath passed." -ForegroundColor Green

        if ($mod.RunTests) {
            Write-Host "`n==> Running go test in $modPath..." -ForegroundColor Cyan
            $sw = [System.Diagnostics.Stopwatch]::StartNew()

            $testArgs = @("test", "-json", "-count=1", "-timeout=$TestTimeout")
            if ($UseRace) {
                $testArgs += "-race"
            }
            if ($Cover) {
                $testArgs += "-covermode=atomic"
                $testArgs += "-coverprofile=$(Join-Path $ReportPath "$modName.cover.out")"
                $testArgs += "-coverpkg=$CoveragePackages"
            }
            $testArgs += "./..."

            & go @testArgs | Tee-Object -FilePath (Join-Path $ReportPath "$modName.jsonl")
            if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
            $sw.Stop()
            Write-Host "go test in $modPath passed." -ForegroundColor Green

            $SummaryRows += [PSCustomObject]@{
                Module   = $modName
                Path     = $modPath
                Vet      = "PASS"
                Test     = "PASS"
                Duration = "$([math]::Round($sw.Elapsed.TotalSeconds, 2))s"
            }
        } else {
            $SummaryRows += [PSCustomObject]@{
                Module   = $modName
                Path     = $modPath
                Vet      = "PASS"
                Test     = "N/A (Contract)"
                Duration = "-"
            }
        }
    } finally {
        Pop-Location
    }
}

# 6. 可选执行原生 Fuzz 模糊测试
if ($Fuzz -and ($Target -eq "all" -or $Target -eq "pkg")) {
    Write-Host "`n==> Running Go native Fuzz tests in pkg (FuzzTime=$FuzzTime)..." -ForegroundColor Cyan
    Push-Location pkg
    try {
        $fuzzTargets = @(
            @{ Pkg = "./auditlog"; Func = "FuzzMaskJSON" },
            @{ Pkg = "./job";      Func = "FuzzParseCron" },
            @{ Pkg = "./oss";      Func = "FuzzBuildTenantObjectKey_NoPathTraversal" }
        )
        foreach ($ft in $fuzzTargets) {
            Write-Host "  -> Fuzzing $($ft.Pkg) :: $($ft.Func) ($FuzzTime)..." -ForegroundColor Cyan
            $fuzzArgs = @("test", $ft.Pkg, "-run=^$", "-fuzz=^$($ft.Func)$", "-fuzztime=$FuzzTime", "-timeout=$TestTimeout", "-parallel=2")
            & go @fuzzArgs | Tee-Object -FilePath (Join-Path $ReportPath "$($ft.Func).log")
            if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        }
        Write-Host "All Fuzz tests passed." -ForegroundColor Green
    } finally {
        Pop-Location
    }
}

# 7. 输出本地自动化测试汇总报表
Write-Host "`n============================================================" -ForegroundColor Cyan
Write-Host "             go-blade Local Test Suite Summary              " -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan
$SummaryRows | Format-Table -AutoSize
$SummaryRows | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $ReportPath "modules.json") -Encoding utf8
if ($Cover) {
    go run ./scripts/coverage.go -dir $ReportPath
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
Write-Host "Test reports: $ReportPath"
Write-Host "All checks passed successfully!" -ForegroundColor Green
