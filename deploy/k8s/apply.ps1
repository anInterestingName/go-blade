param(
    [ValidateSet('dev', 'test', 'prod')][string]$Profile = 'prod',
    [ValidateNotNullOrEmpty()][string]$NamespaceID = '',
    [Parameter(Mandatory)][ValidatePattern('^(?!latest$)[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$')][string]$ImageTag,
    [ValidateNotNullOrEmpty()][string]$NacosHost = 'blade-nacos.go-blade.svc.cluster.local',
    [ValidateRange(1, 65535)][int]$NacosPort = 8848,
    [ValidateSet('http', 'https')][string]$NacosScheme = 'https',
    [ValidateNotNullOrEmpty()][string]$Group = 'DEFAULT_GROUP',
    [switch]$EnableVPN,
    [switch]$ApplyIngress
)

$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($NamespaceID)) { $NamespaceID = $Profile }

function Invoke-Kubectl {
    & kubectl @args
    if ($LASTEXITCODE -ne 0) { throw "kubectl 执行失败（退出码 $LASTEXITCODE）。" }
}

function Assert-SecretKey([string]$Name, [string]$Key) {
    $present = Invoke-Kubectl -n go-blade get secret $Name -o "go-template={{if index .data `"$Key`"}}present{{end}}"
    if ($present -ne 'present') { throw "Secret $Name 缺少非空键 $Key。" }
}

$services = @(Select-String -LiteralPath (Join-Path $PSScriptRoot '../../go.work') -Pattern '^\s*\./services/([a-z][a-z0-9-]*)\s*$' | ForEach-Object { $_.Matches[0].Groups[1].Value })
if (-not $EnableVPN) { $services = @($services | Where-Object { $_ -ne 'vpn' }) }
if ($services.Count -eq 0) { throw 'go.work 未包含服务。' }
$releaseDeployments = Get-Content -Raw -LiteralPath (Join-Path $PSScriptRoot '01-services-deployment.yaml')
if ($EnableVPN) {
    $releaseDeployments += "`n---`n" + (Get-Content -Raw -LiteralPath (Join-Path $PSScriptRoot 'optional/vpn.yaml'))
}
$releaseDeployments = $releaseDeployments.Replace(':latest', ":$ImageTag")
foreach ($service in $services) {
    if ($releaseDeployments -notmatch "(?m)^          image: go-blade/service-$([regex]::Escape($service)):") { throw "部署清单缺少服务 $service。" }
}

$data = [ordered]@{
    'nacos.yaml' = [ordered]@{
        Profile = $Profile
        Nacos = [ordered]@{
            ServerConfigs = @([ordered]@{ IPAddr = $NacosHost; Port = $NacosPort; Scheme = $NacosScheme })
            ClientConfig = [ordered]@{ NamespaceID = $NamespaceID }
            Group = $Group
        }
    } | ConvertTo-Json -Depth 8 -Compress
}

Invoke-Kubectl apply -f (Join-Path $PSScriptRoot '00-namespace-config.yaml')
Assert-SecretKey blade-migration BLADE_MIGRATION_DSN
Assert-SecretKey blade-nacos-auth NACOS_USERNAME
Assert-SecretKey blade-nacos-auth NACOS_PASSWORD
Assert-SecretKey blade-rpc-bootstrap-secret BLADE_RPC_BOOTSTRAP_SEED
Invoke-Kubectl -n go-blade get secret blade-hydra-runtime -o name
Invoke-Kubectl -n go-blade get secret blade-rpc-pki -o name
Invoke-Kubectl -n go-blade get secret service-commerce-keyring -o name
Assert-SecretKey service-gateway-runtime BLADE_CSRF_SECRET
foreach ($service in $services | Where-Object { $_ -ne 'gateway' }) {
    Assert-SecretKey "service-$service-runtime" BLADE_DB_DSN
}
if ($EnableVPN) {
    Invoke-Kubectl -n go-blade get secret service-vpn-secrets -o name
}
$fingerprint = $data | ConvertTo-Json -Depth 8 -Compress
$digest = [Convert]::ToHexString([System.Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($fingerprint))).Substring(0, 12).ToLowerInvariant()
$bootstrapName = "blade-bootstrap-$digest"
$bootstrap = @{
    apiVersion = 'v1'
    kind = 'ConfigMap'
    metadata = @{ name = $bootstrapName; namespace = 'go-blade' }
    immutable = $true
    data = $data
} | ConvertTo-Json -Depth 8 -Compress

$jobManifest = (Get-Content -Raw -LiteralPath (Join-Path $PSScriptRoot '03-migration-job.yaml')).Replace(':latest', ":$ImageTag")
$job = $jobManifest | kubectl create -f - -o name
if ($LASTEXITCODE -ne 0 -or -not $job) { throw '无法创建统一迁移任务。' }
Invoke-Kubectl -n go-blade wait --for=condition=complete --timeout=370s $job
$bootstrap | kubectl apply -f -
if ($LASTEXITCODE -ne 0) { throw '应用 Nacos 引导配置失败。' }

# 部署 Hydra 与 hydra-rpc 并执行前置一次性 rpc-bootstrap Job（同步 Hydra 客户端与 Nacos BLADE_RPC 分组）
$rpcDocs = (Get-Content -Raw -LiteralPath (Join-Path $PSScriptRoot '04-hydra-and-rpc-bootstrap.yaml')).Replace(':latest', ":$ImageTag").Replace('name: blade-bootstrap', "name: $bootstrapName")
$rpcParts = $rpcDocs -split "(?m)^---\r?\n"
$rpcWorkloads = ($rpcParts | Where-Object { $_ -notmatch '(?m)^kind:\s*Job\s*$' }) -join "`n---`n"
$rpcJobManifest = ($rpcParts | Where-Object { $_ -match '(?m)^kind:\s*Job\s*$' }) -join "`n---`n"
$rpcWorkloads | kubectl apply -f -
if ($LASTEXITCODE -ne 0) { throw '应用 Hydra 与 hydra-rpc 清单失败。' }
Invoke-Kubectl -n go-blade rollout status deployment/hydra --timeout=180s
Invoke-Kubectl -n go-blade rollout status deployment/hydra-rpc --timeout=180s
$rpcJob = $rpcJobManifest | kubectl create -f - -o name
if ($LASTEXITCODE -ne 0 -or -not $rpcJob) { throw '无法创建 rpc-bootstrap 初始化任务。' }
Invoke-Kubectl -n go-blade wait --for=condition=complete --timeout=180s $rpcJob

$releaseDeployments.Replace('name: blade-bootstrap', "name: $bootstrapName") | kubectl apply -f - -f (Join-Path $PSScriptRoot '02-hpa.yaml')
if ($LASTEXITCODE -ne 0) { throw '应用服务或 HPA 清单失败。' }
foreach ($service in $services) {
    Invoke-Kubectl -n go-blade rollout status "deployment/service-$service" --timeout=180s
}
if ($ApplyIngress) {
    Invoke-Kubectl apply -f (Join-Path $PSScriptRoot '05-ingress.yaml')
}
