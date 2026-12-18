param([string]$ClusterName = 'aiops-lab', [switch]$CreateCluster)
$ErrorActionPreference = 'Stop'
if ($ClusterName -notmatch '^[a-z0-9][a-z0-9-]*$') { throw 'Invalid cluster name' }
function Assert-LabCommand {
    if ($LASTEXITCODE -ne 0) { throw "Command failed with exit code $LASTEXITCODE" }
}
$context = "kind-$ClusterName"
$clusters = @(kind get clusters)
Assert-LabCommand
if ($clusters -notcontains $ClusterName) {
    if (-not $CreateCluster) { throw 'Local kind cluster missing. Use -CreateCluster to create it.' }
    kind create cluster --name $ClusterName
    Assert-LabCommand
}
docker build -t aiops-lab:local $PSScriptRoot
Assert-LabCommand
kind load docker-image aiops-lab:local --name $ClusterName
Assert-LabCommand
kubectl --context $context create namespace aiops-lab --dry-run=client -o yaml | kubectl --context $context apply -f -
Assert-LabCommand
$existing = kubectl --context $context -n aiops-lab get secret lab-credentials --ignore-not-found -o name
Assert-LabCommand
if (-not $existing) {
    function New-LabSecretValue {
        $bytes = New-Object byte[] 24
        $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        return ([BitConverter]::ToString($bytes)).Replace('-', '').ToLowerInvariant()
    }
    $password = New-LabSecretValue
    $secret = @{
        apiVersion = 'v1'; kind = 'Secret'; type = 'Opaque'
        metadata = @{ name = 'lab-credentials'; namespace = 'aiops-lab' }
        stringData = @{ password = $password; 'database-url' = "postgresql://lab:${password}@db:5432/lab"; 'lab-token' = (New-LabSecretValue) }
    } | ConvertTo-Json -Depth 5
    $secret | kubectl --context $context apply -f -
    Assert-LabCommand
}
kubectl --context $context apply -f (Join-Path $PSScriptRoot 'kubernetes.yaml')
Assert-LabCommand
kubectl --context $context -n aiops-lab rollout status deployment/db --timeout=120s
Assert-LabCommand
kubectl --context $context -n aiops-lab rollout status deployment/payment --timeout=120s
Assert-LabCommand
kubectl --context $context -n aiops-lab rollout status deployment/gateway --timeout=120s
Assert-LabCommand
Write-Output "Lab ready in $context"
