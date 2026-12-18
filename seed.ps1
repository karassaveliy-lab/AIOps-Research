$ErrorActionPreference = 'Stop'
$root = if ($env:AIOPS_DATA) { $env:AIOPS_DATA } else { Join-Path $PSScriptRoot '.local' }
$token = (Get-Content (Join-Path $root 'api-token') -Raw).Trim()
$headers = @{ Authorization = "Bearer $token" }
$base = 'http://127.0.0.1:5080'
if (Invoke-RestMethod "$base/topology") { throw 'Topology already exists. Use a fresh AIOPS_DATA directory for the demo.' }
function Send-LabObservation {
    param($Path, $Body)
    Invoke-RestMethod -Method Post -Uri "$base/$Path" -Headers $headers -ContentType 'application/json' -Body ($Body | ConvertTo-Json -Depth 10)
}
$now = [DateTimeOffset]::UtcNow
$nodes = @('gateway','payment','postgres','auth') | ForEach-Object {
    @{ id = $_; kind = 'service'; validFrom = $now.ToString('o') }
}
$edges = @(
    @{ from='gateway'; to='payment'; kind='CALLS'; source='demo' },
    @{ from='payment'; to='postgres'; kind='CALLS'; source='demo' },
    @{ from='gateway'; to='auth'; kind='CALLS'; source='demo' }
)
Send-LabObservation 'topology' @{ nodes=@($nodes); edges=$edges }
foreach ($sample in @(
    @{ node='postgres'; metric='pool_usage'; value=0.99 },
    @{ node='payment'; metric='errors'; value=0.25 },
    @{ node='auth'; metric='memory'; value=0.99 }
)) {
    $sample.id = [Guid]::NewGuid().ToString()
    $sample.cluster = 'lab'
    $sample.unit = 'ratio'
    $sample.time = [DateTimeOffset]::UtcNow.ToString('o')
    Send-LabObservation 'observations' $sample
}
