
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

$Container = "pedali-minio"

function Invoke-Docker {
    & docker @args

    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed: $args"
    }
}

$Files = @(
    @{
        Source = Join-Path $ProjectRoot "data/stations.json"
        Temp = "/tmp/stations.json"
        Destination = "local/lake/bronze/reference/stations.json"
    },
    @{
        Source = Join-Path $ProjectRoot "data/generated/trips_history.jsonl"
        Temp = "/tmp/trips_history.jsonl"
        Destination = "local/lake/bronze/history/trips_history.jsonl"
    }
)

Write-Host "========================================"
Write-Host "PEDALI - DATA LAKE UPLOAD"
Write-Host "========================================"

Invoke-Docker exec $Container sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"'

Invoke-Docker exec $Container mc mb --ignore-existing local/lake

foreach ($File in $Files) {

    if (-not (Test-Path $File.Source)) {
        throw "File not found: $($File.Source)"
    }

    Write-Host "`nUploading $($File.Source)"

    Invoke-Docker cp $File.Source "${Container}:$($File.Temp)"

    Invoke-Docker exec $Container mc cp `
        $File.Temp $File.Destination

    $LocalHash = (
        Get-FileHash $File.Source -Algorithm SHA256
    ).Hash.ToLower()

    $RemoteOutput = Invoke-Docker exec $Container sh -c `
        "mc cat '$($File.Destination)' > /tmp/pedali_hash_check && sha256sum /tmp/pedali_hash_check"

    $RemoteHash = ($RemoteOutput -split "\s+")[0].ToLower()

    if ($LocalHash -ne $RemoteHash) {
        throw "Integrity check failed: $($File.Source)"
    }

    Write-Host "[PASS] Integrity verified" -ForegroundColor Green

    Invoke-Docker exec $Container rm -f `
        $File.Temp /tmp/pedali_hash_check
}

Write-Host "`nMinIO Bronze objects:"

Invoke-Docker exec $Container mc ls --recursive local/lake/bronze/

Write-Host "`nDATA LAKE UPLOAD: SUCCESS" -ForegroundColor Green
