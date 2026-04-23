#Requires -Version 5
# 3x nuke-rebuild reproducibility harness.
# For each run: down -v, up -d, wait healthy, wait tlc_batch success,
# deploy NiFi flow, wait for streaming, capture row counts.

$ErrorActionPreference = "Continue"
# Docker CLI writes progress to stderr; PowerShell's Stop mode treats that
# as a terminating error. Keep Continue and rely on exit codes instead.
Set-Location "c:\Mini Project"

$p = (Select-String -Path .env -Pattern '^CLICKHOUSE_PASSWORD=').Line.Split('=',2)[1]
$report = @()
$runs = 3

function Get-Counts {
    $q = "SELECT database || '.' || name AS tbl, total_rows FROM system.tables WHERE database IN ('bronze','silver','gold') AND total_rows IS NOT NULL ORDER BY database, name FORMAT TSV"
    $raw = docker exec medallion_clickhouse clickhouse-client --user analytics --password $p --query $q 2>$null
    $h = @{}
    foreach ($line in $raw) {
        $parts = $line -split "`t"
        if ($parts.Length -eq 2) { $h[$parts[0]] = [int64]$parts[1] }
    }
    return $h
}

function Wait-Dag([string]$dag, [int]$timeoutMin) {
    $deadline = (Get-Date).AddMinutes($timeoutMin)
    while ((Get-Date) -lt $deadline) {
        Start-Sleep 20
        $line = docker exec medallion_airflow_scheduler airflow dags list-runs -d $dag 2>$null | Select-String 'manual|scheduled' | Select-Object -First 1
        if ($line) {
            $state = ($line.ToString() -split '\s*\|\s*')[2].Trim()
            if ($state -eq "success") { return "success" }
            if ($state -eq "failed")  { return "failed"  }
        }
    }
    return "timeout"
}

for ($i = 1; $i -le $runs; $i++) {
    Write-Host "`n===== RUN $i / $runs =====" -ForegroundColor Cyan
    $t0 = Get-Date

    Write-Host "[$i] Nuking stack..." -ForegroundColor Yellow
    & docker compose down -v *>&1 | Out-Null

    Write-Host "[$i] Bringing stack up..." -ForegroundColor Yellow
    & docker compose up -d *>&1 | Out-Null

    Write-Host "[$i] Waiting for ClickHouse healthy..." -ForegroundColor Yellow
    $chReady = $false
    for ($j = 0; $j -lt 30; $j++) {
        Start-Sleep 5
        $status = docker inspect --format '{{.State.Health.Status}}' medallion_clickhouse 2>$null
        if ($status -eq "healthy") { $chReady = $true; break }
    }
    if (-not $chReady) { Write-Host "[$i] CH never healthy" -ForegroundColor Red; continue }

    Write-Host "[$i] Waiting for Airflow scheduler..." -ForegroundColor Yellow
    Start-Sleep 60

    Write-Host "[$i] Triggering tlc_batch DAG..." -ForegroundColor Yellow
    docker exec medallion_airflow_scheduler airflow dags trigger tlc_batch 2>&1 | Out-Null
    $batchState = Wait-Dag "tlc_batch" 5
    Write-Host "[$i] tlc_batch = $batchState" -ForegroundColor Green

    Write-Host "[$i] Waiting for NiFi API..." -ForegroundColor Yellow
    $nifiReady = $false
    for ($j = 0; $j -lt 30; $j++) {
        Start-Sleep 5
        try {
            $r = Invoke-WebRequest -Uri "http://localhost:8090/nifi-api/flow/about" -UseBasicParsing -TimeoutSec 3
            if ($r.StatusCode -eq 200) { $nifiReady = $true; break }
        } catch {}
    }
    if (-not $nifiReady) { Write-Host "[$i] NiFi never ready" -ForegroundColor Red }

    Write-Host "[$i] Deploying NiFi flow..." -ForegroundColor Yellow
    docker cp scripts\build_nifi_flow.py medallion_airflow_scheduler:/tmp/build_nifi_flow.py 2>&1 | Out-Null
    docker exec medallion_airflow_scheduler python /tmp/build_nifi_flow.py 2>&1 | Select-Object -Last 2

    Write-Host "[$i] Waiting 90s for streaming..." -ForegroundColor Yellow
    Start-Sleep 90

    Write-Host "[$i] Triggering gold refresh..." -ForegroundColor Yellow
    docker exec medallion_airflow_scheduler airflow dags trigger dbt_refresh_gold 2>&1 | Out-Null
    $goldState = Wait-Dag "dbt_refresh_gold" 3

    $counts = Get-Counts
    $elapsed = [int]((Get-Date) - $t0).TotalSeconds

    $result = [PSCustomObject]@{
        Run             = $i
        ElapsedSec      = $elapsed
        BatchDAG        = $batchState
        GoldDAG         = $goldState
        BronzeFlights   = $counts["bronze.flights_raw"]
        BronzeTaxi      = $counts["bronze.taxi_raw"]
        SilverFlights   = $counts["silver.flights"]
        SilverTaxi      = $counts["silver.taxi_trips"]
        GoldFlightsHr   = $counts["gold.flights_hourly"]
        GoldTaxiDaily   = $counts["gold.taxi_daily"]
        GoldTaxiHourly  = $counts["gold.taxi_hourly"]
        DLQ             = $counts["bronze.ingest_errors"]
    }
    Write-Host "[$i] Done in $elapsed s" -ForegroundColor Green
    $result | Format-List | Out-String | Write-Host
    $report += $result
}

Write-Host "`n`n===== FINAL REPORT =====" -ForegroundColor Cyan
$report | Format-Table -AutoSize
$report | Export-Csv -Path "docs\repeat_test_results.csv" -NoTypeInformation
Write-Host "Results saved to docs\repeat_test_results.csv" -ForegroundColor Green
