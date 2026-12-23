<#
.SYNOPSIS
  Replay synthetic 5-minute JSONL files straight from your Windows PC into AWS Kinesis.
  No CloudShell and no local Python required — uses your existing AWS CLI + SSO login.
  Press Ctrl+C anytime to stop.

.EXAMPLES
  # Replay the Aug 26 Red flood surge window (08:30 -> 10:30 UTC), 10 stations every 1s
  .\scripts\stream_producer.ps1 -Day 2026-08-26 -FromTime 08:30 -ToTime 10:30 -IntervalSec 1

  # Replay the full 24h Aug 26 file (incl. the 2 bad DLQ lines at the end)
  .\scripts\stream_producer.ps1 -Day 2026-08-26 -BatchSize 10 -IntervalSec 0.5

  # Replay a specific file path
  .\scripts\stream_producer.ps1 -File "..\flood-risk-archive\data\stream_sim\synthetic_5min\dt=2026-09-28\events.jsonl" -FromTime 11:00 -ToTime 15:00
#>

param(
    [string]$Day = "2026-08-26",
    [string]$File = "",
    [string]$FromTime = "",
    [string]$ToTime = "",
    [int]$BatchSize = 10,
    [double]$IntervalSec = 1.0,
    [int]$MaxRecords = 0,
    [string]$StreamName = "flood-risk-abdullah-stream",
    [string]$Region = "eu-west-2",
    [string]$Profile = "aws-data-engineering-abdullah"
)

$ErrorActionPreference = "Stop"

if ([string]::IsNullOrWhiteSpace($File)) {
    $File = Join-Path (Split-Path -Parent $PSScriptRoot) "..\flood-risk-archive\data\stream_sim\synthetic_5min\dt=$Day\events.jsonl"
}

if (-not (Test-Path $File)) {
    throw "JSONL file not found: $File"
}

if ($BatchSize -lt 1 -or $BatchSize -gt 500) {
    throw "-BatchSize must be between 1 and 500."
}

$AwsArgs = @("--region", $Region)
if ($Profile) {
    $AwsArgs += @("--profile", $Profile)
}

# Read raw lines so intentionally corrupt JSON lines reach Kinesis -> Lambda 2 -> SQS DLQ verbatim.
$selected = New-Object System.Collections.Generic.List[object]
foreach ($line in [System.IO.File]::ReadLines((Resolve-Path $File))) {
    if ([string]::IsNullOrWhiteSpace($line)) { continue }

    $pk = "unknown"
    $hhmm = ""
    try {
        $obj = $line | ConvertFrom-Json
        if ($obj.station) { $pk = [string]$obj.station }
        if ($obj.event_time -and ([string]$obj.event_time).Length -ge 16) {
            $hhmm = ([string]$obj.event_time).Substring(11, 5)
        }
    } catch {
        # Keep corrupt line intact for DLQ testing (skip time-window filter unless matching full file).
        if ($FromTime -or $ToTime) { continue }
    }

    if ($FromTime -and $hhmm -and $hhmm -lt $FromTime) { continue }
    if ($ToTime -and $hhmm -and $hhmm -gt $ToTime) { continue }

    $selected.Add([PSCustomObject]@{ PartitionKey = $pk; Raw = $line; Time = $hhmm })
    if ($MaxRecords -gt 0 -and $selected.Count -ge $MaxRecords) { break }
}

if ($selected.Count -eq 0) {
    Write-Host "No matching events found for filter." -ForegroundColor Yellow
    exit 0
}

Write-Host "Streaming $($selected.Count) event(s) from '$File' -> Kinesis '$StreamName' (batch=$BatchSize, interval=${IntervalSec}s). Press Ctrl+C to stop." -ForegroundColor Cyan

$totalSent = 0
$totalFailed = 0
$batchNum = 0
$utf8 = [System.Text.Encoding]::UTF8

for ($i = 0; $i -lt $selected.Count; $i += $BatchSize) {
    $batchNum++
    $end = [math]::Min($i + $BatchSize - 1, $selected.Count - 1)
    $entries = @()
    $lastTime = ""

    for ($j = $i; $j -le $end; $j++) {
        $item = $selected[$j]
        $b64 = [Convert]::ToBase64String($utf8.GetBytes($item.Raw))
        $entries += @{
            Data         = $b64
            PartitionKey = $item.PartitionKey
        }
        if ($item.Time) { $lastTime = $item.Time }
    }

    $tmpRecords = [System.IO.Path]::GetTempFileName()
    try {
        ConvertTo-Json -InputObject $entries -Depth 3 -Compress | Set-Content -Path $tmpRecords -Encoding ASCII
        $resp = aws kinesis put-records --stream-name $StreamName --records "file://$tmpRecords" @AwsArgs | ConvertFrom-Json
        if ($LASTEXITCODE -ne 0) { throw "aws kinesis put-records failed." }
        $failed = [int]$resp.FailedRecordCount
        $sent = $entries.Count - $failed
        $totalSent += $sent
        $totalFailed += $failed
        Write-Host ("[Batch {0}] sent={1} failed={2} total={3}/{4} time={5}" -f $batchNum, $sent, $failed, $totalSent, $selected.Count, $lastTime)
    } finally {
        Remove-Item -Path $tmpRecords -ErrorAction SilentlyContinue
    }

    if ($end -lt ($selected.Count - 1) -and $IntervalSec -gt 0) {
        Start-Sleep -Milliseconds ([int]($IntervalSec * 1000))
    }
}

Write-Host "Done! Sent=$totalSent Failed=$totalFailed. Check SNS inbox (digest), SQS DLQ, DynamoDB dedupe, and S3 bronze/stream/ (~60s)." -ForegroundColor Green
