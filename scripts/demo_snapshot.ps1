<#
.SYNOPSIS
  Save, list, roll back, or clean named S3 (+ SQS DLQ + DynamoDB dedupe) snapshots for safe demo rehearsals.

.EXAMPLES
  .\scripts\demo_snapshot.ps1 -Action save -Name pre-stream
  .\scripts\demo_snapshot.ps1 -Action list
  .\scripts\demo_snapshot.ps1 -Action rollback -Name pre-stream
  .\scripts\demo_snapshot.ps1 -Action clean -Name pre-stream
#>

param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("save", "list", "rollback", "clean")]
    [string]$Action,

    [string]$Name = "pre-stream",
    [string]$Bucket = "flood-risk-data-lake-abdullah",
    [string]$Region = "eu-west-2",
    [string]$Profile = "aws-data-engineering-abdullah",
    [string]$DlqName = "flood-risk-abdullah-stream-dlq",
    [string]$DedupeTable = "flood-risk-abdullah-alert-dedupe",
    [switch]$Force
)

$ErrorActionPreference = "Stop"
$AwsArgs = @("--region", $Region)
if ($Profile) {
    $AwsArgs += @("--profile", $Profile)
}

$BatchSources = @("weather_history", "discharge_history", "gdacs")
$SnapPrefix = "_snapshots"
$SnapBase = "s3://$Bucket/$SnapPrefix/$Name"
$ManifestKey = "$SnapPrefix/$Name/manifest.json"

function Get-BatchRunDates {
    $map = @{}
    foreach ($src in $BatchSources) {
        $prefix = "bronze/batch/$src/"
        $raw = aws s3api list-objects-v2 --bucket $Bucket --prefix $prefix --delimiter "/" @AwsArgs | ConvertFrom-Json
        $dates = @()
        if ($raw.CommonPrefixes) {
            foreach ($cp in $raw.CommonPrefixes) {
                if ($cp.Prefix -match "run_date=([^/]+)/$") {
                    $dates += $Matches[1]
                }
            }
        }
        $map[$src] = @($dates | Sort-Object -Unique)
    }
    return $map
}

function Ensure-SnapshotName {
    if ([string]::IsNullOrWhiteSpace($Name) -or $Name -notmatch "^[a-zA-Z0-9._-]+$") {
        throw "Invalid snapshot -Name '$Name'. Use letters, numbers, '.', '_', or '-'."
    }
}

function Clear-DedupeTable {
    $null = aws dynamodb describe-table --table-name $DedupeTable @AwsArgs 2>$null
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  DynamoDB table '$DedupeTable' not found (skipped)."
        return
    }
    $scanJson = aws dynamodb scan --table-name $DedupeTable --projection-expression "dedupe_key" @AwsArgs | ConvertFrom-Json
    $count = 0
    if ($scanJson.Items) {
        foreach ($item in $scanJson.Items) {
            $keyVal = $item.dedupe_key.S
            if ($keyVal) {
                $tmpKey = [System.IO.Path]::GetTempFileName()
                try {
                    @{ dedupe_key = @{ S = $keyVal } } | ConvertTo-Json -Depth 3 -Compress | Set-Content -Path $tmpKey -Encoding ASCII
                    aws dynamodb delete-item --table-name $DedupeTable --key "file://$tmpKey" @AwsArgs | Out-Null
                    if ($LASTEXITCODE -eq 0) { $count++ }
                } finally {
                    Remove-Item -Path $tmpKey -ErrorAction SilentlyContinue
                }
            }
        }
    }
    Write-Host "  Cleared $count item(s) from DynamoDB '$DedupeTable'."
}

switch ($Action) {
    "list" {
        Write-Host "Saved snapshots in s3://$Bucket/$SnapPrefix/:" -ForegroundColor Cyan
        $raw = aws s3api list-objects-v2 --bucket $Bucket --prefix "$SnapPrefix/" --delimiter "/" @AwsArgs | ConvertFrom-Json
        if (-not $raw.CommonPrefixes) {
            Write-Host "  (none)"
        } else {
            foreach ($cp in $raw.CommonPrefixes) {
                $snap = ($cp.Prefix -replace "^$SnapPrefix/", "").TrimEnd("/")
                Write-Host "  - $snap"
            }
        }
    }

    "save" {
        Ensure-SnapshotName
        Write-Host "Saving snapshot '$Name' inside $SnapBase/ ..." -ForegroundColor Cyan

        aws s3 sync "s3://$Bucket/silver/" "$SnapBase/silver/" --delete @AwsArgs
        if ($LASTEXITCODE -ne 0) { throw "Failed to sync silver/." }

        aws s3 sync "s3://$Bucket/gold/" "$SnapBase/gold/" --delete @AwsArgs
        if ($LASTEXITCODE -ne 0) { throw "Failed to sync gold/." }

        $manifest = @{
            snapshot_name = $Name
            saved_at_utc  = (Get-Date).ToUniversalTime().ToString("o")
            bucket        = $Bucket
            batch_sources = Get-BatchRunDates
        }
        $tmpFile = [System.IO.Path]::GetTempFileName()
        try {
            $manifest | ConvertTo-Json -Depth 5 | Set-Content -Path $tmpFile -Encoding UTF8
            aws s3 cp $tmpFile "s3://$Bucket/$ManifestKey" @AwsArgs
            if ($LASTEXITCODE -ne 0) { throw "Failed to upload manifest.json." }
        } finally {
            Remove-Item -Path $tmpFile -ErrorAction SilentlyContinue
        }

        Write-Host "Snapshot '$Name' saved at $SnapBase/!" -ForegroundColor Green
    }

    "rollback" {
        Ensure-SnapshotName
        $tmpManifest = [System.IO.Path]::GetTempFileName()
        try {
            aws s3 cp "s3://$Bucket/$ManifestKey" $tmpManifest @AwsArgs | Out-Null
            if ($LASTEXITCODE -ne 0) { throw "Snapshot '$Name' not found at s3://$Bucket/$ManifestKey" }
            $manifest = Get-Content -Path $tmpManifest -Raw | ConvertFrom-Json
        } finally {
            Remove-Item -Path $tmpManifest -ErrorAction SilentlyContinue
        }

        if (-not $Force) {
            $confirm = Read-Host "Roll back s3://$Bucket/ to snapshot '$Name'? This deletes bronze/stream/, new batch test folders, restores silver/ & gold/, purges DLQ, and clears DynamoDB dedupe. Type 'yes' to continue"
            if ($confirm -ne "yes") {
                Write-Host "Rollback cancelled." -ForegroundColor Yellow
                exit 0
            }
        }

        Write-Host "1/5 Deleting bronze/stream/ ..." -ForegroundColor Cyan
        aws s3 rm "s3://$Bucket/bronze/stream/" --recursive @AwsArgs

        Write-Host "2/5 Removing only NEW bronze/batch/ run_date= folders not in manifest ..." -ForegroundColor Cyan
        $current = Get-BatchRunDates
        foreach ($src in $BatchSources) {
            $savedDates = @($manifest.batch_sources.$src)
            foreach ($rd in $current[$src]) {
                if ($savedDates -notcontains $rd) {
                    $target = "s3://$Bucket/bronze/batch/$src/run_date=$rd/"
                    Write-Host "  Removing test folder: $target" -ForegroundColor DarkYellow
                    aws s3 rm $target --recursive @AwsArgs
                }
            }
        }

        Write-Host "3/5 Restoring silver/ and gold/ byte-for-byte (--delete) ..." -ForegroundColor Cyan
        aws s3 sync "$SnapBase/silver/" "s3://$Bucket/silver/" --delete @AwsArgs
        if ($LASTEXITCODE -ne 0) { throw "Failed to restore silver/." }

        aws s3 sync "$SnapBase/gold/" "s3://$Bucket/gold/" --delete @AwsArgs
        if ($LASTEXITCODE -ne 0) { throw "Failed to restore gold/." }

        Write-Host "4/5 Purging SQS DLQ ($DlqName) if deployed ..." -ForegroundColor Cyan
        $dlqUrl = aws sqs get-queue-url --queue-name $DlqName --query "QueueUrl" --output text @AwsArgs 2>$null
        if ($LASTEXITCODE -eq 0 -and $dlqUrl) {
            aws sqs purge-queue --queue-url $dlqUrl @AwsArgs | Out-Null
            Write-Host "  DLQ purged."
        } else {
            Write-Host "  DLQ not found (skipped)."
        }

        Write-Host "5/5 Clearing DynamoDB dedupe table ($DedupeTable) if deployed ..." -ForegroundColor Cyan
        Clear-DedupeTable

        Write-Host "Rollback to '$Name' complete! Snapshot kept for reuse." -ForegroundColor Green
        Write-Host "Reminder: if you reloaded Redshift during the test, re-run sql/redshift_warehouse.sql." -ForegroundColor Gray
    }

    "clean" {
        Ensure-SnapshotName
        if (-not $Force) {
            $confirm = Read-Host "Delete snapshot '$Name' ($SnapBase/)? Type 'yes' to continue"
            if ($confirm -ne "yes") {
                Write-Host "Clean cancelled." -ForegroundColor Yellow
                exit 0
            }
        }
        aws s3 rm "$SnapBase/" --recursive @AwsArgs
        Write-Host "Snapshot '$Name' deleted." -ForegroundColor Green
    }
}
