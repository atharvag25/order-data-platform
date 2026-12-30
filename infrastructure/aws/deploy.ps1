# Deploy the platform. Run from the repo root:
#   .\infrastructure\aws\deploy.ps1 -AlertEmail you@example.com [-Run | -FullHistory]
param(
    [string]$AlertEmail = "",
    [switch]$Run,          # run the pipeline for the default week
    [switch]$FullHistory   # upload local silver and quarantine, then run only Gold
)
$ErrorActionPreference = "Stop"
$region = "ap-southeast-2"
$stack = "order-platform"
$root = (Resolve-Path "$PSScriptRoot\..\..").Path
$temp = [IO.Path]::GetTempPath()

function Invoke-Aws {
    aws @args --region $region
    if ($LASTEXITCODE -ne 0) { throw "aws $($args[0]) $($args[1]) failed" }
}

if ($env:AWS_PROFILE -eq "order-agent") { throw "Unset AWS_PROFILE: order-agent cannot deploy" }
$account = Invoke-Aws sts get-caller-identity --query Account --output text
$bucket = "order-platform-$account-$region"

if (-not (Test-Path "$root\data\landing\static")) { throw "data\landing is missing: run the simulator first" }
if ($FullHistory -and -not (Test-Path "$root\data\silver")) { throw "data\silver is missing: run the local pipeline first" }

# Old databases would keep pointing at another bucket, because the DDL says IF NOT EXISTS.
$databases = Invoke-Aws glue get-databases --query "DatabaseList[].Name" --output text
if ($databases -match "order_platform_gold") {
    $location = Invoke-Aws glue get-tables --database-name order_platform_gold --query "TableList[0].StorageDescriptor.Location" --output text
    if ($location -notlike "s3://$bucket/*") { throw "order_platform_gold points at another bucket: delete the old databases first" }
}

$definition = (Get-Content "$PSScriptRoot\state_machine.asl.json") | ForEach-Object { "        $_" }
$template = (Get-Content "$PSScriptRoot\template.yaml" -Raw).Replace("        __STATE_MACHINE__", ($definition -join "`n"))
$built = "$temp\order-platform-template.yaml"
[IO.File]::WriteAllText($built, $template)

$deploy = @("cloudformation", "deploy", "--stack-name", $stack, "--template-file", $built,
            "--capabilities", "CAPABILITY_NAMED_IAM", "--no-fail-on-empty-changeset")
if ($AlertEmail) { $deploy += @("--parameter-overrides", "AlertEmail=$AlertEmail") }
Invoke-Aws @deploy

git -C $root archive --format=zip -o "$temp\src.zip" HEAD src
if ($LASTEXITCODE -ne 0) { throw "could not build src.zip" }
Invoke-Aws s3 cp "$temp\src.zip" "s3://$bucket/scripts/src.zip"
foreach ($layer in "bronze", "silver", "gold") {
    Invoke-Aws s3 cp "$PSScriptRoot\glue_$layer.py" "s3://$bucket/scripts/glue_$layer.py"
}
Invoke-Aws s3 sync "$root\data\landing" "s3://$bucket/raw" --exclude ".tmp_*" --only-show-errors

# Athena tables, one statement at a time.
foreach ($file in "athena_gold_tables.sql", "athena_quarantine_tables.sql") {
    $lines = Get-Content "$root\sql\$file" | Where-Object { $_ -notmatch "^\s*--" }
    $statements = ($lines -join "`n").Replace("<bucket>", $bucket) -split ";" | Where-Object { $_.Trim() }
    foreach ($statement in $statements) {
        [IO.File]::WriteAllText("$temp\statement.sql", $statement.Trim())
        $id = Invoke-Aws athena start-query-execution --work-group order-platform-wg --query-string "file://$temp\statement.sql" --query QueryExecutionId --output text
        do {
            Start-Sleep -Seconds 1
            $state = Invoke-Aws athena get-query-execution --query-execution-id $id --query QueryExecution.Status.State --output text
        } while ($state -in "QUEUED", "RUNNING")
        if ($state -ne "SUCCEEDED") { throw "Athena statement failed in $file (query $id)" }
    }
}

if ($FullHistory) {
    Invoke-Aws s3 sync "$root\data\silver" "s3://$bucket/silver" --only-show-errors
    Invoke-Aws s3 sync "$root\data\quarantine" "s3://$bucket/quarantine" --only-show-errors
    $job = Invoke-Aws glue start-job-run --job-name order-platform-gold --timeout 20 --query JobRunId --output text
    Write-Host "Gold job started: $job"
} elseif ($Run) {
    $machine = "arn:aws:states:${region}:${account}:stateMachine:order-platform-pipeline"
    Invoke-Aws stepfunctions start-execution --state-machine-arn $machine
}

Write-Host "Done. Set ORDER_PLATFORM_BUCKET=$bucket in .env"