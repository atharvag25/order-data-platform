# Delete everything deploy.ps1 created, plus the order_platform_* databases.
$ErrorActionPreference = "Stop"
$region = "ap-southeast-2"
$stack = "order-platform"

function Invoke-Aws {
    aws @args --region $region
    if ($LASTEXITCODE -ne 0) { throw "aws $($args[0]) $($args[1]) failed" }
}

if ($env:AWS_PROFILE -eq "order-agent") { throw "Unset AWS_PROFILE: order-agent cannot tear down" }
$account = Invoke-Aws sts get-caller-identity --query Account --output text
$bucket = "order-platform-$account-$region"

if ((Read-Host "Type the bucket name to delete it and the stack ($bucket)") -ne $bucket) { throw "Cancelled" }

Invoke-Aws s3 rm "s3://$bucket" --recursive --only-show-errors
$databases = Invoke-Aws glue get-databases --query "DatabaseList[?starts_with(Name, 'order_platform_')].Name" --output text
foreach ($database in ("$databases" -split "\s+" | Where-Object { $_ })) {
    Invoke-Aws glue delete-database --name $database
}
Invoke-Aws cloudformation delete-stack --stack-name $stack
Invoke-Aws cloudformation wait stack-delete-complete --stack-name $stack
Write-Host "Removed. CloudWatch log groups under /aws-glue remain."