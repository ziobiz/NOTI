#Requires -Version 5.1
<#
.SYNOPSIS
  NOTI 테스트 서버(test.noti.icopay.net) 배포 wrapper

.EXAMPLE
  .\scripts\deploy\Deploy-Noti-Test.ps1
  .\scripts\deploy\Deploy-Noti-Test.ps1 -Files @('server.js','locales.js')

.NOTES
  자격증명: %USERPROFILE%\.noti-deploy\credentials-test.env (Git 금지)
#>
param(
    [string[]]$Files = @('server.js'),
    [switch]$SkipRestart,
    [switch]$WhatIf
)

$ErrorActionPreference = "Stop"
$ScriptDir = $PSScriptRoot
$CredPath = Join-Path $env:USERPROFILE ".noti-deploy\credentials-test.env"
if (-not (Test-Path -LiteralPath $CredPath)) {
    throw "테스트 자격증명 없음: $CredPath"
}
& (Join-Path $ScriptDir "Deploy-Noti.ps1") -Files $Files -CredPath $CredPath -SkipRestart:$SkipRestart -WhatIf:$WhatIf
if ($null -ne $LASTEXITCODE -and $LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}
