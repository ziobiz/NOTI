#Requires -Version 5.1
<#
.SYNOPSIS
  NOTI(server.js 등) → SCP → PM2 restart

.EXAMPLE
  .\scripts\deploy\Deploy-Noti.ps1
  .\scripts\deploy\Deploy-Noti.ps1 -Files @('server.js','lib/elementpayNoti.js')
  .\scripts\deploy\Deploy-Noti.ps1 -CredPath "$env:USERPROFILE\.noti-deploy\credentials-test.env"

.NOTES
  자격증명 기본: %USERPROFILE%\.noti-deploy\credentials.env (Git 금지)
  테스트: credentials-test.env + Deploy-Noti-Test.ps1
#>
param(
    [string[]]$Files = @('server.js'),
    [string]$CredPath = "",
    [switch]$ConfirmLive,
    [switch]$SkipRestart,
    [switch]$WhatIf
)

$ErrorActionPreference = "Stop"
$ScriptDir = $PSScriptRoot
$RepoRoot = (Resolve-Path (Join-Path $ScriptDir "..\..")).Path
if ([string]::IsNullOrWhiteSpace($CredPath)) {
    $CredPath = Join-Path $env:USERPROFILE ".noti-deploy\credentials.env"
}
$AskPassCmd = Join-Path $env:TEMP "noti-deploy-askpass.cmd"

function Read-Credentials([string]$path) {
    if (-not (Test-Path $path)) {
        throw "자격증명 없음: $path`n→ NOTI SSH 정보를 해당 파일에 저장하세요 (Git 커밋 금지)."
    }
    $map = @{}
    Get-Content -LiteralPath $path -Encoding UTF8 | ForEach-Object {
        $line = $_.Trim()
        if ($line -eq "" -or $line.StartsWith("#")) { return }
        $i = $line.IndexOf("=")
        if ($i -lt 1) { return }
        $k = $line.Substring(0, $i).Trim()
        $v = $line.Substring($i + 1).Trim()
        if (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'"))) {
            $v = $v.Substring(1, $v.Length - 2)
        }
        $map[$k] = $v
    }
    return $map
}

function Require-Key($map, [string]$key) {
    if (-not $map.ContainsKey($key) -or [string]::IsNullOrWhiteSpace([string]$map[$key])) {
        throw "credentials.env 에 $key 가 필요합니다: $CredPath"
    }
    return [string]$map[$key]
}

function Write-AskPass([string]$password) {
    $safe = $password.Replace("%", "%%").Replace("^", "^^").Replace("&", "^&").Replace("|", "^|").Replace("<", "^<").Replace(">", "^>")
    @"
@echo off
echo $safe
"@ | Set-Content -LiteralPath $AskPassCmd -Encoding ASCII -Force
}

function Clear-AskPass {
    Remove-Item -LiteralPath $AskPassCmd -Force -ErrorAction SilentlyContinue
    Remove-Item Env:SSH_ASKPASS -ErrorAction SilentlyContinue
    Remove-Item Env:SSH_ASKPASS_REQUIRE -ErrorAction SilentlyContinue
    Remove-Item Env:DISPLAY -ErrorAction SilentlyContinue
}

function Build-SshBaseArgs($c) {
    $port = if ($c.ContainsKey("SSH_PORT") -and $c["SSH_PORT"]) { [int]$c["SSH_PORT"] } else { 22 }
    $args = @(
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "ConnectTimeout=30",
        "-o", "ServerAliveInterval=30",
        "-o", "ServerAliveCountMax=10"
    )
    $key = if ($c.ContainsKey("SSH_KEY_PATH")) { [string]$c["SSH_KEY_PATH"] } else { "" }
    if ($key -and (Test-Path $key)) {
        $args += @("-i", $key, "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes")
    } else {
        $pass = if ($c.ContainsKey("SSH_PASSWORD")) { [string]$c["SSH_PASSWORD"] } else { "" }
        if ([string]::IsNullOrWhiteSpace($pass)) {
            throw "SSH_KEY_PATH 또는 SSH_PASSWORD 가 필요합니다."
        }
        Write-AskPass $pass
        $env:SSH_ASKPASS = $AskPassCmd
        $env:SSH_ASKPASS_REQUIRE = "force"
        $env:DISPLAY = "localhost:0"
        $args += @("-o", "PreferredAuthentications=password", "-o", "PubkeyAuthentication=no", "-o", "NumberOfPasswordPrompts=1")
    }
    return @{ Port = $port; Args = $args }
}

function Invoke-Remote($c, [string]$remoteCmd) {
    $hostName = Require-Key $c "SSH_HOST"
    $user = Require-Key $c "SSH_USER"
    $base = Build-SshBaseArgs $c
    $target = "${user}@${hostName}"
    $remoteCmd = ($remoteCmd -replace "`r`n", "`n") -replace "`r", "`n"
    $all = @("-p", "$($base.Port)") + $base.Args + @($target, $remoteCmd)
    Write-Host "SSH> $remoteCmd"
    if ($WhatIf) { return 0 }
    & ssh @all 2>&1 | ForEach-Object { Write-Host $_ }
    $ec = 0
    if ($null -ne $LASTEXITCODE) { $ec = [int]$LASTEXITCODE }
    return $ec
}

function Invoke-RemoteOrThrow($c, [string]$remoteCmd) {
    $ec = Invoke-Remote $c $remoteCmd
    if ($ec -ne 0) { throw "SSH 실패 (exit $ec): $remoteCmd" }
}

function Copy-ToRemote($c, [string]$localPath, [string]$remotePath) {
    $hostName = Require-Key $c "SSH_HOST"
    $user = Require-Key $c "SSH_USER"
    $base = Build-SshBaseArgs $c
    $dest = "${user}@${hostName}:${remotePath}"
    $all = @("-P", "$($base.Port)") + $base.Args + @($localPath, $dest)
    Write-Host "SCP> $localPath → $dest"
    if ($WhatIf) { return }
    & scp @all
    if ($LASTEXITCODE -ne 0) { throw "SCP 실패: $localPath" }
}

try {
    $c = Read-Credentials $CredPath
    $remoteDir = Require-Key $c "REMOTE_NOTI_DIR"
    $pm2Name = if ($c.ContainsKey("PM2_APP_NAME") -and $c["PM2_APP_NAME"]) { [string]$c["PM2_APP_NAME"] } else { "pg-noti-relay" }
    $sshHost = Require-Key $c "SSH_HOST"
    $isTest = ($CredPath -match 'credentials-test\.env$') -or ($sshHost -eq '162.35.57.220') -or (([string]$c["APP_ENV"]) -eq 'test')
    $targetLabel = if ($isTest) { "TEST" } else { "운영" }
    if (-not $isTest -and -not $ConfirmLive -and -not $WhatIf) {
        throw "라이브(noti.icopay.net) 배포는 명시적 -ConfirmLive 가 필요합니다. 평소는 Deploy-Noti-Test.ps1 을 사용하세요."
    }
    $publicUrl = if ($c.ContainsKey("NOTI_PUBLIC_BASE_URL") -and $c["NOTI_PUBLIC_BASE_URL"]) {
        [string]$c["NOTI_PUBLIC_BASE_URL"]
    } elseif ($isTest) {
        "https://test.noti.icopay.net"
    } else {
        "https://noti.icopay.net"
    }
    Write-Host "=== NOTI $targetLabel 배포 ==="
    Write-Host "Repo: $RepoRoot"
    Write-Host "Cred: $CredPath"
    Write-Host "Host: $sshHost  Dir: $remoteDir"

    Invoke-RemoteOrThrow $c "mkdir -p '$remoteDir'"

    foreach ($rel in $Files) {
        $local = Join-Path $RepoRoot ($rel -replace '/', '\')
        if (-not (Test-Path -LiteralPath $local)) {
            throw "로컬 파일 없음: $local"
        }
        # PG additive 공존 게이트: required-pg-coexistence.json 의 모든 PG가 없으면 배포 거부
        if (($rel -replace '\\', '/') -eq 'server.js') {
            $verifyScript = Join-Path $ScriptDir 'verify-pg-coexistence.js'
            $requiredJson = Join-Path $ScriptDir 'required-pg-coexistence.json'
            if (-not (Test-Path -LiteralPath $verifyScript)) {
                throw "배포 거부: 공존 검증 스크립트 없음: $verifyScript"
            }
            if (-not (Test-Path -LiteralPath $requiredJson)) {
                throw "배포 거부: 공존 필수 목록 없음: $requiredJson"
            }
            Write-Host "[GATE] local PG coexistence check..."
            & node $verifyScript $local $requiredJson
            if ($LASTEXITCODE -ne 0) {
                throw "배포 거부: 로컬 server.js PG 공존 검증 실패 (기존 PG 삭제/누락). additive만 허용. required-pg-coexistence.json 확인."
            }
        }
        # locales.js: PG 등록/표시 키 누락 시 키 문자열이 화면에 그대로 노출됨 → 배포 거부
        if (($rel -replace '\\', '/') -eq 'locales.js') {
            $requiredJson = Join-Path $ScriptDir 'required-pg-coexistence.json'
            $cfg = Get-Content -LiteralPath $requiredJson -Raw -Encoding UTF8 | ConvertFrom-Json
            $locText = Get-Content -LiteralPath $local -Raw -Encoding UTF8
            foreach ($needle in @($cfg.localeNeedles)) {
                if (-not $needle) { continue }
                if ($locText.IndexOf([string]$needle) -lt 0) {
                    throw ("배포 거부: locales.js 에 {0} 없음 (화면에 키 문자열이 노출됨)." -f $needle)
                }
                $hits = ([regex]::Matches($locText, [regex]::Escape([string]$needle))).Count
                if ($hits -lt 5) {
                    throw ("배포 거부: locales.js 의 {0} 가 {1}회만 있음 (ko/ja/en/th/zh 5개 언어 필요)." -f $needle, $hits)
                }
            }
            $runtimeVerify = Join-Path $ScriptDir 'verify-locales-runtime.js'
            if (Test-Path -LiteralPath $runtimeVerify) {
                Write-Host "[GATE] local locales runtime t() check..."
                & node $runtimeVerify $local
                if ($LASTEXITCODE -ne 0) {
                    throw "배포 거부: locales.js 런타임 키 검증 실패 (merchants_nav_register_* 등). 기존 PG 키를 덮어쓴 파일을 올리지 마세요."
                }
            }
            Write-Host "[GATE] locales PG keys ok"
        }
        $remoteRel = ($rel -replace '\\', '/')
        $remotePath = ($remoteDir.TrimEnd('/') + '/' + $remoteRel)
        $idx = $remotePath.LastIndexOf('/')
        if ($idx -gt 0) {
            $remoteParent = $remotePath.Substring(0, $idx)
            if ($remoteParent -and $remoteParent -ne $remoteDir -and $remoteParent -ne '/') {
                Invoke-RemoteOrThrow $c "mkdir -p '$remoteParent'"
            }
        }
        Copy-ToRemote $c $local $remotePath
        Invoke-RemoteOrThrow $c "test -s '$remotePath' && ls -la '$remotePath'"
    }

    # 원격 server.js 도 동일 공존 검증 (업로드 직후·재시작 전)
    if ($Files | Where-Object { ($_ -replace '\\', '/') -eq 'server.js' }) {
        $verifyScript = Join-Path $ScriptDir 'verify-pg-coexistence.js'
        $requiredJson = Join-Path $ScriptDir 'required-pg-coexistence.json'
        Invoke-RemoteOrThrow $c "mkdir -p '$remoteDir/scripts/deploy'"
        Copy-ToRemote $c $verifyScript ($remoteDir.TrimEnd('/') + '/scripts/deploy/verify-pg-coexistence.js')
        Copy-ToRemote $c $requiredJson ($remoteDir.TrimEnd('/') + '/scripts/deploy/required-pg-coexistence.json')
        Write-Host "[GATE] remote PG coexistence check..."
        Invoke-RemoteOrThrow $c "node '$remoteDir/scripts/deploy/verify-pg-coexistence.js' '$remoteDir/server.js' '$remoteDir/scripts/deploy/required-pg-coexistence.json'"
    }

    # locales/server 업로드 후: PAYSO·TAZAPAY 등 등록 메뉴 키가 런타임에서 실제로 해석되는지 원격 재검증
    # (ICOPAY/타경로 scp 로 부분 덮어쓰기 재발 차단 — Deploy-Noti 경유 배포만 통과)
    $uploadedLocales = @($Files | Where-Object { ($_ -replace '\\', '/') -eq 'locales.js' }).Count -gt 0
    $uploadedServer = @($Files | Where-Object { ($_ -replace '\\', '/') -eq 'server.js' }).Count -gt 0
    if ($uploadedLocales -or $uploadedServer) {
        $runtimeVerify = Join-Path $ScriptDir 'verify-locales-runtime.js'
        if (Test-Path -LiteralPath $runtimeVerify) {
            Invoke-RemoteOrThrow $c "mkdir -p '$remoteDir/scripts/deploy'"
            Copy-ToRemote $c $runtimeVerify ($remoteDir.TrimEnd('/') + '/scripts/deploy/verify-locales-runtime.js')
            if ($uploadedServer) {
                Write-Host "[GATE] remote locales+nav runtime check..."
                Invoke-RemoteOrThrow $c "node '$remoteDir/scripts/deploy/verify-locales-runtime.js' '$remoteDir/locales.js' '$remoteDir/server.js'"
            } elseif ($uploadedLocales) {
                Write-Host "[GATE] remote locales runtime check..."
                Invoke-RemoteOrThrow $c "node '$remoteDir/scripts/deploy/verify-locales-runtime.js' '$remoteDir/locales.js'"
            }
        }
    }

    if (-not $SkipRestart) {
        Write-Host "[PM2] restart $pm2Name ..."
        # Prefer ecosystem/cwd restart; fall back to start if missing
        # pm2 save 필수: dump 미갱신 시 재부팅 후 프로세스 목록에서 빠질 수 있음 (pg-app systemd 동등)
        $restartCmd = @"
set -e
cd '$remoteDir'
if pm2 describe '$pm2Name' >/dev/null 2>&1; then pm2 restart '$pm2Name' --update-env; else pm2 start server.js --name '$pm2Name'; fi
pm2 save
systemctl is-enabled pm2-root.service 2>/dev/null || true
pm2 list | head -30
"@
        Invoke-RemoteOrThrow $c $restartCmd
    } else {
        # 재시작 생략이어도 부팅 dump 는 최신으로 고정
        Write-Host "[PM2] save dump (SkipRestart)..."
        Invoke-RemoteOrThrow $c "cd '$remoteDir' && pm2 save; systemctl is-enabled pm2-root.service 2>/dev/null || true"
    }

    Write-Host "=== NOTI $targetLabel 배포 완료 ==="
    Write-Host "확인: $publicUrl/"
}
finally {
    Clear-AskPass
}
