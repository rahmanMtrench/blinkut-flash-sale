param(
    [switch]$SkipBuild,
    [switch]$NoMigrate,
    [switch]$NoSeed,
    [string]$EnvFile = ".env"
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

if (Test-Path $EnvFile) {
    Write-Host "Loading environment from $EnvFile..." -ForegroundColor Cyan
    Get-Content $EnvFile | ForEach-Object {
        $line = $_.Trim()
        if ($line -eq "" -or $line.StartsWith("#")) { return }
        $idx = $line.IndexOf("=")
        if ($idx -le 0) { return }
        $key = $line.Substring(0, $idx).Trim()
        $val = $line.Substring($idx + 1).Trim()
        if (($val.StartsWith('"') -and $val.EndsWith('"')) -or ($val.StartsWith("'") -and $val.EndsWith("'"))) {
            $val = $val.Substring(1, $val.Length - 2)
        }
        [Environment]::SetEnvironmentVariable($key, $val, "Process")
    }
} else {
    Write-Host "No $EnvFile found; using existing environment / localhost defaults." -ForegroundColor Yellow
}

$BinDir = Join-Path $RepoRoot "bin"
New-Item -ItemType Directory -Force -Path $BinDir | Out-Null

if (-not $SkipBuild) {
    Write-Host "Building Blinkut binaries into $BinDir..." -ForegroundColor Cyan
    $services = @("gateway", "inventory", "checkout", "catalog", "notifier", "aiops", "seed", "migrate", "allinone")
    foreach ($svc in $services) {
        $outExe = Join-Path $BinDir "$svc.exe"
        go build -o $outExe "./cmd/$svc"
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to build ./cmd/$svc"
        }
    }
}

$env:BLINKUT_BIN_DIR = $BinDir
if (-not $env:ENABLE_EVAL_HOOKS) { $env:ENABLE_EVAL_HOOKS = "true" }
if (-not $env:MOCK_PAYMENT_MIN_DELAY_MS) { $env:MOCK_PAYMENT_MIN_DELAY_MS = "1200" }
if (-not $env:MOCK_PAYMENT_MAX_DELAY_MS) { $env:MOCK_PAYMENT_MAX_DELAY_MS = "1800" }
if (-not $NoMigrate -and -not $env:RUN_MIGRATIONS_ON_BOOT) { $env:RUN_MIGRATIONS_ON_BOOT = "true" }
if (-not $NoSeed -and -not $env:RUN_SEED_ON_BOOT) { $env:RUN_SEED_ON_BOOT = "true" }
if ($NoMigrate) { $env:RUN_MIGRATIONS_ON_BOOT = "false" }
if ($NoSeed) { $env:RUN_SEED_ON_BOOT = "false" }

$gwPort = if ($env:PORT) { [int]$env:PORT } else { 8080 }
$inUse = Get-NetTCPConnection -LocalPort $gwPort -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
if ($inUse) {
    $proc = Get-Process -Id $inUse.OwningProcess -ErrorAction SilentlyContinue
    $procName = if ($proc) { $proc.ProcessName } else { "PID $($inUse.OwningProcess)" }
    $fallbackPort = 8090
    while (Get-NetTCPConnection -LocalPort $fallbackPort -State Listen -ErrorAction SilentlyContinue) {
        $fallbackPort++
    }
    Write-Host "Port $gwPort is already in use by $procName; switching Gateway to port $fallbackPort." -ForegroundColor Yellow
    $gwPort = $fallbackPort
    $env:PORT = "$gwPort"
}

Write-Host "Starting Blinkut all-in-one stack on http://localhost:$gwPort ..." -ForegroundColor Green
& (Join-Path $BinDir "allinone.exe")
