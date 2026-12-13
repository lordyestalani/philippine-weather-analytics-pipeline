# Use real Compose interpolation but simulate all engine calls. No running daemon needed.
$ErrorActionPreference = 'Stop'
$dockerExe = (Get-Command docker.exe -CommandType Application | Select-Object -First 1).Source
$root = Split-Path $PSScriptRoot
$temp = Join-Path $root ([guid]::NewGuid().ToString())
New-Item -ItemType Directory -Path $temp | Out-Null
$commands = New-Object 'System.Collections.Generic.List[string]'
$volumes = @()
$failAt = ''

function docker {
    $line = $args -join ' '
    $commands.Add($line)
    $global:LASTEXITCODE = 0
    if ($failAt -and $line.Contains($failAt)) { $global:LASTEXITCODE = 1; return }
    if ($line.StartsWith('info ')) { return 'linux' }
    if ($line.StartsWith('volume ls')) { return $volumes }
    if ($line.StartsWith('compose config')) { & $dockerExe @args }
}

function Assert-WeatherTest($condition, $message) {
    if (-not $condition) { throw $message }
}

function Assert-StartupFailure($pattern) {
    try { & ./start.ps1 } catch {
        if ($_.Exception.Message -match $pattern) { return }
        throw
    }
    throw "Expected failure matching $pattern"
}

Push-Location $temp
try {
    foreach ($item in 'scripts','start.ps1','.env.example','compose.yaml','compose.quickstart.yaml') {
        Copy-Item -LiteralPath (Join-Path $root $item) -Destination $temp -Recurse
    }
    $failAt = 'info --format'
    Assert-StartupFailure 'Cannot reach Docker'
    Assert-WeatherTest (-not (Test-Path .env)) 'Created credentials without engine access'
    $failAt = ''
    $project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'weather-etl' }
    $volumes = @("$($project)_weather_pgdata")
    Assert-StartupFailure 'Restore the original'
    Assert-WeatherTest (-not (Test-Path .env)) 'Generated credentials over existing state'
    $volumes = @()
    & ./start.ps1
    $hash = (Get-FileHash .env).Hash
    Assert-WeatherTest ((Get-Content -Raw .env) -notmatch 'replace_with_') 'Unfilled template'
    Assert-WeatherTest ($commands[-1] -match 'weather_etl.quickstart$') 'Missing verification'
    & ./start.ps1 -Refresh
    Assert-WeatherTest ($commands[-1] -match 'quickstart --refresh$') 'Missing refresh'
    Assert-WeatherTest ($hash -eq (Get-FileHash .env).Hash) 'Credentials changed'
    & $dockerExe compose -f compose.yaml -f compose.quickstart.yaml config --quiet
    Assert-WeatherTest ($LASTEXITCODE -eq 0) 'Invalid Compose configuration'
    $failAt = 'weather-init'
    Assert-StartupFailure 'Docker failed'
    Assert-WeatherTest ($commands[-1] -match 'weather-init$') 'Continued after SQL failure'
    $failAt = ''
    Copy-Item .env.example .env -Force
    Assert-StartupFailure 'placeholder'
    Write-Host 'Startup checks passed.'
} finally {
    Pop-Location
    Remove-Item -LiteralPath $temp -Recurse -Force
}
