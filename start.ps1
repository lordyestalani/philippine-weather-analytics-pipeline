#Requires -Version 5.1
[CmdletBinding()]
param([switch]$Refresh)

$ErrorActionPreference = 'Stop'

function Invoke-WeatherDocker {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker failed (exit $LASTEXITCODE). Check Docker Desktop and docker compose logs --tail 50."
    }
}

Push-Location $PSScriptRoot
try {
    Write-Host 'Checking Docker and local settings...'
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
        throw 'Install Docker Desktop with Compose and Linux containers.'
    }
    $engine = docker info --format '{{.OSType}}'
    if ($LASTEXITCODE) {
        throw 'Cannot reach Docker. Run docker info in this terminal and check engine status, context and access permissions.'
    }
    if ($engine -ne 'linux') {
        throw 'Start Docker Desktop in Linux container mode, then retry.'
    }
    Invoke-WeatherDocker compose version
    $settings = & ./scripts/setup-env.ps1

    Write-Host 'Building the shared Airflow image...'
    Invoke-WeatherDocker compose build airflow-api-server
    Write-Host 'Preparing the weather database...'
    Invoke-WeatherDocker compose up -d --wait --wait-timeout 180 weather-db
    Invoke-WeatherDocker compose -f compose.yaml -f compose.quickstart.yaml run --rm -T --no-deps weather-init

    Write-Host 'Starting Airflow...'
    $services = 'airflow-api-server','airflow-scheduler','airflow-dag-processor'
    Invoke-WeatherDocker compose up -d --no-build --wait --wait-timeout 180 @services

    Write-Host 'Checking weather_etl in Airflow...'
    $command = 'python','-m','weather_etl.quickstart'
    if ($Refresh) { $command += '--refresh' }
    Invoke-WeatherDocker compose run --rm -T --no-deps airflow-init @command
    Write-Host 'Weather pipeline ready.'

    Write-Host "Airflow http://localhost:$($settings.WebPort) (admin, see AIRFLOW_ADMIN_PASSWORD)"
    Write-Host "PostgreSQL localhost:$($settings.DbPort) database $($settings.Database)"
} finally {
    Pop-Location
}
