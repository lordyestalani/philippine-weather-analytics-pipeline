# Run from the repository root. Never replace an existing environment.
$ErrorActionPreference = 'Stop'

function New-LocalSecret([switch]$Fernet) {
    $bytes = New-Object byte[] 32
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    if ($Fernet) {
        return [Convert]::ToBase64String($bytes).Replace('+', '-').Replace('/', '_')
    }
    return [BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant()
}

if (-not (Test-Path -LiteralPath .env)) {
    $project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'weather-etl' }
    $volumes = docker volume ls --format '{{.Name}}'
    if ($LASTEXITCODE) { throw 'Could not check for existing database volumes.' }
    if ($volumes -contains "$($project)_weather_pgdata" -or
        $volumes -contains "$($project)_airflow_pgdata") {
        throw 'Database volumes exist. Restore the original .env before starting. No credentials were generated.'
    }

    $settings = Get-Content -Raw .env.example
    $settings = $settings.Replace('replace_with_a_local_password', (New-LocalSecret))
    $settings = $settings.Replace('replace_with_a_separate_local_password', (New-LocalSecret))
    $settings = $settings.Replace('replace_with_a_generated_fernet_key', (New-LocalSecret -Fernet))
    $settings = $settings.Replace('replace_with_a_generated_jwt_secret', (New-LocalSecret))
    $settings = $settings.Replace('replace_with_a_local_admin_password', (New-LocalSecret))
    $path = Join-Path $PWD '.env'
    $stream = [IO.File]::Open($path, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write)
    try {
        $bytes = [Text.Encoding]::UTF8.GetBytes($settings)
        $stream.Write($bytes, 0, $bytes.Length)
    } finally { $stream.Dispose() }
    Write-Host 'Created .env with fresh local credentials.'
}

# Read the values Compose will actually use, including shell overrides.
$json = docker compose config --format json
if ($LASTEXITCODE) { throw 'Check the required settings in .env against .env.example.' }
$config = ($json -join [Environment]::NewLine) | ConvertFrom-Json
$values = $config.services.'airflow-init'.environment
foreach ($key in 'WEATHER_DB_PASSWORD','AIRFLOW_ADMIN_PASSWORD','AIRFLOW__API_AUTH__JWT_SECRET','AIRFLOW__CORE__FERNET_KEY') {
    if ([string]::IsNullOrWhiteSpace($values.$key) -or $values.$key -like 'replace_with_*') {
        throw "Missing or placeholder value for $key. Check .env and shell overrides."
    }
}
$password = $config.services.'airflow-db'.environment.POSTGRES_PASSWORD
if ($password -like 'replace_with_*' -or $password -notmatch '^[a-zA-Z0-9]+$') {
    throw 'Set AIRFLOW_DB_PASSWORD to a non-placeholder alphanumeric password.'
}
if ($values.AIRFLOW__CORE__FERNET_KEY -cnotmatch '^[A-Za-z0-9_-]{43}=$') {
    throw 'Set AIRFLOW_FERNET_KEY to a URL-safe base64 encoding of 32 random bytes.'
}
[PSCustomObject]@{
    WebPort = $config.services.'airflow-api-server'.ports[0].published
    DbPort = $config.services.'weather-db'.ports[0].published
    Database = $values.WEATHER_DB_NAME
}
