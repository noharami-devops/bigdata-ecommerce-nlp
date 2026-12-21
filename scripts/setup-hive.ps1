$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
$hiveDir = Join-Path $root "infrastructure/hive"

New-Item -ItemType Directory -Force -Path $hiveDir | Out-Null

$jar = Join-Path $hiveDir "postgresql-42.7.5.jar"

if (-not (Test-Path $jar)) {
    Invoke-WebRequest `
        -Uri "https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar" `
        -OutFile $jar
}

Write-Host "PostgreSQL JDBC driver ready" -ForegroundColor Green