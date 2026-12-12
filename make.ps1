# Équivalent PowerShell du Makefile, pour Windows sans GNU Make.
#   .\make test | test-unit | test-integration | lint | up | run | run-month | status | down | clean
param([Parameter(Position = 0)][string]$Target = "help")

Set-Location $PSScriptRoot
$DcRun = @("compose", "run", "--rm", "--no-deps", "-w", "/opt/airflow", "airflow-scheduler")

function Invoke-Docker([string[]]$DockerArgs) {
    & docker @DockerArgs
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

switch ($Target) {
    "init"             { if (-not (Test-Path .env)) { Copy-Item .env.example .env } }
    "up"               { if (-not (Test-Path .env)) { Copy-Item .env.example .env }
                         Invoke-Docker @("compose", "up", "-d", "--build") }
    "run"              { Invoke-Docker @("compose", "exec", "airflow-scheduler", "airflow", "dags", "trigger", "chicago_taxi_pipeline") }
    "run-month"        { Invoke-Docker @("compose", "exec", "airflow-scheduler", "airflow", "dags", "trigger", "chicago_taxi_pipeline",
                                         "--conf", '{\"start_date\": \"2023-01-01\", \"end_date\": \"2023-02-01\"}') }
    "status"           { Invoke-Docker @("compose", "exec", "airflow-scheduler", "airflow", "dags", "list-runs", "-d", "chicago_taxi_pipeline") }
    "test"             { Invoke-Docker ($DcRun + @("python", "-m", "pytest")) }
    "test-unit"        { Invoke-Docker ($DcRun + @("python", "-m", "pytest", "tests/unit")) }
    "test-integration" { Invoke-Docker ($DcRun + @("python", "-m", "pytest", "tests/integration")) }
    # dashboard/ n'est pas monté dans les conteneurs Airflow : on le monte pour le lint seulement
    "lint"             { Invoke-Docker (@("compose", "run", "--rm", "--no-deps", "-w", "/opt/airflow",
                                          "-v", "./dashboard:/opt/airflow/dashboard:ro", "airflow-scheduler",
                                          "python", "-m", "ruff", "check", "src", "tests", "dags", "dashboard")) }
    "down"             { Invoke-Docker @("compose", "down") }
    "clean"            { Invoke-Docker @("compose", "down", "-v") }
    default {
        Write-Host "Usage : .\make <cible>"
        Write-Host "  up | run | run-month | status | test | test-unit | test-integration | lint | down | clean"
        if ($Target -ne "help") { exit 1 }
    }
}
