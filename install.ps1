# install.ps1 : installation reproductible du projet PayTanja (Windows PowerShell 5.1 + Docker Desktop)
# Usage : powershell -ExecutionPolicy Bypass -File .\install.ps1 [-SansAirflow]
# Le script est idempotent : on peut le relancer, il saute ce qui est deja fait.
param([switch]$SansAirflow)

$racine = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $racine

function Etape($texte) { Write-Host ""; Write-Host "=== $texte ===" -ForegroundColor Cyan }
function Verifier($message) { if ($LASTEXITCODE -ne 0) { throw "ECHEC : $message" } }

Etape "1/7 Docker"
docker info *> $null
Verifier "Docker Desktop n'est pas demarre (attendre 'Engine running')"
if (-not (Test-Path "$env:USERPROFILE\.wslconfig")) {
    Write-Host "Conseil : creer $env:USERPROFILE\.wslconfig avec [wsl2] memory=5GB processors=4 (machine de 8 Go)" -ForegroundColor Yellow
}

Etape "2/7 Environnement Python 3.12"
if (-not (Test-Path ".venv\Scripts\python.exe")) {
    py -3.12 -m venv .venv
    Verifier "creation du .venv (Python 3.12 requis, commande : py -3.12)"
}
if (-not (Test-Path "requirements.txt")) { "confluent-kafka" | Set-Content -Encoding ascii requirements.txt }
& .\.venv\Scripts\python.exe -m pip install --quiet -r requirements.txt
Verifier "installation des dependances Python (requirements.txt)"
$py = ".\.venv\Scripts\python.exe"

Etape "3/7 Paquets Python des images Docker (telecharges depuis Windows, plus fiable que dans Docker)"
New-Item -ItemType Directory -Force infra\spark\wheels | Out-Null
New-Item -ItemType Directory -Force infra\airflow\wheels | Out-Null
if (-not (Get-ChildItem infra\spark\wheels -Filter "pyspark-4.1.0*.whl" -ErrorAction SilentlyContinue)) {
    & $py -m pip wheel "pyspark==4.1.0" -w infra\spark\wheels
    Verifier "telechargement de PySpark"
}
if (-not (Get-ChildItem infra\spark\wheels -Filter "cassandra_driver*.whl" -ErrorAction SilentlyContinue)) {
    & $py -m pip download cassandra-driver --only-binary=:all: --platform manylinux2014_x86_64 --python-version 3.12 -d infra\spark\wheels
    Verifier "telechargement de cassandra-driver"
}
if (-not (Get-ChildItem infra\spark\wheels -Filter "numpy*.whl" -ErrorAction SilentlyContinue)) {
    & $py -m pip download numpy --only-binary=:all: --platform manylinux2014_x86_64 --python-version 3.12 --implementation cp -d infra\spark\wheels
    Verifier "telechargement de numpy (MLlib)"
}
if (-not $SansAirflow) {
    $contraintes = "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt"
    if (-not (Get-ChildItem infra\airflow\wheels -Filter "apache_airflow-3.3.2*.whl" -ErrorAction SilentlyContinue)) {
        & $py -m pip download "apache-airflow==3.3.2" apache-airflow-providers-standard --constraint $contraintes --only-binary=:all: --platform manylinux2014_x86_64 --platform manylinux_2_28_x86_64 --python-version 3.12 --implementation cp -d infra\airflow\wheels
        Verifier "telechargement d'Airflow"
        # uvloop est un paquet Linux : pip, qui evalue les conditions depuis Windows, l'ignore sans prevenir.
        & $py -m pip download uvloop --constraint $contraintes --only-binary=:all: --platform manylinux2014_x86_64 --platform manylinux_2_28_x86_64 --python-version 3.12 --implementation cp -d infra\airflow\wheels
        Verifier "telechargement d'uvloop"
    }
}

Etape "4/7 Images Docker"
docker build -t paytanja-spark infra\spark
Verifier "build de l'image paytanja-spark"
if (-not $SansAirflow) {
    docker build -t paytanja-airflow infra\airflow
    Verifier "build de l'image paytanja-airflow"
}

Etape "5/7 Kafka (3 brokers) et topics"
Push-Location infra
docker compose --profile kafka up -d
$code = $LASTEXITCODE
Pop-Location
if ($code -ne 0) { throw "ECHEC : docker compose (Kafka)" }
$topics = "/opt/kafka/bin/kafka-topics.sh"
$pret = $false
for ($i = 0; $i -lt 40; $i++) {
    docker exec kafka-1 $topics --bootstrap-server kafka-1:19092 --list *> $null
    if ($LASTEXITCODE -eq 0) { $pret = $true; break }
    Start-Sleep -Seconds 5
}
if (-not $pret) { throw "ECHEC : Kafka ne repond pas apres 200 s" }
docker exec kafka-1 $topics --bootstrap-server kafka-1:19092 --create --if-not-exists --topic transactions --partitions 6 --replication-factor 3 --config min.insync.replicas=2
Verifier "creation du topic transactions"
docker exec kafka-1 $topics --bootstrap-server kafka-1:19092 --create --if-not-exists --topic alertes --partitions 3 --replication-factor 3 --config min.insync.replicas=2
Verifier "creation du topic alertes"

Etape "6/7 Cassandra (1 noeud) et schema"
Push-Location infra
docker compose --profile cassandra up -d cassandra-1
$code = $LASTEXITCODE
Pop-Location
if ($code -ne 0) { throw "ECHEC : docker compose (Cassandra)" }
$pret = $false
for ($i = 0; $i -lt 60; $i++) {
    $etat = docker exec cassandra-1 nodetool status 2>$null
    if ($etat -match "^UN") {
        docker exec cassandra-1 cqlsh -e "DESCRIBE KEYSPACES" *> $null
        if ($LASTEXITCODE -eq 0) { $pret = $true; break }
    }
    Start-Sleep -Seconds 5
}
if (-not $pret) { throw "ECHEC : Cassandra ne repond pas apres 300 s" }
Get-Content infra\cassandra\schema.cql | docker exec -i cassandra-1 cqlsh
Verifier "creation du schema Cassandra"

Etape "7/7 Airflow (base de metadonnees)"
if (-not $SansAirflow) {
    & .\scripts\airflow.ps1 airflow db migrate
    Verifier "airflow db migrate"
} else {
    Write-Host "Airflow ignore (-SansAirflow)"
}

Write-Host ""
Write-Host "Installation terminee. Suite : voir le README (section Utilisation)." -ForegroundColor Green
Write-Host "  Terminal 1 : .\scripts\streaming.ps1"
Write-Host "  Terminal 2 : .\scripts\producteur.ps1"