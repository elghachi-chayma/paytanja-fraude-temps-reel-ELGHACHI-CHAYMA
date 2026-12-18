# Lance une commande Airflow. Exemple : .\scripts\airflow.ps1 airflow dags test pipeline_paytanja 2026-12-16
Set-Location (Split-Path -Parent $PSScriptRoot)
docker run --rm --network infra_default -m 3g -v "${PWD}:/app" -v ivy-cache:/root/.ivy2.5.2 -v paytanja-warehouse:/warehouse -v airflow-home:/airflow -e AIRFLOW_HOME=/airflow -e AIRFLOW__CORE__LOAD_EXAMPLES=False -e AIRFLOW__CORE__DAGS_FOLDER=/app/dags -w /app paytanja-airflow @args
