"""DAG quotidien PayTanja : alertes -> Bronze, Bronze -> Silver, controle qualite, Silver -> Gold.
Airflow orchestre, il ne calcule pas : chaque tache lance un job Spark parametre par la date logique (ds)."""
from datetime import datetime, timedelta
from airflow.sdk import dag, task

BATCH = "/app/batch"


@dag(
    dag_id="pipeline_paytanja",
    schedule="@daily",
    start_date=datetime(2026, 12, 15),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["paytanja", "lakehouse"],
)
def pipeline_paytanja():

    @task.bash
    def alertes_vers_bronze() -> str:
        # Idempotent : MERGE sur (tx_id, regle), un rejeu n'ajoute rien.
        return f"python {BATCH}/alertes_vers_bronze.py"

    @task.bash
    def bronze_vers_silver(ds=None) -> str:
        # Idempotent : remplace uniquement les partitions du jour.
        return f"python {BATCH}/silver_transactions.py --date {ds}"

    @task.bash(retries=0)   # un controle qualite qui echoue ne doit pas etre reessaye
    def controle_qualite(ds=None) -> str:
        # Le job sort avec le code 1 si un controle echoue : la tache echoue, Gold n'est pas publie.
        return f"python {BATCH}/controle_qualite.py --date {ds}"

    @task.bash
    def silver_vers_gold(ds=None) -> str:
        # Idempotent : remplace la partition du jour et recree la table des moyennes.
        return f"python {BATCH}/gold_kpi.py --date {ds}"

    alertes_vers_bronze() >> bronze_vers_silver() >> controle_qualite() >> silver_vers_gold()


pipeline_paytanja()
