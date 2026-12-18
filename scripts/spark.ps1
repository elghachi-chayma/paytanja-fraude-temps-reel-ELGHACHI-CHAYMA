# Lance un job Spark batch. Exemple : .\scripts\spark.ps1 batch/silver_transactions.py --date 2026-12-17
# Le streaming doit etre arrete : le catalogue Iceberg "hadoop" n'accepte qu'un ecrivain a la fois.
Set-Location (Split-Path -Parent $PSScriptRoot)
docker run --rm --network infra_default -m 1500m -v "${PWD}:/app" -v ivy-cache:/root/.ivy2.5.2 -v paytanja-warehouse:/warehouse -w /app paytanja-spark python @args
