# Lance le pipeline streaming : regles de detection + Cassandra + Iceberg Bronze.
# Option -Bonus : active aussi les regles bonus (commercant a risque, voyage impossible).
# ARRET PROPRE : appuyer UNE SEULE FOIS sur Ctrl+C, puis attendre "Arret propre termine.".
# Ne jamais faire "docker rm -f" : un arret brutal interrompt un micro-batch.
param([switch]$Bonus)
Set-Location (Split-Path -Parent $PSScriptRoot)
$options = @()
if ($Bonus) { $options = @("-e", "BONUS_REGLES=1") }
docker run --rm -it --name spark-detection --network infra_default -m 2500m @options -v "${PWD}:/app" -v ivy-cache:/root/.ivy2.5.2 -v spark-checkpoints:/checkpoints -v paytanja-warehouse:/warehouse -w /app paytanja-spark python streaming/detection.py