# PayTanja : détection de fraude en temps réel

![Architecture du pipeline PayTanja](docs/architecture.png)

Mini-projet *Master Sécurité IT et Big Data*, FST Tanger. Encadrant : Pr. ZILI HASSAN.
Auteures : EL GHACHI CHAYMA.

Pipeline de détection de fraude bancaire : Kafka (ingestion) → Spark Structured Streaming (règles temps réel)
→ Cassandra (dernières transactions par carte) et Iceberg (lakehouse Bronze/Silver/Gold) → Airflow (batch quotidien).

## Architecture

```mermaid
flowchart LR
    P\\\[Producteur Python] -->|transactions, clé carte\\\_id| K\\\[(Kafka 3 brokers)]
    K --> S\\\[Spark Structured Streaming]
    S -->|alertes| K2\\\[(topic alertes)]
    S --> C\\\[(Cassandra : 20 dernières tx / carte)]
    S -->|MERGE sur tx\\\_id| B\\\[(Iceberg Bronze)]
    K2 --> B2\\\[(Bronze alertes)]
    B --> SI\\\[(Silver)] --> G\\\[(Gold)]
    B2 --> SI
    A\\\[Airflow DAG quotidien] -.-> B2
    K2 --> D\\\[Dashboard Streamlit]
```

## Installation (une commande)

Prérequis : Windows 11, PowerShell 5.1, Docker Desktop démarré, Python 3.12 (`py -3.12`), Git, 8 Go de RAM
(conseillé : fichier `%USERPROFILE%\\\\.wslconfig` avec `\\\[wsl2]` et `memory=5GB`).

```powershell
git clone https://github.com/elghachi-chayma/paytanja-fraude-temps-reel-ELGHACHI-CHAYMA.git
cd paytanja-fraude-temps-reel-ELGHACHI-CHAYMA
powershell -ExecutionPolicy Bypass -File .\\\\install.ps1
```

Le script crée le `.venv`, télécharge les paquets des images, construit les images Docker, démarre Kafka (3 brokers)
et Cassandra, crée les topics et le schéma, puis initialise Airflow. Il est idempotent (option `-SansAirflow` pour
ignorer Airflow).

## Utilisation

Une commande par fenêtre PowerShell, dans le dossier du projet (le `.venv` activé pour le producteur) :

```powershell
.\\\\scripts\\\\streaming.ps1       # détection temps réel (options : -Bonus, -Pseudo)
.\\\\scripts\\\\producteur.ps1      # \\\~25 transactions/s avec fraudes injectées (options : --bonus, --pseudo)
```

Arrêt de Spark : **un seul** Ctrl+C, puis attendre `Arret propre termine.` .

Pipeline batch (Airflow, sans scheduler : `dags test`) :

```powershell
.\\\\scripts\\\\airflow.ps1 airflow dags test pipeline\\\_paytanja 2026-12-20
```

Contrôles, évaluation et dashboard (Spark streaming arrêté pour les jobs batch) :

```powershell
.\\\\scripts\\\\spark.ps1 streaming/verifier\\\_bronze.py     # Bronze sans doublon
.\\\\scripts\\\\spark.ps1 evaluation/evaluer\\\_regles.py     # précision / rappel (arguments : voir l'en-tête du script)
.\\\\scripts\\\\spark.ps1 evaluation/evaluer\\\_bonus.py --debut "AAAA-MM-JJ hh:mm:ss" --fin "AAAA-MM-JJ hh:mm:ss"
.\\\\scripts\\\\spark.ps1 evaluation/score\\\_mllib.py        # score MLlib sur Silver
streamlit run dashboard\\\\app.py                       # dashboard temps réel (lit le topic alertes)
```

Mode pseudonymisé : définir `$env:PAYTANJA\\\_SECRET` dans chaque fenêtre concernée (même valeur partout), générer
`python streaming\\\\generer\\\_reference.py --pseudo`, puis lancer `.\\\\scripts\\\\streaming.ps1 -Bonus -Pseudo` et
`.\\\\scripts\\\\producteur.ps1 --bonus --pseudo`. Le secret ne doit jamais être commité.

Réinitialisation : après un `docker compose down`, Kafka perd ses topics. Relancer `.\\\\install.ps1`, puis
`docker volume rm spark-checkpoints` avant de redémarrer Spark.

## Choix techniques justifiés

|Composant|Choix|Justification|
|-|-|-|
|Kafka|3 brokers KRaft, topic `transactions` : 6 partitions, RF 3, clé `carte\\\_id`, `min.insync.replicas=2`|Les transactions d'une carte restent ordonnées dans une partition ; la perte d'un broker est tolérée sans perte de données.|
|Producteur|`acks=all`, idempotence|Aucune perte ni doublon à l'envoi.|
|Spark|Structured Streaming, `local\\\[2]`, déclenchement 1 s|Tient dans 8 Go ; latence cible < 5 s.|
|Règle 1|Montant > 10 × moyenne de la carte (jointure flux–table statique)|La moyenne vient de la couche Gold (repli sur un CSV).|
|Règle 2|Plus de 5 transactions par carte en 1 min (fenêtre glissante, heure d'événement, watermark 30 s)|Le watermark borne l'état et tolère les retards.|
|Cassandra|Clé `((carte\\\_id), ts DESC, tx\\\_id)`, TTL 7 jours, keyspace `{'dc\\\_tanger': 1}`|Lecture « 20 dernières transactions » dans une seule partition. En production : RF = 3 et `LOCAL\\\_QUORUM` (R + W = 4 > 3).|
|Bronze|Iceberg, `foreachBatch` + `MERGE` sur `tx\\\_id`, checkpoint|Pas de doublon après redémarrage.|
|Airflow|DAG quotidien Bronze → Silver → contrôle qualité bloquant → Gold|Une donnée invalide n'atteint jamais Gold.|

## Bonus réalisés et résultats

Bonus : (1) règles `voyage\\\_impossible` et `commercant\\\_risque`, (2) pseudonymisation HMAC-SHA256 de `carte\\\_id`,
(3) dashboard Streamlit temps réel, (4) score MLlib (régression logistique) sur Silver.

* Règles obligatoires : `evaluation/RESULTATS.md` (précision, rappel, latence, analyse critique).
* Règles bonus : `evaluation/RESULTATS\\\_BONUS.md` (`commercant\\\_risque` : précision 100 %, rappel 100 % ;
`voyage\\\_impossible` : précision 45,8 %, rappel 100 %).
* MLlib : précision 52,3 %, rappel 85,4 %, AUC ROC 0,95 sur un test chronologique (30 % les plus récents).

## Pseudonymisation et loi 09-08

`carte\\\_id` est remplacé à la source par `P` suivi de 16 caractères d'un HMAC-SHA256 (secret `PAYTANJA\\\_SECRET`, variable
d'environnement, jamais dans le dépôt). La loi marocaine n° 09-08 protège les personnes physiques à l'égard du traitement
des données à caractère personnel (art. 1 : définitions ; art. 3 : qualité et finalité des données ; art. 12 : droits de la
personne concernée ; art. 23 : sécurité des traitements). La pseudonymisation réduit le risque mais ne rend pas les données
anonymes : celui qui détient le secret peut ré-identifier les cartes, donc la loi continue de s'appliquer. Cette note
n'est pas un avis juridique.

## Limites connues

* Spark 4.1.0 : après un arrêt brutal (Ctrl+C répété, `docker rm -f`, coupure), la reprise d'un micro-lot interrompu peut
lever un `NullPointerException` dans `KafkaMicroBatchStream.metrics`. Atténuation : arrêt propre
(`streaming/arret\\\_propre.py`) ; si le checkpoint est corrompu, `docker volume rm spark-checkpoints` (Bronze reste correct
grâce au `MERGE`).
* Catalogue Iceberg Hadoop local : un seul écrivain à la fois (Spark streaming arrêté pour lancer les jobs batch).
* Données synthétiques : la vérité terrain vient de notre générateur, donc les mesures sont optimistes.
* `voyage\\\_impossible` génère des alertes supplémentaires sur les transactions qui suivent la fraude (précision 45,8 %).
* Latence : la cible de 5 s n'est pas tenue pour toutes les alertes (voir les fichiers de résultats).
* Pseudonymisation appliquée à la source : les données écrites avant son activation restent en clair.
* Le score MLlib reprend en partie les mêmes signaux que les règles et apprend nos scénarios injectés : il ne prouve rien
sur de la vraie fraude.

