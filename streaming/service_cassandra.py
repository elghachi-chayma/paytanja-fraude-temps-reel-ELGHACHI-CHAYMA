"""Service Cassandra : chaque transaction est ecrite dans transactions_par_carte.
La requete servie est : les 20 dernieres transactions d'une carte (LIMIT 20).
Ecriture idempotente (meme cle primaire = meme ligne) : un rejeu ne cree pas de doublon."""
import os
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

HOTES = os.getenv("CASSANDRA_HOSTS", "cassandra-1").split(",")
_etat = {}


def _session():
    if "session" not in _etat:
        session = Cluster(HOTES, connect_timeout=20).connect("paytanja")
        insertion = session.prepare(
            "INSERT INTO transactions_par_carte (carte_id, ts, tx_id, montant, ville, commercant_id) "
            "VALUES (?, ?, ?, ?, ?, ?)")
        # LOCAL_QUORUM : valeur visee en production (RF=3). Avec RF=1 en TP, il equivaut a ONE.
        insertion.consistency_level = ConsistencyLevel.LOCAL_QUORUM
        _etat["session"], _etat["insertion"] = session, insertion
    return _etat["session"], _etat["insertion"]


def ecrire_lot(batch_df, batch_id):
    lignes = batch_df.select("carte_id", "ts", "tx_id", "montant", "ville", "commercant_id").collect()
    if not lignes:
        return
    session, insertion = _session()
    params = [(r.carte_id, r.ts, r.tx_id, r.montant, r.ville, r.commercant_id) for r in lignes]
    execute_concurrent_with_args(session, insertion, params, concurrency=50)


def demarrer_service_cassandra(transactions, checkpoints):
    return (transactions.writeStream.foreachBatch(ecrire_lot)
            .option("checkpointLocation", f"{checkpoints}/cassandra")
            .trigger(processingTime="2 seconds").start())
