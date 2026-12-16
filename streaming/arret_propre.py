"""Arret propre : on laisse finir les micro-batchs en cours avant d'arreter.
Un Ctrl+C brutal (cancelAllJobs de PySpark) interrompt un micro-batch dont les offsets sont deja dans le
checkpoint ; au redemarrage, Spark 4.1.0 rejoue ce batch et plante (NullPointerException dans
KafkaMicroBatchStream.metrics). Un arret entre deux micro-batchs evite ce cas."""
import signal
import threading
import time

_arret = threading.Event()


def _demander_arret(signum, frame):
    _arret.set()


def attendre_et_arreter_proprement(spark, delai_rattrapage=240):
    signal.signal(signal.SIGINT, _demander_arret)    # remplace le gestionnaire de PySpark (cancelAllJobs)
    signal.signal(signal.SIGTERM, _demander_arret)   # docker stop
    while not _arret.is_set():
        if spark.streams.awaitAnyTermination(1):     # leve une exception si une requete a echoue
            return
    print("Arret demande : fin des micro-batchs en cours...", flush=True)
    debut = time.time()
    while time.time() - debut < delai_rattrapage:
        etats = [q.status for q in spark.streams.active]
        if all((not s["isTriggerActive"]) and (not s["isDataAvailable"]) for s in etats):
            break
        time.sleep(1)
    for q in spark.streams.active:
        debut = time.time()
        while q.status["isTriggerActive"] and time.time() - debut < 120:
            time.sleep(0.2)
        q.stop()
    print("Arret propre termine.", flush=True)
