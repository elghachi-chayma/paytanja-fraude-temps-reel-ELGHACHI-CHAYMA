"""Tableau de bord temps reel des alertes de fraude PayTanja (lit le topic Kafka 'alertes')."""
import json
import os
import threading
import time
from collections import deque

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MAX_ALERTES = 5000

st.set_page_config(page_title="PayTanja - Alertes fraude", layout="wide")


@st.cache_resource
def demarrer_consommateur():
    alertes = deque(maxlen=MAX_ALERTES)
    verrou = threading.Lock()

    def boucle():
        c = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"dashboard-{int(time.time())}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        c.subscribe(["alertes"])
        while True:
            m = c.poll(0.5)
            if m is None or m.error():
                continue
            try:
                a = json.loads(m.value())
            except ValueError:
                continue
            with verrou:
                alertes.append(a)

    threading.Thread(target=boucle, daemon=True).start()
    return alertes, verrou


alertes, verrou = demarrer_consommateur()

st.title("PayTanja : alertes de fraude en temps reel")
fenetre = st.sidebar.slider("Fenetre affichee (minutes)", 1, 60, 5)
st.sidebar.caption(f"Source : topic Kafka 'alertes' sur {BOOTSTRAP}. Rafraichissement : 2 s.")


@st.fragment(run_every=2)
def afficher():
    with verrou:
        data = list(alertes)
    if not data:
        st.info("En attente d'alertes...")
        return
    df = pd.DataFrame(data)
    df["ts_alerte"] = pd.to_datetime(df["ts_alerte"], utc=True)
    df["ts_transaction"] = pd.to_datetime(df["ts_transaction"], utc=True)
    df["latence_s"] = (df["ts_alerte"] - df["ts_transaction"]).dt.total_seconds()
    debut = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=fenetre)
    d = df[df["ts_alerte"] >= debut]
    if d.empty:
        st.warning(f"Aucune alerte dans les {fenetre} dernieres minutes.")
        return

    regles = ["montant_anormal", "rafale", "voyage_impossible", "commercant_risque"]
    colonnes = st.columns(len(regles) + 2)
    colonnes[0].metric("Alertes (fenetre)", len(d))
    for col, r in zip(colonnes[1:len(regles) + 1], regles):
        col.metric(r, int((d["regle"] == r).sum()))
    colonnes[-1].metric("Latence mediane", f"{d['latence_s'].median():.1f} s",
                        f"p95 {d['latence_s'].quantile(0.95):.1f} s", delta_color="off")

    gauche, droite = st.columns(2)
    with gauche:
        st.subheader("Alertes par regle")
        st.bar_chart(d["regle"].value_counts())
    with droite:
        st.subheader("Alertes par tranche de 10 s")
        d = d.assign(t=d["ts_alerte"].dt.floor("10s"))
        st.line_chart(d.groupby(["t", "regle"]).size().unstack(fill_value=0))

    st.subheader("20 dernieres alertes")
    st.dataframe(
        d.sort_values("ts_alerte", ascending=False).head(20)
         [["ts_alerte", "regle", "carte_id", "tx_id", "latence_s"]],
        use_container_width=True, hide_index=True)


afficher()