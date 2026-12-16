"""Genere reference/moyennes_cartes.csv a partir du profil des 500 cartes du producteur.
Amorcage uniquement : a l'etape 7, la moyenne viendra de la table Gold (Iceberg)."""
import csv, os, sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "producteur")))
from producteur import CARTES

os.makedirs("reference", exist_ok=True)
with open("reference/moyennes_cartes.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["carte_id", "moyenne_carte"])
    for carte, profil in CARTES.items():
        w.writerow([carte, profil["moyenne"]])
print(len(CARTES), "cartes écrites")