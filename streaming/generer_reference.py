"""Genere reference/moyennes_cartes.csv, ou reference/moyennes_cartes_pseudo.csv avec --pseudo.
Amorcage uniquement : en production, la moyenne vient de Gold, calculee sur les donnees deja pseudonymisees."""
import argparse, csv, os, sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "producteur")))
import producteur

parser = argparse.ArgumentParser()
parser.add_argument("--pseudo", action="store_true")
args = parser.parse_args()

if args.pseudo and not producteur.SECRET:
    sys.exit("PAYTANJA_SECRET non defini.")

nom = "reference/moyennes_cartes_pseudo.csv" if args.pseudo else "reference/moyennes_cartes.csv"
os.makedirs("reference", exist_ok=True)
with open(nom, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["carte_id", "moyenne_carte"])
    for carte, profil in producteur.CARTES.items():
        w.writerow([producteur.pseudonymiser(carte) if args.pseudo else carte, profil["moyenne"]])
print(len(producteur.CARTES), "cartes ecrites dans", nom)