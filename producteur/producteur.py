"""Producteur PayTanja : simule l'application de paiement et injecte des fraudes connues.

Usage : python producteur\\producteur.py [--bonus] [--pseudo] [--taux-fraude 0.01]
Le champ fraude_injectee sert UNIQUEMENT a l'evaluation, jamais aux regles.
--pseudo : carte_id est remplace a la source par un pseudonyme HMAC-SHA256 (cle dans PAYTANJA_SECRET).
"""
import argparse, hashlib, heapq, hmac, itertools, json, math, os, random, sys, time, uuid
from collections import Counter
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP = "localhost:9092,localhost:9094,localhost:9095"
TOPIC = "transactions"
CADENCE = 0.04                      # un tour toutes les 40 ms = environ 25 tx/s (>= 20 exige)

VILLES = {
    "Tanger": (35.7595, -5.8340), "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416), "Fès": (34.0181, -5.0078),
    "Marrakech": (31.6295, -7.9811), "Agadir": (30.4278, -9.5981),
}
COMMERCANTS = [f"M{i:03d}" for i in range(1, 101)]
LISTE_SURVEILLANCE = COMMERCANTS[-4:]        # M097 a M100 (bonus "commercant a risque")
COMMERCANTS_NORMAUX = COMMERCANTS[:-4]

# Profil des 500 cartes fixe (graine 42) : meme ville et meme moyenne a chaque lancement,
# ce qui permet de calculer une moyenne par carte stable dans Gold.
_rng = random.Random(42)
CARTES = {f"C{i:04d}": {"ville": _rng.choice(list(VILLES)),
                        "moyenne": round(_rng.uniform(80, 600), 2)} for i in range(1, 501)}

# Pseudonymisation (bonus) : active par --pseudo. La cle n'est jamais dans le depot.
PSEUDO = False
SECRET = os.getenv("PAYTANJA_SECRET", "")


def pseudonymiser(carte_id):
    """Pseudonyme stable : HMAC-SHA256(cle secrete, carte_id), tronque a 16 caracteres hexadecimaux."""
    return "P" + hmac.new(SECRET.encode(), carte_id.encode(), hashlib.sha256).hexdigest()[:16]


def distance_km(a, b):
    (la1, lo1), (la2, lo2) = VILLES[a], VILLES[b]
    p1, p2 = math.radians(la1), math.radians(la2)
    h = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lo2 - lo1) / 2) ** 2)
    return 2 * 6371 * math.asin(math.sqrt(h))


def maintenant():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


stats = Counter()


def rapport(err, msg):
    if err is None:
        stats["ok"] += 1
    else:
        stats["erreur"] += 1
        print("Échec de livraison :", err)


def construire(carte_id, ville, montant, commercant, fraude=None):
    lat, lon = VILLES[ville]
    cid = pseudonymiser(carte_id) if PSEUDO else carte_id
    return {"tx_id": str(uuid.uuid4()), "carte_id": cid, "ville": ville,
            "lat": lat, "lon": lon, "commercant_id": commercant,
            "montant": round(montant, 2), "ts": maintenant(), "fraude_injectee": fraude}


def envoyer(producteur, **kw):
    tx = construire(**kw)
    producteur.produce(TOPIC, key=tx["carte_id"], value=json.dumps(tx), callback=rapport)
    stats["envoyes"] += 1
    if tx["fraude_injectee"]:
        stats["fraude_" + tx["fraude_injectee"]] += 1


def tx_normale(carte_id):
    p = CARTES[carte_id]
    m = p["moyenne"]
    montant = min(max(random.gauss(m, 0.3 * m), 0.2 * m), 3 * m)   # jamais > 3x la moyenne
    return dict(carte_id=carte_id, ville=p["ville"], montant=montant,
                commercant=random.choice(COMMERCANTS_NORMAUX))


def main():
    global PSEUDO
    parser = argparse.ArgumentParser()
    parser.add_argument("--bonus", action="store_true", help="injecter aussi voyage impossible et commercant a risque")
    parser.add_argument("--pseudo", action="store_true", help="pseudonymiser carte_id a la source (HMAC-SHA256)")
    parser.add_argument("--taux-fraude", type=float, default=0.01, help="probabilite d'injection par tour")
    args = parser.parse_args()
    if args.pseudo:
        if not SECRET:
            sys.exit("PAYTANJA_SECRET non defini : definir la cle avant de lancer avec --pseudo.")
        PSEUDO = True
    scenarios = ["montant_anormal", "rafale"] + (["voyage_impossible", "commercant_risque"] if args.bonus else [])

    producteur = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 20,
        "delivery.timeout.ms": 30000,
    })
    en_attente, seq = [], itertools.count()      # transactions differees (rafale, voyage)
    ordre, dernier_rapport = [], time.time()

    def differer(delai, **kw):
        heapq.heappush(en_attente, (time.time() + delai, next(seq), kw))

    def injecter():
        carte = random.choice(list(CARTES))
        p = CARTES[carte]
        scenario = random.choice(scenarios)
        base = tx_normale(carte)
        if scenario == "montant_anormal":        # plus de 10 fois la moyenne de la carte
            base["montant"] = p["moyenne"] * random.uniform(12, 20)
            envoyer(producteur, fraude=scenario, **base)
        elif scenario == "rafale":               # 7 transactions en 18 secondes
            for i in range(7):
                differer(i * 3, fraude=scenario, **tx_normale(carte))
        elif scenario == "voyage_impossible":    # 2 villes a plus de 300 km, 20 s d'ecart
            envoyer(producteur, **base)
            loin = [v for v in VILLES if distance_km(p["ville"], v) > 300]
            differer(20, fraude=scenario, **{**base, "ville": random.choice(loin)})
        elif scenario == "commercant_risque":
            base["commercant"] = random.choice(LISTE_SURVEILLANCE)
            envoyer(producteur, fraude=scenario, **base)

    print(f"Producteur démarré (scénarios : {scenarios}, pseudonymisation : {'OUI' if PSEUDO else 'non'}). Ctrl+C pour arrêter.")
    try:
        while True:
            debut = time.time()
            if not ordre:                         # tour de table : chaque carte ~1 fois / 20 s,
                ordre = list(CARTES)              # donc jamais plus de 3-4 tx/minute en trafic normal
                random.shuffle(ordre)
            envoyer(producteur, **tx_normale(ordre.pop()))
            if random.random() < args.taux_fraude:
                injecter()
            while en_attente and en_attente[0][0] <= time.time():
                envoyer(producteur, **heapq.heappop(en_attente)[2])
            producteur.poll(0)
            if time.time() - dernier_rapport > 10:
                print(dict(stats))
                dernier_rapport = time.time()
            time.sleep(max(0, CADENCE - (time.time() - debut)))
    except KeyboardInterrupt:
        producteur.flush(30)
        print("Arrêt. Bilan :", dict(stats))


if __name__ == "__main__":
    main()