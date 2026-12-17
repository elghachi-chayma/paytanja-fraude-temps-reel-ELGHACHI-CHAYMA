# Resultats de l'evaluation (etape 8)

Verite terrain : champ fraude_injectee (jamais utilise par les regles). Script : evaluation/evaluer_regles.py.

## Run A : avec incidents (arrets et redemarrages du streaming), 2026-12-16 08:43 -> 21:19 UTC
60 752 transactions evaluees, 2 135 fraudes injectees.

| Regle | Unite | Positifs | Detectes | Alertes (fausses) | Precision | Rappel | Latence p50 / p95 |
|---|---|---|---|---|---|---|---|
| montant_anormal | transaction | 298 | 289 | 289 (0) | 100,0 % | 97,0 % | 2,46 s / 1754 s |
| rafale | episode | 265 | 216 | 1269 (1) | 99,9 % | 81,5 % | 2,18 s / 1703 s |

Rafale, rappel strict par transaction : 783 / 1837 = 42,6 %. Delai median episode -> 1re alerte : 6,48 s.
Alertes emises en moins de 5 s : 65,4 % (montant), 84,4 % (rafale).

## Run B : court, sans redemarrage, 2026-12-17 07:05:26 -> 07:06:19 UTC
1 357 transactions evaluees, 37 fraudes injectees. Faible effectif : les rappels de 100 % ne sont pas significatifs.

| Regle | Unite | Positifs | Detectes | Alertes (fausses) | Precision | Rappel | Latence p50 / p95 |
|---|---|---|---|---|---|---|---|
| montant_anormal | transaction | 9 | 9 | 9 (0) | 100,0 % | 100,0 % | 3,28 s / 11,71 s |
| rafale | episode | 4 | 4 | 15 (0) | 100,0 % | 100,0 % | 3,38 s / 6,82 s |

Rafale, rappel strict par transaction : 11 / 28 = 39,3 %. Delai median episode -> 1re alerte : 9,02 s.
Alertes emises en moins de 5 s : 66,7 % (montant), 86,7 % (rafale).
