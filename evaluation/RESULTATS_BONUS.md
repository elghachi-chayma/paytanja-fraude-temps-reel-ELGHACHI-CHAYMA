\# Evaluation des regles bonus



Fenetre : 2026-12-18 14:32:00 -> 14:38:30 UTC, 8 510 transactions dont 167 injectees.

Commande : `.\\scripts\\spark.ps1 evaluation/evaluer\_bonus.py --debut "2026-12-18 14:32:00" --fin "2026-12-18 14:38:30"`



| Regle | Positifs | Alertes | Fausses | Precision | Rappel | Latence p50 / p95 | < 5 s |

|---|---|---|---|---|---|---|---|

| commercant\_risque | 16 | 16 | 0 | 100 % | 100 % | 4,18 s / 9,37 s | 50 % |

| voyage\_impossible | 22 | 190 | 103 | 45,8 % | 100 % | 4,04 s / 7,60 s | 64,2 % |



\## Lecture

\- commercant\_risque : detection parfaite, mais seule la moitie des alertes passe sous la cible de 5 s

&#x20; (machine de 8 Go, regles + Cassandra + Bronze dans une meme JVM).

\- voyage\_impossible : la jointure flux-flux compare chaque transaction a toutes celles de la meme carte dans les

&#x20; 30 minutes. Apres une fraude, chaque transaction normale suivante forme une nouvelle paire impossible avec la

&#x20; transaction injectee et declenche une alerte : 22 alertes sur 190 tombent sur la transaction injectee.

&#x20; Amelioration possible : ne comparer chaque transaction qu'a la precedente de la meme carte (traitement avec etat).

\- Verite terrain = scenarios injectes par notre generateur ; les chiffres sont donc optimistes.

