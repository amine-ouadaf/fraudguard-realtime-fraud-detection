# Évaluation des approches de détection

Période testée : steps 501 à 743. `isFraud` est utilisé uniquement pour les métriques.
Les règles ne consultent ni `isFraud` ni `isFlaggedFraud`.

Transactions : 300,813 · Fraudes : 2,652

Règles : compte vidé, plafond 10 000 000, heures simulées 2–5 et au moins cinq
`TRANSFER`/`CASH_OUT` vers le même destinataire dans la même heure.
Modèle : régression logistique pondérée, score seuil 0.50.
Combinaison : alerte si la règle OU le modèle prédit une fraude.

## Règles seules

| Mesure | Résultat |
|---|---:|
| Précision | 83.36 % |
| Rappel | 99.74 % |
| F1 | 90.82 % |
| Exactitude | 99.8221 % |

| Matrice de confusion | Prédit fraude | Prédit normal |
|---|---:|---:|
| Fraude réelle | 2,645 | 7 |
| Transaction normale | 528 | 297,633 |

## Modèle seul

| Mesure | Résultat |
|---|---:|
| Précision | 99.92 % |
| Rappel | 99.70 % |
| F1 | 99.81 % |
| Exactitude | 99.9967 % |

| Matrice de confusion | Prédit fraude | Prédit normal |
|---|---:|---:|
| Fraude réelle | 2,644 | 8 |
| Transaction normale | 2 | 298,159 |

## Règles + modèle

| Mesure | Résultat |
|---|---:|
| Précision | 83.34 % |
| Rappel | 99.96 % |
| F1 | 90.90 % |
| Exactitude | 99.8235 % |

| Matrice de confusion | Prédit fraude | Prédit normal |
|---|---:|---:|
| Fraude réelle | 2,651 | 1 |
| Transaction normale | 530 | 297,631 |

## Limite d'interprétation

PaySim est synthétique. Le signal de compte vidé est presque propre aux fraudes dans ce jeu;
les résultats ne garantissent pas la même performance sur des transactions réelles.
