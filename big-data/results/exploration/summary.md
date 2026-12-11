# Exploration PaySim

Généré par `big-data/batch/02_exploration.py`.

## Vue d'ensemble

| indicateur | valeur |
|---|---|
| transactions | 6 362 620 |
| fraudes | 8 213 |
| non_fraudes | 6 354 407 |
| taux_fraude_pct | 0.1291 |
| ratio_non_fraudes_par_fraude | 773.7 |
| montant_total | 1 144 392 944 759.77 |
| montant_fraude | 12 056 415 427.84 |
| part_montant_fraude_pct | 1.0535 |
| step_min | 1 |
| step_max | 743 |

## Fraudes par type

| type | transactions | fraudes | montant_total | montant_fraude | taux_fraude_pct | part_des_fraudes_pct |
|---|---|---|---|---|---|---|
| CASH_OUT | 2 237 500 | 4 116 | 394 412 995 224.50 | 5 989 202 243.83 | 0.184 | 50.12 |
| PAYMENT | 2 151 495 | 0 | 28 093 371 138.37 | 0.0 | 0.0 | 0.0 |
| CASH_IN | 1 399 284 | 0 | 236 367 391 912.46 | 0.0 | 0.0 | 0.0 |
| TRANSFER | 532 909 | 4 097 | 485 291 987 263.16 | 6 067 213 184.01 | 0.7688 | 49.88 |
| DEBIT | 41 432 | 0 | 227 199 221.28 | 0.0 | 0.0 | 0.0 |

## Règle d'origine isFlaggedFraud

| vrais_positifs | faux_positifs | faux_negatifs | vrais_negatifs | precision_pct | rappel_pct |
|---|---|---|---|---|---|
| 16 | 0 | 8 197 | 6 354 407 | 100.0 | 0.1948 |

## Comportement des soldes (TRANSFER et CASH_OUT, en % des transactions)

| comportement | non_fraudes | non_fraudes_pct | fraudes | fraudes_pct |
|---|---|---|---|---|
| compte_vide_apres | 1 180 062 | 42.7219 | 8 012 | 97.5527 |
| montant_egal_solde_emetteur | 1 | 0.0 | 8 034 | 97.8205 |
| solde_emetteur_nul_avant | 1 308 541 | 47.3732 | 41 | 0.4992 |
| erreur_solde_emetteur | 2 500 006 | 90.5079 | 45 | 0.5479 |
| soldes_destinataire_nuls | 1 706 | 0.0618 | 4 076 | 49.6286 |
| erreur_solde_destinataire | 623 597 | 22.5761 | 4 640 | 56.4958 |

## Montants (TRANSFER et CASH_OUT)

| classe | transactions | moyenne | p25 | mediane | p75 | p90 | p99 | max | pct_sup_200k | n_plafond_10M |
|---|---|---|---|---|---|---|---|---|---|---|
| non_fraude | 2 762 196 | 314115.5 | 82894.02 | 171018.81 | 305935.18 | 540818.53 | 2 585 865.36 | 92 445 516.64 | 43.1612 | 5 363 |
| fraude | 8 213 | 1 467 967.30 | 127018.14 | 440962.56 | 1 517 771.48 | 4 505 012.56 | 10 000 000.00 | 10 000 000.00 | 66.6139 | 287 |

## Activité par compte

| indicateur | valeur |
|---|---|
| emetteurs_distincts | 6 353 307 |
| emetteurs_plus_d_une_tx | 9 298 |
| emetteur_max_tx | 3 |
| destinataires_distincts | 2 722 362 |
| destinataires_plus_d_une_tx | 459 658 |
| destinataire_max_tx | 113 |
| destinataire_moy_tx | 2.34 |
| destinataires_ayant_recu_une_fraude | 8 169 |
| destinataires_ayant_recu_plusieurs_fraudes | 44 |
| fraudes_vers_marchands_M | 0 |

## Fraudes par heure de la journée

| heure | transactions | fraudes | taux_fraude_pct |
|---|---|---|---|
| 0 | 27 111 | 358 | 1.3205 |
| 1 | 9 018 | 372 | 4.1251 |
| 2 | 2 007 | 326 | 16.2431 |
| 3 | 1 241 | 274 | 22.079 |
| 4 | 1 641 | 366 | 22.3035 |
| 5 | 3 420 | 358 | 10.4678 |
| 6 | 8 988 | 328 | 3.6493 |
| 7 | 26 915 | 368 | 1.3673 |
| 8 | 283 518 | 341 | 0.1203 |
| 9 | 425 729 | 375 | 0.0881 |
| 10 | 445 992 | 324 | 0.0726 |
| 11 | 483 418 | 339 | 0.0701 |
| 12 | 468 474 | 346 | 0.0739 |
| 13 | 439 653 | 353 | 0.0803 |
| 14 | 416 686 | 341 | 0.0818 |
| 15 | 441 612 | 345 | 0.0781 |
| 16 | 439 941 | 353 | 0.0802 |
| 17 | 580 509 | 343 | 0.0591 |
| 18 | 647 814 | 342 | 0.0528 |
| 19 | 553 728 | 340 | 0.0614 |
| 20 | 247 806 | 347 | 0.14 |
| 21 | 194 555 | 351 | 0.1804 |
| 22 | 141 257 | 323 | 0.2287 |
| 23 | 71 587 | 300 | 0.4191 |
