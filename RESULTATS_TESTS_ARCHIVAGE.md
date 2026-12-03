# GROUPE 2 — PROJET CLUSTER KAFKA
## Rapport de validation technique — ConsumerBase et C5 Archivage

**Date :** 3 décembre 2026  
**Composants :** `consumer_base.py` et `c5_archivage.py`

## 1. Objectif

Valider le fonctionnement du consommateur de base et du système d'archivage SQLite, notamment en matière de fiabilité, de persistance des données, de gestion des offsets, d'idempotence et de tolérance aux pannes.

## 2. Environnement technique

- Python 3.14.7
- Apache Kafka 4.4.0
- kafka-python 3.0.13
- Docker Desktop et Docker Compose
- Architecture KRaft
- Trois brokers Kafka
- SQLite
- Facteur de réplication : 3
- Nombre minimal de répliques synchronisées : 2
- Topics de test : commandes et paiements

## 3. Résultats des tests unitaires

Les 13 tests unitaires exécutés ont été validés avec succès.

Ces tests couvrent notamment :

- La création de la base SQLite.
- Le décodage des messages JSON.
- L'insertion et la persistance des données.
- La prévention des doublons Kafka.
- La gestion des partitions et des offsets.
- La validation des offsets après archivage.
- L'absence de validation des offsets en cas d'erreur de traitement.
- La reprise après réouverture de la base.

Taux de réussite : 100 %.

## 4. Test d'intégration Kafka

Une première production de dix messages a été réalisée :

| Topic | Messages produits | Messages archivés |
|---|---:|---:|
| commandes | 5 | 5 |
| paiements | 5 | 5 |
| Total | 10 | 10 |

Le taux d'archivage observé est de 100 %, sans perte ni doublon Kafka.

## 5. Test d'idempotence

Les dix messages initialement archivés ont été consommés une nouvelle fois à partir d'un autre groupe de consommation.

La contrainte d'unicité fondée sur la combinaison du topic, de la partition et de l'offset a empêché leur insertion répétée.

Résultats :

- Messages rejoués : 10.
- Nouveaux doublons insérés : 0.
- Nombre de messages conservés : 10.

## 6. Test de tolérance aux pannes

Le broker Kafka-3 a volontairement été arrêté afin d'évaluer la continuité du service.

Dix nouveaux messages ont été produits et archivés pendant son indisponibilité.

| Indicateur | Avant la panne | Pendant la panne | Après récupération |
|---|---:|---:|---:|
| Brokers accessibles | 3 | 2 | 3 |
| Partitions | 56 | 56 | 56 |
| Répliques synchronisées | 168 | 112 | 168 |
| Synchronisation | 100 % | 66,67 % | 100 % |
| Partitions dégradées | 0 | 56 | 0 |
| Partitions sans leader | 0 | 0 | 0 |
| Messages archivés | 10 | 20 | 20 |
| Doublons Kafka | 0 | 0 | 0 |

Les 56 partitions comprennent les six partitions métier et les cinquante partitions du topic interne `__consumer_offsets`.

Le cluster a maintenu la disponibilité des partitions et permis la poursuite de la production et de l'archivage.

## 7. Récupération du cluster

Après le redémarrage de Kafka-3, les 168 répliques ont retrouvé leur état synchronisé.

Les vingt messages archivés ont été conservés et aucune partition dégradée n'a été observée.

## 8. Validation finale des offsets

| Topic | Partition | Current offset | Log end offset | LAG |
|---|---:|---:|---:|---:|
| commandes | 0 | 2 | 2 | 0 |
| commandes | 1 | 4 | 4 | 0 |
| commandes | 2 | 4 | 4 | 0 |
| paiements | 0 | 2 | 2 | 0 |
| paiements | 1 | 4 | 4 | 0 |
| paiements | 2 | 4 | 4 | 0 |

Le LAG nul sur l'ensemble des partitions métier confirme que le groupe de consommation a validé ses offsets jusqu'à la fin des journaux Kafka.

## 9. Justification des choix techniques

- **Classe abstraite ConsumerBase :** mutualisation du fonctionnement commun des consommateurs.
- **Héritage :** spécialisation des traitements selon les besoins métier.
- **SQLite :** stockage local persistant, léger et simple à déployer.
- **Commit manuel :** validation des offsets après réussite du traitement.
- **Contrainte UNIQUE :** prévention des insertions répétées lors du rejeu.
- **Mode WAL :** amélioration de la coexistence des opérations de lecture et d'écriture.
- **Réplication Kafka :** maintien de la disponibilité des données lors de l'indisponibilité d'un broker.
- **Variables d'environnement :** configuration flexible des composants.

## 10. Limites et perspectives

Les tests ont été réalisés dans un environnement local avec un volume limité de messages.

Les scénarios suivants restent à approfondir :

- Tests de charge avec un volume important de données.
- Arrêt brutal du consommateur pendant une transaction.
- Indisponibilité simultanée de plusieurs brokers.
- Défaillance de la machine hôte.
- Sauvegarde et restauration de SQLite.
- Harmonisation des topics avec les autres composants du projet.
- Correction des avertissements de dépréciation du producteur de test.

La stratégie de consommation repose sur une livraison au moins une fois (At-least-once), associée à un archivage idempotent. Elle ne constitue pas une garantie générale de traitement Exactly-once.

## 11. Conclusion

Les résultats obtenus démontrent le bon fonctionnement de ConsumerBase et de C5 Archivage dans les scénarios expérimentaux retenus.

Le système a assuré la continuité de la consommation et de l'archivage malgré l'indisponibilité d'un broker Kafka. La récupération complète du cluster, l'absence de perte observée, la prévention des doublons Kafka et la validation des offsets confirment la pertinence des choix techniques effectués.

La contribution est validée individuellement et prête pour la phase d'intégration collective.