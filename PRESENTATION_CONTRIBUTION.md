# Projet Cluster Kafka — Groupe 2

## Présentation de ma contribution

## 01 / Comprendre le thème — Pourquoi Kafka ?

Transmettre des événements entre applications indépendantes.

Exemple : une commande est publiée, puis exploitée pour le chiffre d’affaires, les notifications ou l’archivage.

## 02 / Architecture cible — Deux producteurs → trois brokers → cinq consommateurs

Producteurs : commandes et paiements.

C1 chiffre d’affaires • C2 notifications • C3 fraude • C4 livraison • C5 archivage. Intégration collective à confirmer.

## 03 / Concepts essentiels — Topic • Partition • Offset

Topic : catégorie ; partition : subdivision du journal ; offset : position dans une partition.

Broker : serveur Kafka ; réplication : copies des partitions ; ISR : répliques synchronisées ; LAG : retard de consommation.

## 04 / Ma contribution — ConsumerBase et C5 Archivage

ConsumerBase : connexion, décodage, boucle de consommation, commit et fermeture.

C5 : stockage SQLite des messages et métadonnées. Outils complémentaires : diagnostic, consultation et tests.

## 05 / ConsumerBase — Mutualiser grâce à l’héritage

Classe abstraite ABC : chaque classe fille définit process_message().

Choix : éviter la duplication du code et standardiser le fonctionnement des consommateurs.

## 06 / C5 Archivage — Conserver les événements dans SQLite

Topic, partition, offset, clé, contenu original et horodatages.

SQLite : stockage persistant sans serveur dédié ; BLOB : conservation des octets ; WAL : coexistence lecture/écriture.

## 07 / Fiabilité — Traiter avant de valider

process_message(message) → commit_message(message)

Commit manuel : si le traitement échoue, l’offset n’est pas validé. UNIQUE(topic, partition_id, kafka_offset) évite les doublons lors du rejeu.

## 08 / Validation expérimentale — 13/13 tests unitaires réussis

20 messages archivés : 10 commandes et 10 paiements.

Rejeu de 10 messages : aucune insertion répétée. LAG final : 0 sur les six partitions métier.

## 09 / Tolérance aux pannes — 100 % → 66,67 % → 100 %

Répliques synchronisées : 168 → 112 → 168.

Kafka-3 arrêté : 10 nouveaux messages produits et archivés. Après redémarrage : 20 archives conservées, aucune partition sans leader.

## 10 / Bilan et limites — Contribution validée dans les scénarios testés

Code intégré dans main (PR #2) ; rapport publié sur camara.

Limites : faible volume, brokers sur une même machine, arrêt brutal du consommateur non testé. Intégration collective et fusion du rapport à confirmer.

## Architecture cible

```mermaid
flowchart TD
 P1[Commandes] --> K[Cluster Kafka : 3 brokers]
 P2[Paiements] --> K
 K --> C1[Chiffre d’affaires]
 K --> C2[Notifications]
 K --> C3[Fraude]
 K --> C4[Livraison]
 K --> C5[Archivage]
 C5 --> DB[(SQLite)]
```

## Résultats de la panne contrôlée

| Indicateur | Avant | Pendant | Après |
|---|---:|---:|---:|
| Brokers accessibles | 3 | 2 | 3 |
| Répliques synchronisées | 168 | 112 | 168 |
| Partitions sans leader | 0 | 0 | 0 |
| Archives | 10 | 20 | 20 |
| Doublons Kafka | 0 | 0 | 0 |

## Références dans le dépôt

- [ConsumerBase](consumers/consumer_base.py)
- [C5 Archivage](consumers/c5_archivage.py)
- [Documentation](DOCUMENTATION_ARCHIVAGE.md)
- [Résultats des tests](RESULTATS_TESTS_ARCHIVAGE.md)

La stratégie est At-least-once avec archivage idempotent, et non une garantie générale Exactly-once.
