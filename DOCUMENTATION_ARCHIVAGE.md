# GROUPE 2 — PROJET CLUSTER KAFKA
## Documentation technique : classe commune et consommateur C5

### 1. Objectif général

Mettre en place une architecture commune aux consommateurs Kafka et assurer l'archivage persistant des messages dans une base de données SQLite.

### 2. Module consumer_base.py

Ce module constitue la classe de base des consommateurs Kafka. Il centralise les fonctionnalités communes afin de réduire la duplication du code et de faciliter la maintenance.

Ses principales fonctionnalités sont :

- La configuration de la connexion aux brokers Kafka.
- L'abonnement aux topics.
- Le décodage des messages JSON.
- La validation manuelle des offsets.
- La gestion des erreurs.
- La fermeture des connexions.
- La définition d'une méthode abstraite de traitement des messages.

### 3. Module c5_archivage.py

Ce module hérite de la classe ConsumerBase et assure la conservation persistante des messages Kafka dans SQLite.

Les informations archivées sont notamment le topic, la partition, l'offset, la clé, le contenu du message, son timestamp Kafka et sa date d'archivage.

### 4. Justification des choix techniques

| Technologie ou méthode | Justification |
|---|---|
| Python | Simplicité, lisibilité et disponibilité des bibliothèques Kafka. |
| kafka-python | Communication entre les applications Python et Kafka. |
| Classe abstraite ABC | Standardisation du comportement des consommateurs. |
| Héritage | Réutilisation des fonctionnalités communes. |
| SQLite | Stockage persistant, léger et sans serveur supplémentaire. |
| JSON | Format structuré facilitant les échanges de données. |
| UTF-8 | Prise en charge des caractères internationaux. |
| BLOB | Conservation des données binaires originales. |
| Commit manuel | Validation des offsets après un traitement réussi. |
| Contrainte UNIQUE | Prévention des doublons. |
| WAL | Amélioration de la coexistence des opérations de lecture et d'écriture. |
| Logging | Traçabilité des opérations et des erreurs. |
| Variables d'environnement | Configuration flexible sans modification du code. |

### 5. Stratégie de fiabilité

Le consommateur adopte une stratégie de traitement de type At-least-once.

L'offset Kafka est validé uniquement après la réussite de l'archivage dans SQLite.

En cas d'interruption entre l'archivage et la validation de l'offset, le message peut être retraité. La contrainte d'unicité portant sur le topic, la partition et l'offset empêche alors son insertion répétée.

### 6. Résultats des tests

- Tests unitaires exécutés : 12.
- Tests unitaires réussis : 12.
- Messages simulés lors du premier traitement : 10.
- Messages retraités lors du deuxième traitement : 10.
- Nombre final de messages archivés : 10.
- Nombre de doublons : 0.
- Nombre de topics simulés : 2.
- Nombre de partitions simulées par topic : 3.

### 7. Limites et perspectives

Les tests locaux ont permis de valider les mécanismes d'archivage, de consultation, de persistance et de prévention des doublons.

Les tests d'intégration avec le cluster Kafka réel restent à effectuer après l'installation de Docker.

Les noms des topics et la structure des messages devront être harmonisés avec les autres composants du projet.

SQLite constitue une solution adaptée à notre prototype. Pour un système distribué à grande échelle, une base de données centralisée pourrait être envisagée.

### 8. Conclusion

L'architecture développée favorise la modularité, la réutilisation du code, la traçabilité et la fiabilité de l'archivage des messages Kafka. Les résultats des tests locaux confirment le bon fonctionnement des mécanismes étudiés.