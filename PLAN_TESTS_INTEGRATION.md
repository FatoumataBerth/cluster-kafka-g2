# GROUPE 2 — PLAN DE TESTS D'INTÉGRATION KAFKA

## Objectif

Vérifier le fonctionnement des modules ConsumerBase et ConsumerArchivage dans un environnement Kafka distribué composé de trois brokers.

## Scénarios de validation

| N° | Test | Résultat attendu |
|---|---|---|
| T01 | Démarrage du cluster | Trois brokers opérationnels |
| T02 | Création des topics | Topics accessibles |
| T03 | Vérification des partitions | Trois partitions par topic de test |
| T04 | Vérification de la réplication | Trois répliques par partition |
| T05 | Démarrage du consommateur C5 | Connexion réussie |
| T06 | Production de dix messages | Dix messages transmis |
| T07 | Archivage SQLite | Dix messages enregistrés dans une base initialement vide |
| T08 | Consultation des archives | Données et métadonnées accessibles |
| T09 | Redémarrage du consommateur | Reprise à partir des offsets validés |
| T10 | Retraitement des mêmes offsets | Aucun doublon |
| T11 | Arrêt d'un broker | Maintien du service sous réserve d'un quorum et d'ISR suffisants |
| T12 | Redémarrage du broker | Resynchronisation des répliques |
| T13 | Échec d'archivage | Absence de validation de l'offset concerné |
| T14 | Arrêt du consommateur | Fermeture correcte des connexions |

## Critères de validation

- Absence de perte des messages de test.
- Absence de doublons lors du retraitement des mêmes offsets.
- Persistance des données archivées.
- Reprise correcte après interruption.
- Maintien du service lors de la panne d'un broker, dans les conditions prévues.
- Compatibilité avec les autres composants du projet.

## Conclusion

La contribution sera considérée comme validée après l'exécution satisfaisante des tests d'intégration et la vérification de sa compatibilité avec les autres modules du projet.