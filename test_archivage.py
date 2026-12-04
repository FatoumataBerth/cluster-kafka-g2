
# ==========================================================
# GROUPE 2 - PROJET CLUSTER KAFKA
# Tests unitaires de la base commune et de l'archivage
# ==========================================================

import unittest
import json
import tempfile
import sqlite3

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch, MagicMock

from consumers.consumer_base import ConsumerBase
from consumers.c5_archivage import ConsumerArchivage


class TestArchivage(unittest.TestCase):

    # ======================================================
    # INITIALISATION DE L'ENVIRONNEMENT DE TEST
    # ======================================================

    def setUp(self):

        # Création d'un environnement temporaire
        self.temp_dir = tempfile.TemporaryDirectory()

        self.db_path = (
            Path(self.temp_dir.name) / "test_archives.db"
        )

        # Remplacement temporaire du chemin SQLite
        self.patcher = patch(
            "consumers.c5_archivage.DB_PATH",
            self.db_path
        )

        self.patcher.start()

        self.addCleanup(self.temp_dir.cleanup)
        self.addCleanup(self.patcher.stop)

        self.consumer = ConsumerArchivage()

        self.consumer.init_database()

    def tearDown(self):

        if self.consumer.conn is not None:
            self.consumer.conn.close()

    # ======================================================
    # METHODES UTILITAIRES
    # ======================================================

    def creer_message(
        self,
        topic="commandes",
        partition=0,
        offset=0
    ):

        donnees = {
            "id": "CMD001",
            "montant": 25000,
            "devise": "FCFA"
        }

        return SimpleNamespace(
            topic=topic,
            partition=partition,
            offset=offset,
            key=b"CMD001",
            value=json.dumps(donnees).encode("utf-8"),
            timestamp=1700000000000
        )

    def compter_messages(self):

        return self.consumer.conn.execute(
            "SELECT COUNT(*) FROM archives"
        ).fetchone()[0]

    # ======================================================
    # TEST 1 : Création de la base SQLite
    # ======================================================

    def test_creation_database(self):

        self.assertTrue(self.db_path.exists())

    # ======================================================
    # TEST 2 : Décodage JSON
    # ======================================================

    def test_decodage_message(self):

        message = self.creer_message()

        donnees = ConsumerBase.decode_message(message)

        self.assertEqual(donnees["id"], "CMD001")
        self.assertEqual(donnees["montant"], 25000)

    # ======================================================
    # TEST 3 : Insertion d'un message
    # ======================================================

    def test_insertion_message(self):

        message = self.creer_message()

        self.consumer.process_message(message)

        self.assertEqual(self.compter_messages(), 1)

    # ======================================================
    # TEST 4 : Prévention des doublons
    # ======================================================

    def test_doublons(self):

        message = self.creer_message()

        self.consumer.process_message(message)
        self.consumer.process_message(message)

        self.assertEqual(self.compter_messages(), 1)

    # ======================================================
    # TEST 5 : Plusieurs offsets
    # ======================================================

    def test_offsets_differents(self):

        self.consumer.process_message(
            self.creer_message(offset=0)
        )

        self.consumer.process_message(
            self.creer_message(offset=1)
        )

        self.assertEqual(self.compter_messages(), 2)

    # ======================================================
    # TEST 6 : Plusieurs partitions
    # ======================================================

    def test_partitions_differentes(self):

        self.consumer.process_message(
            self.creer_message(partition=0)
        )

        self.consumer.process_message(
            self.creer_message(partition=1)
        )

        self.assertEqual(self.compter_messages(), 2)

    # ======================================================
    # TEST 7 : Plusieurs topics
    # ======================================================

    def test_topics_differents(self):

        self.consumer.process_message(
            self.creer_message(topic="commandes")
        )

        self.consumer.process_message(
            self.creer_message(topic="paiements")
        )

        self.assertEqual(self.compter_messages(), 2)

    # ======================================================
    # TEST 8 : Persistance après reconnexion
    # ======================================================

    def test_persistance(self):

        self.consumer.process_message(
            self.creer_message()
        )

        self.consumer.conn.close()

        self.consumer.init_database()

        self.assertEqual(self.compter_messages(), 1)

    # ======================================================
    # TEST 9 : Validation des offsets
    # ======================================================

    def test_validation_offset(self):

        self.consumer.consumer = MagicMock()

        message = self.creer_message(offset=10)

        self.consumer.commit_message(message)

        self.consumer.consumer.commit.assert_called_once()

        offsets = (
            self.consumer.consumer.commit
            .call_args.kwargs["offsets"]
        )

        offset_valide = next(iter(offsets.values()))

        self.assertEqual(offset_valide.offset, 11)

    # ======================================================
    # TEST 10 : Gestion des erreurs SQLite
    # ======================================================

    def test_erreur_insertion(self):

        self.consumer.conn.execute(
            "DROP TABLE archives"
        )

        self.consumer.conn.commit()

        with self.assertRaises(sqlite3.OperationalError):

            self.consumer.process_message(
                self.creer_message()
            )

    # ======================================================
    # TEST 11 : Traitement réussi avant validation
    # ======================================================

    def test_traitement_avant_commit(self):

        message = self.creer_message()

        # Simulation d'un consommateur Kafka
        kafka_mock = MagicMock()

        kafka_mock.__iter__.return_value = iter([message])

        self.consumer.consumer = kafka_mock

        # Désactivation temporaire de la connexion réelle
        with patch.object(self.consumer, "connect"):

            with patch.object(
                self.consumer,
                "process_message",
                wraps=self.consumer.process_message
            ) as traitement:

                # Vérification au moment du commit
                def verifier_commit(*args, **kwargs):

                    traitement.assert_called_once_with(message)

                    self.assertEqual(
                        self.compter_messages(), 1
                    )

                kafka_mock.commit.side_effect = verifier_commit

                ConsumerBase.run(self.consumer)

        # Vérification de la validation de l'offset
        kafka_mock.commit.assert_called_once()

    # ======================================================
    # TEST 12 : Absence de commit en cas d'erreur
    # ======================================================

    def test_absence_commit_si_erreur(self):

        message = self.creer_message()

        # Simulation d'un consommateur Kafka
        kafka_mock = MagicMock()

        kafka_mock.__iter__.return_value = iter([message])

        self.consumer.consumer = kafka_mock

        with patch.object(self.consumer, "connect"):

            # Simulation d'une erreur de traitement
            with patch.object(
                self.consumer,
                "process_message",
                side_effect=RuntimeError("Erreur simulée")
            ):

                with self.assertRaises(RuntimeError):

                    ConsumerBase.run(self.consumer)

        # Aucun offset ne doit être validé
        kafka_mock.commit.assert_not_called()

        # Le consommateur doit être correctement fermé
        kafka_mock.close.assert_called_once()


# ==========================================================
# POINT D'ENTREE DU PROGRAMME
# ==========================================================

if __name__ == "__main__":

    unittest.main(verbosity=2)
