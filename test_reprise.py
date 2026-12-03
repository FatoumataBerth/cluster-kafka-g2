
# ==========================================================
# GROUPE 2 - PROJET CLUSTER KAFKA
# Test de reprise apres interruption
# ==========================================================

import unittest
import tempfile
import json
import time

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from consumers.c5_archivage import ConsumerArchivage


class TestReprise(unittest.TestCase):

    def test_reprise_apres_interruption(self):

        with tempfile.TemporaryDirectory() as dossier:

            db_path = Path(dossier) / "reprise.db"

            with patch(
                "consumers.c5_archivage.DB_PATH",
                db_path
            ):

                message = SimpleNamespace(
                    topic="commandes",
                    partition=0,
                    offset=0,
                    key=b"CMD001",
                    value=json.dumps({
                        "id": "CMD001",
                        "montant": 15000
                    }).encode("utf-8"),
                    timestamp=int(time.time() * 1000)
                )

                # Premier consommateur
                consumer1 = ConsumerArchivage()
                consumer1.init_database()

                try:

                    consumer1.process_message(message)

                    print("\nPremier archivage reussi.")

                    # Simulation d'une interruption
                    # avant validation de l'offset

                    print("Interruption simulee avant commit.")

                finally:

                    consumer1.conn.close()

                # Redemarrage du consommateur
                consumer2 = ConsumerArchivage()
                consumer2.init_database()

                try:

                    print("Redemarrage du consommateur.")

                    # Retraitement du meme message
                    consumer2.process_message(message)

                    total = consumer2.conn.execute(
                        "SELECT COUNT(*) FROM archives"
                    ).fetchone()[0]

                    self.assertEqual(total, 1)

                    print(f"Messages conserves : {total}")
                    print("Aucun doublon enregistre.")

                finally:

                    consumer2.conn.close()


if __name__ == "__main__":

    unittest.main(verbosity=2)
