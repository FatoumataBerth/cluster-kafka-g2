
# ==========================================================
# GROUPE 2 - PROJET CLUSTER KAFKA
# Consultation des messages archivés dans SQLite
# ==========================================================

import sqlite3
import json

from consumers.c5_archivage import DB_PATH


def decoder_donnee(donnee):

    if donnee is None:
        return None

    if isinstance(donnee, bytes):

        try:
            donnee = donnee.decode("utf-8")

        except UnicodeDecodeError:
            return donnee.hex()

    try:
        return json.loads(donnee)

    except (json.JSONDecodeError, TypeError):
        return donnee


def main():

    # Vérification de l'existence de la base
    if not DB_PATH.exists():

        print("La base d'archivage n'existe pas encore.")
        print(f"Chemin attendu : {DB_PATH}")

        return

    # Connexion SQLite en lecture seule
    conn = sqlite3.connect(
        DB_PATH.resolve().as_uri() + "?mode=ro",
        uri=True
    )

    conn.row_factory = sqlite3.Row

    try:

        # Nombre total de messages
        total = conn.execute(
            "SELECT COUNT(*) FROM archives"
        ).fetchone()[0]

        print("=" * 60)
        print("STATISTIQUES DES MESSAGES ARCHIVÉS")
        print("=" * 60)

        print(f"Base SQLite : {DB_PATH}")
        print(f"Nombre total de messages : {total}")

        # Répartition des messages par topic
        statistiques = conn.execute("""
            SELECT
                topic,
                COUNT(*) AS nombre
            FROM archives
            GROUP BY topic
            ORDER BY topic
        """).fetchall()

        print("\nRÉPARTITION PAR TOPIC")

        for ligne in statistiques:

            print(
                f"{ligne['topic']} : "
                f"{ligne['nombre']} message(s)"
            )

        # Répartition par topic et partition
        partitions = conn.execute("""
            SELECT
                topic,
                partition_id,
                COUNT(*) AS nombre
            FROM archives
            GROUP BY topic, partition_id
            ORDER BY topic, partition_id
        """).fetchall()

        print("\nRÉPARTITION PAR PARTITION")

        for ligne in partitions:

            print(
                f"Topic : {ligne['topic']} | "
                f"Partition : {ligne['partition_id']} | "
                f"Messages : {ligne['nombre']}"
            )

        # Consultation des messages
        messages = conn.execute("""
            SELECT *
            FROM archives
            ORDER BY id DESC
            LIMIT 20
        """).fetchall()

        print("\n20 DERNIERS MESSAGES ARCHIVÉS")

        for message in messages:

            print("-" * 60)

            print(f"ID : {message['id']}")
            print(f"Topic : {message['topic']}")
            print(f"Partition : {message['partition_id']}")
            print(f"Offset : {message['kafka_offset']}")

            print(
                "Clé :",
                decoder_donnee(message["message_key"])
            )

            print(
                "Contenu :",
                json.dumps(
                    decoder_donnee(message["message_value"]),
                    ensure_ascii=False,
                    indent=4
                )
            )

            print(
                f"Date d'archivage : "
                f"{message['date_archivage']}"
            )

        # Vérification des doublons
        doublons = conn.execute("""
            SELECT
                topic,
                partition_id,
                kafka_offset,
                COUNT(*) AS nombre
            FROM archives
            GROUP BY topic, partition_id, kafka_offset
            HAVING COUNT(*) > 1
        """).fetchall()

        print("\nCONTRÔLE DES DOUBLONS")
        print(f"Nombre de groupes en doublon : {len(doublons)}")

    except sqlite3.Error as erreur:

        print(f"Erreur SQLite : {erreur}")

    finally:

        conn.close()

        print("\nConnexion SQLite fermée.")


if __name__ == "__main__":

    main()
