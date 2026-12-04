
# ==========================================================
# PROJET : CLUSTER KAFKA - GROUPE 2
# FICHIER : consumers/c5_archivage.py
# AUTEUR : Mohamed CAMARA
# OBJECTIF : Archivage des messages Kafka dans SQLite
# ==========================================================

import os
import sqlite3

from pathlib import Path
from datetime import datetime, timezone

from consumers.consumer_base import ConsumerBase


# ==========================================================
# 1. CONFIGURATION DE L'ARCHIVAGE
# ==========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DB_PATH = Path(
    os.getenv(
        "ARCHIVE_DB_PATH",
        str(PROJECT_ROOT / "data" / "archives.db")
    )
)

TOPICS = [
    topic.strip()
    for topic in os.getenv(
        "ARCHIVE_TOPICS",
        "commandes,paiements"
    ).split(",")
    if topic.strip()
]

GROUP_ID = os.getenv(
    "ARCHIVE_GROUP_ID",
    "groupe-archivage"
)


# ==========================================================
# 2. CLASSE DU CONSOMMATEUR C5
# ==========================================================

class ConsumerArchivage(ConsumerBase):

    """
    Consommateur spécialisé dans la conservation
    des messages Kafka dans une base SQLite.
    """

    def __init__(self):

        super().__init__(
            topics=TOPICS,
            group_id=GROUP_ID
        )

        self.conn = None


    # ------------------------------------------------------
    # 3. INITIALISATION DE LA BASE SQLITE
    # ------------------------------------------------------

    def init_database(self):

        # Création du dossier de stockage
        DB_PATH.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        # Connexion à la base SQLite
        self.conn = sqlite3.connect(
            DB_PATH,
            timeout=30
        )

        # Amélioration de la gestion des écritures
        self.conn.execute(
            "PRAGMA journal_mode=WAL"
        )

        # Renforcement de la durabilité
        self.conn.execute(
            "PRAGMA synchronous=FULL"
        )

        # Création de la table d'archivage
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS archives (

                id INTEGER PRIMARY KEY AUTOINCREMENT,

                topic TEXT NOT NULL,

                partition_id INTEGER NOT NULL,

                kafka_offset INTEGER NOT NULL,

                message_key BLOB,

                message_value BLOB,

                kafka_timestamp INTEGER,

                date_archivage TEXT NOT NULL,

                UNIQUE (
                    topic,
                    partition_id,
                    kafka_offset
                )
            )
        """)

        # Index pour faciliter les recherches par date
        self.conn.execute("""
            CREATE INDEX IF NOT EXISTS
            idx_archives_date
            ON archives(date_archivage)
        """)

        self.conn.commit()

        self.logger.info(
            "Base SQLite initialisée : %s",
            DB_PATH
        )


    # ------------------------------------------------------
    # 4. ARCHIVAGE D'UN MESSAGE
    # ------------------------------------------------------

    def process_message(self, message):

        date_archivage = datetime.now(
            timezone.utc
        ).isoformat()

        # Transaction SQLite
        with self.conn:

            cursor = self.conn.execute("""
                INSERT INTO archives (

                    topic,
                    partition_id,
                    kafka_offset,
                    message_key,
                    message_value,
                    kafka_timestamp,
                    date_archivage

                )

                VALUES (?, ?, ?, ?, ?, ?, ?)

                ON CONFLICT (
                    topic,
                    partition_id,
                    kafka_offset
                )

                DO NOTHING

            """, (

                message.topic,
                message.partition,
                message.offset,
                message.key,
                message.value,
                message.timestamp,
                date_archivage

            ))

        # Vérification de l'insertion
        if cursor.rowcount == 1:

            self.logger.info(
                "Message archivé | Topic : %s | "
                "Partition : %s | Offset : %s",
                message.topic,
                message.partition,
                message.offset
            )

        else:

            self.logger.info(
                "Message déjà archivé | Topic : %s | "
                "Partition : %s | Offset : %s",
                message.topic,
                message.partition,
                message.offset
            )


    # ------------------------------------------------------
    # 5. STATISTIQUES D'ARCHIVAGE
    # ------------------------------------------------------

    def afficher_statistiques(self):

        cursor = self.conn.execute("""
            SELECT topic, COUNT(*)
            FROM archives
            GROUP BY topic
        """)

        resultats = cursor.fetchall()

        self.logger.info(
            "Statistiques de la base d'archivage :"
        )

        for topic, nombre in resultats:

            self.logger.info(
                "Topic : %s | Messages archivés : %s",
                topic,
                nombre
            )


    # ------------------------------------------------------
    # 6. DEMARRAGE DU CONSOMMATEUR
    # ------------------------------------------------------

    def run(self):

        try:

            self.init_database()

            self.afficher_statistiques()

            super().run()

        finally:

            if self.conn is not None:

                self.conn.close()

                self.conn = None

                self.logger.info(
                    "Connexion SQLite fermée."
                )


# ==========================================================
# 7. POINT D'ENTREE DU PROGRAMME
# ==========================================================

if __name__ == "__main__":

    consumer = ConsumerArchivage()

    consumer.run()
