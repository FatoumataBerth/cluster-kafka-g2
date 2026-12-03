
# ==========================================================
# PROJET : CLUSTER KAFKA - GROUPE 2
# FICHIER : consumers/consumer_base.py
# AUTEUR : Mohamed CAMARA
# OBJECTIF : Base commune des consommateurs Kafka
# ==========================================================

import os
import json
import logging

from abc import ABC, abstractmethod
from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata


# ==========================================================
# 1. CONFIGURATION DU CLUSTER KAFKA
# ==========================================================

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092,localhost:9094,localhost:9096"
).split(",")


# ==========================================================
# 2. CONFIGURATION DE LA JOURNALISATION
# ==========================================================

logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    )
)


# ==========================================================
# 3. CLASSE COMMUNE DES CONSOMMATEURS
# ==========================================================

class ConsumerBase(ABC):

    """
    Classe abstraite regroupant les fonctionnalités
    communes des consommateurs Kafka.
    """

    def __init__(
        self,
        topics,
        group_id,
        bootstrap_servers=None,
        auto_offset_reset="earliest"
    ):

        if isinstance(topics, str):
            topics = [topics]

        self.topics = topics
        self.group_id = group_id

        self.bootstrap_servers = (
            bootstrap_servers or BOOTSTRAP_SERVERS
        )

        self.auto_offset_reset = auto_offset_reset
        self.consumer = None

        self.logger = logging.getLogger(group_id)


    # ------------------------------------------------------
    # 4. CONNEXION AU CLUSTER
    # ------------------------------------------------------

    def connect(self):

        self.consumer = KafkaConsumer(
            *self.topics,

            bootstrap_servers=self.bootstrap_servers,

            group_id=self.group_id,

            auto_offset_reset=self.auto_offset_reset,

            enable_auto_commit=False,

            max_poll_records=1,

            allow_auto_create_topics=False
        )

        self.logger.info(
            "Connexion au cluster Kafka initialisée."
        )

        self.logger.info(
            "Brokers : %s",
            self.bootstrap_servers
        )

        self.logger.info(
            "Topics : %s",
            self.topics
        )


    # ------------------------------------------------------
    # 5. DESERIALISATION DES MESSAGES
    # ------------------------------------------------------

    @staticmethod
    def decode_message(message):

        """
        Transformer le contenu JSON reçu en objet Python.
        """

        if message.value is None:
            return None

        return json.loads(
            message.value.decode("utf-8")
        )


    # ------------------------------------------------------
    # 6. TRAITEMENT METIER
    # ------------------------------------------------------

    @abstractmethod
    def process_message(self, message):

        """
        Méthode spécifique à chaque consommateur.
        Elle doit être redéfinie dans les classes filles.
        """

        pass


    # ------------------------------------------------------
    # 7. VALIDATION DES OFFSETS
    # ------------------------------------------------------

    def commit_message(self, message):

        partition = TopicPartition(
            message.topic,
            message.partition
        )

        offset = OffsetAndMetadata(
            message.offset + 1,
            "",
            -1
        )

        self.consumer.commit(
            offsets={partition: offset}
        )


    # ------------------------------------------------------
    # 8. BOUCLE PRINCIPALE DE CONSOMMATION
    # ------------------------------------------------------

    def run(self):

        try:

            self.connect()

            self.logger.info(
                "Consommateur démarré."
            )

            for message in self.consumer:

                self.logger.debug(
                    "Message reçu : %s/%s/%s",
                    message.topic,
                    message.partition,
                    message.offset
                )

                # Traitement spécifique du message
                self.process_message(message)

                # Validation après traitement réussi
                self.commit_message(message)

        except KeyboardInterrupt:

            self.logger.info(
                "Arrêt demandé par l'utilisateur."
            )

        except Exception:

            self.logger.exception(
                "Erreur pendant la consommation."
            )

            raise

        finally:

            self.close()


    # ------------------------------------------------------
    # 9. FERMETURE DE LA CONNEXION
    # ------------------------------------------------------

    def close(self):

        if self.consumer is not None:

            self.consumer.close(
                autocommit=False
            )

            self.consumer = None

            self.logger.info(
                "Connexion Kafka fermée."
            )
