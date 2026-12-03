
# ==========================================================
# GROUPE 2 - PROJET CLUSTER KAFKA
# Diagnostic et verification du cluster Kafka
# ==========================================================

import os
import socket
import traceback

from kafka.admin import KafkaAdminClient


# ==========================================================
# 1. CONFIGURATION DES BROKERS
# ==========================================================

BROKERS = [
    broker.strip()
    for broker in os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092,localhost:9094,localhost:9096"
    ).split(",")
    if broker.strip()
]


# ==========================================================
# 2. VERIFICATION DE LA DISPONIBILITE DES BROKERS
# ==========================================================

def verifier_brokers():

    print("\nVERIFICATION DES BROKERS")
    print("=" * 60)

    disponibles = []

    for broker in BROKERS:

        try:

            host, port = broker.rsplit(":", 1)

            with socket.create_connection(
                (host, int(port)),
                timeout=3
            ):

                print(f"[OK] {broker} : Port accessible")
                disponibles.append(broker)

        except (OSError, ValueError) as erreur:

            print(f"[ERREUR] {broker} : Inaccessible")
            print(f"Detail : {erreur}")

    return disponibles


# ==========================================================
# 3. VERIFICATION DES METADONNEES DU CLUSTER
# ==========================================================

def verifier_cluster(brokers):

    admin = None

    try:

        admin = KafkaAdminClient(
            bootstrap_servers=brokers,
            client_id="diagnostic-cluster",
            request_timeout_ms=10000
        )

        print("\nINFORMATIONS DU CLUSTER")
        print("=" * 60)

        cluster = admin.describe_cluster()

        cluster_id = cluster.get("cluster_id", "Inconnu")

        controller_id = cluster.get(
            "controller_id",
            cluster.get("controllerId", "Inconnu")
        )

        print(f"ID du cluster : {cluster_id}")
        print(f"Controleur signale : {controller_id}")

        # --------------------------------------------------
        # Informations sur les brokers
        # --------------------------------------------------

        print("\nBROKERS ENREGISTRES")
        print("=" * 60)

        brokers_enregistres = cluster.get("brokers", [])

        for broker in brokers_enregistres:

            broker_id = broker.get(
                "node_id",
                broker.get(
                    "nodeId",
                    broker.get(
                        "broker_id",
                        broker.get("id", "Inconnu")
                    )
                )
            )

            host = broker.get("host", "Inconnu")
            port = broker.get("port", "Inconnu")

            print(
                f"ID : {broker_id} | "
                f"Hote : {host} | "
                f"Port : {port}"
            )

            if broker_id == "Inconnu":
                print(f"Metadonnees brutes : {broker}")

        print(
            f"\nNombre de brokers enregistres : "
            f"{len(brokers_enregistres)}"
        )

        # --------------------------------------------------
        # Recuperation des topics
        # --------------------------------------------------

        topics = sorted(admin.list_topics())

        print("\nTOPICS DISPONIBLES")
        print("=" * 60)

        print(f"Nombre de topics : {len(topics)}")

        for topic in topics:
            print(f"- {topic}")

        # Initialisation des indicateurs

        total_partitions = 0
        total_repliques = 0
        total_isr = 0

        partitions_degradees = 0
        partitions_sans_leader = 0
        erreurs_metadonnees = 0

        # --------------------------------------------------
        # Analyse des topics et des partitions
        # --------------------------------------------------

        if not topics:

            print("\n[INFO] Aucun topic disponible.")
            print("Les topics doivent encore etre crees.")

        else:

            print("\nDETAILS DES PARTITIONS")
            print("=" * 60)

            for nom_topic in topics:

                # Interroger chaque topic individuellement
                # pour garantir l'identification de son nom.

                descriptions = admin.describe_topics(
                    [nom_topic]
                )

                print(f"\nTopic : {nom_topic}")

                if not descriptions:

                    erreurs_metadonnees += 1

                    print(
                        "[ALERTE] Description indisponible."
                    )

                    continue

                topic = descriptions[0]

                if topic.get("error_code", 0) != 0:

                    erreurs_metadonnees += 1

                    print(
                        "[ALERTE] Erreur de metadonnees : "
                        f"{topic.get('error_code')}"
                    )

                    continue

                partitions = topic.get("partitions", [])

                print(
                    f"Nombre de partitions : "
                    f"{len(partitions)}"
                )

                if not partitions:

                    erreurs_metadonnees += 1

                    print(
                        "[ALERTE] Aucune partition retournee."
                    )

                    continue

                # ------------------------------------------
                # Analyse de chaque partition
                # ------------------------------------------

                for partition in partitions:

                    total_partitions += 1

                    partition_id = partition.get(
                        "partition",
                        partition.get(
                            "partition_index",
                            "Inconnu"
                        )
                    )

                    leader = partition.get(
                        "leader",
                        partition.get("leader_id", -1)
                    )

                    replicas = partition.get(
                        "replicas",
                        partition.get("replica_nodes", [])
                    )

                    isr = partition.get(
                        "isr",
                        partition.get("isr_nodes", [])
                    )

                    total_repliques += len(replicas)
                    total_isr += len(isr)

                    print(
                        f"\nPartition : {partition_id} | "
                        f"Leader : {leader} | "
                        f"Repliques : {replicas} | "
                        f"ISR : {isr}"
                    )

                    print(
                        f"  Facteur de replication : "
                        f"{len(replicas)}"
                    )

                    print(
                        f"  Repliques synchronisees : "
                        f"{len(isr)}/{len(replicas)}"
                    )

                    erreur_partition = (
                        partition.get("error_code", 0) != 0
                    )

                    sans_leader = (
                        leader is None or leader == -1
                    )

                    replication_degradee = (
                        not replicas
                        or set(isr) != set(replicas)
                    )

                    if erreur_partition:

                        erreurs_metadonnees += 1

                        print(
                            "  [ALERTE] Erreur de partition"
                        )

                    if sans_leader:

                        partitions_sans_leader += 1

                        print(
                            "  [ALERTE] Aucun leader disponible"
                        )

                    if replication_degradee:

                        partitions_degradees += 1

                        print(
                            "  [ALERTE] Replication degradee "
                            "ou inconnue"
                        )

                    if (
                        not erreur_partition
                        and not sans_leader
                        and not replication_degradee
                    ):

                        print(
                            "  [OK] Replication synchronisee"
                        )

        # --------------------------------------------------
        # Calcul du taux de synchronisation
        # --------------------------------------------------

        taux_synchronisation = (
            total_isr / total_repliques * 100
            if total_repliques > 0
            else None
        )

        # --------------------------------------------------
        # Synthese du diagnostic
        # --------------------------------------------------

        print("\nSYNTHESE DU DIAGNOSTIC")
        print("=" * 60)

        print(
            f"Ports accessibles       : "
            f"{len(brokers)}/{len(BROKERS)}"
        )

        print(
            f"Brokers enregistres     : "
            f"{len(brokers_enregistres)}"
        )

        print(
            f"Nombre de topics        : "
            f"{len(topics)}"
        )

        print(
            f"Nombre de partitions    : "
            f"{total_partitions}"
        )

        print(
            f"Nombre de repliques     : "
            f"{total_repliques}"
        )

        print(
            f"Repliques synchronisees : "
            f"{total_isr}/{total_repliques}"
        )

        if taux_synchronisation is not None:

            print(
                f"Taux de synchronisation : "
                f"{taux_synchronisation:.2f}%"
            )

        else:

            print(
                "Taux de synchronisation : Non applicable"
            )

        print(
            f"Partitions degradees    : "
            f"{partitions_degradees}"
        )

        print(
            f"Partitions sans leader  : "
            f"{partitions_sans_leader}"
        )

        print(
            f"Erreurs de metadonnees  : "
            f"{erreurs_metadonnees}"
        )

        # --------------------------------------------------
        # Evaluation de l'etat general
        # --------------------------------------------------

        cluster_operationnel = (
            len(brokers) == len(BROKERS)
            and len(brokers_enregistres) == len(BROKERS)
            and partitions_degradees == 0
            and partitions_sans_leader == 0
            and erreurs_metadonnees == 0
        )

        if cluster_operationnel:

            if topics and total_partitions > 0:

                print(
                    "\n[OK] Cluster Kafka operationnel."
                )

            else:

                print(
                    "\n[OK] Cluster Kafka accessible."
                )

                print(
                    "[INFO] Replication des topics a verifier."
                )

        else:

            print(
                "\n[ATTENTION] Cluster partiellement "
                "disponible ou degrade."
            )

        print("\nDiagnostic Kafka termine.")

        return cluster_operationnel

    except Exception as erreur:

        print(
            f"\n[ERREUR] Diagnostic Kafka : {erreur}"
        )

        traceback.print_exc()

        return False

    finally:

        if admin is not None:
            admin.close()


# ==========================================================
# 4. PROGRAMME PRINCIPAL
# ==========================================================

def main():

    print("=" * 60)
    print("GROUPE 2 - PROJET CLUSTER KAFKA")
    print("DIAGNOSTIC DU CLUSTER KAFKA")
    print("=" * 60)

    disponibles = verifier_brokers()

    print(
        f"\nPorts accessibles : "
        f"{len(disponibles)}/{len(BROKERS)}"
    )

    if not disponibles:

        print("\n[ERREUR] Aucun broker accessible.")

        print(
            "Verifiez Docker et les conteneurs Kafka."
        )

        return 1

    return 0 if verifier_cluster(disponibles) else 1


# ==========================================================
# 5. POINT D'ENTREE DU PROGRAMME
# ==========================================================

if __name__ == "__main__":

    raise SystemExit(main())
