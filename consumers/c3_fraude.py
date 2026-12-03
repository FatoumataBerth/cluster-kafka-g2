
"""
Consommateur C3 : DÃ©tection des paiements suspects.

- DÃ©tection des montants anormalement Ã©levÃ©s.
- DÃ©tection des paiements rÃ©pÃ©tÃ©s.
- Surveillance des paiements refusÃ©s.
- DÃ©tection des montants invalides.

"""

from collections import defaultdict, deque
from datetime import datetime, timedelta


# ==========================================
# 1. PARAMÃˆTRES DE DÃ‰TECTION
# ==========================================

SEUIL_MONTANT = 500_000
NOMBRE_PAIEMENTS_MAX = 3
FENETRE_TEMPS = 60  # secondes


# ==========================================
# 2. MÃ‰MOIRE DES PAIEMENTS PAR CLIENT
# ==========================================

historique_paiements = defaultdict(deque)


# ==========================================
# 3. FONCTION DE DÃ‰TECTION
# ==========================================

def detecter_fraude(paiement):
    """
    Analyse un paiement et retourne les anomalies dÃ©tectÃ©es.
    """

    alertes = []

    # RÃ©cupÃ©ration des informations
    payment_id = paiement.get("payment_id")
    client_id = paiement.get("client_id")
    montant = paiement.get("amount")
    statut = paiement.get("status")
    date_paiement = paiement.get("timestamp")

    # VÃ©rification des champs obligatoires
    if not all([payment_id, client_id, statut, date_paiement]):
        return ["ERREUR : Informations obligatoires manquantes"]

    # VÃ©rification du montant
    try:
        montant = float(montant)
    except (TypeError, ValueError):
        return ["ERREUR : Montant invalide"]

    # VÃ©rification de la date
    try:
        date_paiement = datetime.fromisoformat(date_paiement)
    except (TypeError, ValueError):
        return ["ERREUR : Format de date invalide"]

    # RÃˆGLE 1 : Montant invalide
    if montant <= 0:
        alertes.append("Montant nul ou nÃ©gatif")

    # RÃˆGLE 2 : Montant inhabituellement Ã©levÃ©
    if montant > SEUIL_MONTANT:
        alertes.append("Montant supÃ©rieur au seuil autorisÃ©")

    # RÃˆGLE 3 : Paiement refusÃ©
    if statut.upper() == "FAILED":
        alertes.append("Paiement refusÃ© : Ã  surveiller")

    # RÃˆGLE 4 : Paiements rÃ©pÃ©tÃ©s
    historique = historique_paiements[client_id]

    # Supprimer les paiements trop anciens
    limite = date_paiement - timedelta(seconds=FENETRE_TEMPS)

    while historique and historique[0] < limite:
        historique.popleft()

    # Ajouter le paiement actuel
    historique.append(date_paiement)

    if len(historique) >= NOMBRE_PAIEMENTS_MAX:
        alertes.append(
            "Paiements rÃ©pÃ©tÃ©s : au moins 3 en 60 secondes"
        )

    return alertes


# ==========================================
# 4. TRAITEMENT DU RÃ‰SULTAT
# ==========================================

def traiter_paiement(paiement):

    alertes = detecter_fraude(paiement)

    print("\n========== ANALYSE DU PAIEMENT ==========")
    print(f"Paiement : {paiement.get('payment_id')}")
    print(f"Client   : {paiement.get('client_id')}")
    print(f"Montant  : {paiement.get('amount')} FCFA")

    if alertes:
        print("RÃ©sultat : ANOMALIES DÃ‰TECTÃ‰ES")

        for alerte in alertes:
            print(f"ALERTE : {alerte}")
    else:
        print("RÃ©sultat : PAIEMENT SANS ANOMALIE DÃ‰TECTÃ‰E")

    print("=========================================")

if __name__ == "__main__":

    paiements = [
        {
            "payment_id": "PAY001",
            "client_id": "CL001",
            "amount": 10000,
            "currency": "XOF",
            "status": "SUCCESS",
            "timestamp": "2026-12-03T10:00:00"
        },
        {
            "payment_id": "PAY002",
            "client_id": "CL002",
            "amount": 800000,
            "currency": "XOF",
            "status": "SUCCESS",
            "timestamp": "2026-12-03T10:01:00"
        },
        {
            "payment_id": "PAY003",
            "client_id": "CL003",
            "amount": 50000,
            "currency": "XOF",
            "status": "FAILED",
            "timestamp": "2026-12-03T10:02:00"
        },
        {
            "payment_id": "PAY004",
            "client_id": "CL004",
            "amount": -100,
            "currency": "XOF",
            "status": "SUCCESS",
            "timestamp": "2026-12-03T10:03:00"
        }
    ]

    for paiement in paiements:
        traiter_paiement(paiement)

