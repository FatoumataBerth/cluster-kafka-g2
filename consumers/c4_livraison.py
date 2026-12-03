
from datetime import datetime

# Historique du dernier statut connu pour chaque commande
historique_livraisons = {}

# Ordre normal des étapes de livraison
ETAPES_LIVRAISON = [
    "EN_ATTENTE",
    "EN_PREPARATION",
    "EXPEDIEE",
    "EN_COURS_LIVRAISON",
    "LIVREE"
]

STATUTS_AUTORISES = ETAPES_LIVRAISON + ["ANNULEE"]


def verifier_livraison(livraison):
    """
    Vérifie si le nouveau statut d'une commande
    respecte le processus normal de livraison.
    """

    commande_id = livraison.get("commande_id")
    nouveau_statut = livraison.get("statut")
    timestamp = livraison.get("timestamp")

    # 1. Vérifier les informations obligatoires
    if not commande_id or not nouveau_statut or not timestamp:
        return "ERREUR : informations obligatoires manquantes."

    # 2. Vérifier que le statut est reconnu
    if nouveau_statut not in STATUTS_AUTORISES:
        return f"ERREUR : statut inconnu ({nouveau_statut})."

    # 3. Vérifier le format de la date
    try:
        datetime.fromisoformat(timestamp)
    except (ValueError, TypeError):
        return "ERREUR : format de date invalide."

    ancien_statut = historique_livraisons.get(commande_id)

    # 4. Première livraison de cette commande
    if ancien_statut is None:
        if nouveau_statut != "EN_ATTENTE":
            return (
                "ANOMALIE : une nouvelle commande "
                "doit commencer par EN_ATTENTE."
            )

        historique_livraisons[commande_id] = nouveau_statut
        return "LIVRAISON VALIDEE : commande enregistrée."

    # 5. Empêcher une modification après un statut final
    if ancien_statut in ["LIVREE", "ANNULEE"]:
        return (
            f"ANOMALIE : la commande est déjà terminée "
            f"({ancien_statut})."
        )

    # 6. Autoriser l'annulation avant la fin
    if nouveau_statut == "ANNULEE":
        historique_livraisons[commande_id] = nouveau_statut
        return "LIVRAISON ANNULEE."

    # 7. Éviter les répétitions du même statut
    if nouveau_statut == ancien_statut:
        return "AVERTISSEMENT : statut déjà enregistré."

    # 8. Vérifier l'ordre des étapes
    ancienne_position = ETAPES_LIVRAISON.index(ancien_statut)
    nouvelle_position = ETAPES_LIVRAISON.index(nouveau_statut)

    if nouvelle_position != ancienne_position + 1:
        return (
            f"ANOMALIE : transition interdite "
            f"({ancien_statut} -> {nouveau_statut})."
        )

    # 9. Enregistrer le nouveau statut
    historique_livraisons[commande_id] = nouveau_statut

    return f"LIVRAISON VALIDEE : {ancien_statut} -> {nouveau_statut}"


def traiter_livraison(livraison):
    """Analyse et affiche le résultat du traitement."""

    print("\n----------------------------------")
    print("ANALYSE D'UNE LIVRAISON")
    print("----------------------------------")

    print("Commande :", livraison.get("commande_id"))
    print("Nouveau statut :", livraison.get("statut"))

    resultat = verifier_livraison(livraison)

    print("Résultat :", resultat)


# Tests du consommateur
if __name__ == "__main__":

    livraisons_test = [

        {
            "commande_id": "CMD001",
            "statut": "EN_ATTENTE",
            "timestamp": "2026-12-03T10:00:00"
        },

        {
            "commande_id": "CMD001",
            "statut": "EN_PREPARATION",
            "timestamp": "2026-12-03T10:10:00"
        },

        {
            "commande_id": "CMD001",
            "statut": "EXPEDIEE",
            "timestamp": "2026-12-03T10:30:00"
        },

{
    "commande_id": "CMD001",
    "statut": "EN_COURS_LIVRAISON",
    "timestamp": "2026-12-03T10:45:00"
},
{
    "commande_id": "CMD001",
    "statut": "LIVREE",
    "timestamp": "2026-12-03T11:00:00"
},

        {
            "commande_id": "CMD001",
            "statut": "LIVREE",
            "timestamp": "2026-12-03T11:00:00"
        },

        {
            "commande_id": "CMD002",
            "statut": "LIVREE",
            "timestamp": "2026-12-03T11:10:00"
        }
    ]

    for livraison in livraisons_test:
        traiter_livraison(livraison)
