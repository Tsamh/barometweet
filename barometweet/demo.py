"""Flux simulé, au format de l'API X : permet d'essayer toute la chaîne sans compte développeur.

Le ton des tweets suit un scénario cyclique : période calme, puis incident sur une marque (volume et avis
négatifs en hausse), puis retour à la normale. Les marques et les textes sont fictifs.
"""
from __future__ import annotations

import random
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterator

MARQUES = ["baobab_mobile", "jokko_pay"]
CYCLE, DEBUT_INCIDENT, FIN_INCIDENT = 600, 300, 420  # en secondes
TEXTES = {
    "positif": ["Franchement {m} c'est top, service rapide !", "Merci {m}, problème réglé en 5 minutes", "J'adore la nouvelle appli {m}",
                "{m} just works, love it", "Bravo {m}, les frais ont baissé"],
    "neutre": ["{m} ouvre une nouvelle agence à Thiès", "Quelqu'un utilise {m} ici ?", "{m} annonce une mise à jour demain",
               "Comment changer son code sur {m} ?"],
    "negatif": ["{m} encore en panne, inadmissible", "Deux heures d'attente au service client {m}...", "Transaction bloquée chez {m}, au secours",
                "Worst support ever, {m}", "Je quitte {m}, trop cher et trop lent"],
}
POIDS_CALME, POIDS_INCIDENT = (45, 35, 20), (5, 15, 80)


def en_incident(secondes: float) -> bool:
    return DEBUT_INCIDENT <= secondes % CYCLE < FIN_INCIDENT


def tweet(alea: random.Random, numero: int, instant: datetime, secondes: float) -> dict:
    incident = en_incident(secondes)
    # pendant l'incident, la première marque concentre l'essentiel des messages
    marque = MARQUES[0] if alea.random() < (0.85 if incident else 0.5) else MARQUES[1]
    ton = alea.choices(list(TEXTES), POIDS_INCIDENT if incident and marque == MARQUES[0] else POIDS_CALME)[0]
    nom = marque.replace("_", " ").title()
    texte, hashtags = alea.choice(TEXTES[ton]).format(m=nom), []
    if alea.random() < 0.4:
        hashtags = [marque.replace("_", "")] + (["panne"] if ton == "negatif" else [])
        texte += " " + " ".join("#" + h for h in hashtags)
    return {
        "data": {"id": str(10**18 + numero), "text": texte, "author_id": str(alea.randrange(5000)),
                 "lang": "en" if any(m in texte for m in ("just works", "Worst")) else "fr",
                 "created_at": instant.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                 "public_metrics": {"retweet_count": int(alea.expovariate(0.5)), "like_count": int(alea.expovariate(0.2)),
                                    "reply_count": int(alea.expovariate(1))},
                 "entities": {"hashtags": [{"tag": h} for h in hashtags]}},
        "matching_rules": [{"id": "0", "tag": marque}],
    }


def flux(debit: float = 5, graine: int | None = None, debut: datetime | None = None,
         dormir: Callable[[float], None] = time.sleep) -> Iterator[dict]:
    """Flux sans fin, à `debit` tweets par seconde en moyenne (trois fois plus pendant un incident)."""
    if debit <= 0:
        raise ValueError("le débit doit être strictement positif")
    alea, debut = random.Random(graine), debut or datetime.now(timezone.utc)
    # base horaire : un redémarrage ne réutilise pas les identifiants du flux précédent
    secondes, numero = 0.0, int(debut.timestamp()) * 10_000
    while True:
        pause = alea.expovariate(debit * (3 if en_incident(secondes) else 1))
        dormir(pause)
        secondes, numero = secondes + pause, numero + 1
        yield tweet(alea, numero, debut + timedelta(seconds=secondes), secondes)
