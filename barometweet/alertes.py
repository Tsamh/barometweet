"""Détection d'un afflux de tweets négatifs sur une marque, et notification.

La référence est la médiane des minutes précédentes : contrairement à la moyenne, elle reste stable pendant les
premières minutes d'un incident. Une minute sans tweet compte pour zéro.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from statistics import median

import requests

log = logging.getLogger("barometweet")
MINUTE = timedelta(minutes=1)


@dataclass(frozen=True)
class Seuils:
    historique: int = 30          # minutes de référence
    historique_min: int = 5       # en dessous, la référence n'est pas fiable : pas d'alerte
    negatifs_min: int = 10        # un petit volume ne déclenche jamais d'alerte
    part_negative: float = 0.5
    ecarts: float = 4             # nombre d'écarts types (estimés par l'écart absolu médian) au-dessus de la médiane
    silence: int = 10             # minutes sans nouvelle notification pour la même marque


def reference(passe: dict[datetime, int], debut: datetime, seuils: Seuils) -> list[int]:
    """Tweets négatifs de chaque minute précédente, depuis la première minute connue."""
    bornes = [debut - i * MINUTE for i in range(1, seuils.historique + 1)]
    connues = [b for b in bornes if b in passe]
    return [passe.get(b, 0) for b in bornes if b >= min(connues)] if connues else []


def detecter(fenetre: dict, passe: dict[datetime, int], seuils: Seuils) -> dict | None:
    """Alerte si la minute compte beaucoup de tweets négatifs, en part comme par rapport à l'habitude."""
    negatifs, volume = fenetre["negatifs"], fenetre["volume"]
    if negatifs < seuils.negatifs_min or negatifs / volume < seuils.part_negative:
        return None
    base = reference(passe, fenetre["debut"], seuils)
    if len(base) < seuils.historique_min:
        return None
    centre = median(base)
    # au moins 1 : une série parfaitement régulière rendrait le seuil trop sensible
    dispersion = max(1.4826 * median(abs(x - centre) for x in base), 1)
    seuil = centre + seuils.ecarts * dispersion
    if negatifs <= seuil:
        return None
    return {"sujet": fenetre["sujet"], "debut": fenetre["debut"], "negatifs": negatifs, "volume": volume,
            "part_negative": round(negatifs / volume, 3), "habituel": centre, "seuil": round(seuil, 1)}


def message(alerte: dict) -> str:
    return (f"{alerte['sujet']} : {alerte['negatifs']} tweets négatifs à {alerte['debut']:%H:%M} UTC "
            f"({alerte['part_negative']:.0%} des tweets, {alerte['habituel']:g} par minute d'habitude)")


def notifier(alerte: dict, webhook: str) -> None:
    """Journal, et webhook au format Slack s'il est configuré. Une panne du webhook n'arrête pas le flux."""
    log.warning("ALERTE %s", message(alerte))
    if webhook:
        try:
            requests.post(webhook, json={"text": message(alerte)}, timeout=5).raise_for_status()
        except requests.RequestException as exc:
            # l'adresse du webhook est un secret : seul le type d'erreur est journalisé
            log.error("notification non envoyée (%s)", type(exc).__name__)


def surveiller(fenetres: list[dict], depot, seuils: Seuils, webhook: str = "") -> list[dict]:
    """Évalue les fenêtres mises à jour ; `depot` fournit l'historique et conserve les alertes."""
    alertes = []
    for fenetre in sorted(fenetres, key=lambda f: (f["debut"], f["sujet"])):
        if fenetre["negatifs"] < seuils.negatifs_min:
            continue  # évite une requête pour la plupart des fenêtres
        sujet, debut = fenetre["sujet"], fenetre["debut"]
        alerte = detecter(fenetre, depot.negatifs_par_minute(sujet, debut - seuils.historique * MINUTE, debut), seuils)
        if alerte is None:
            continue
        deja = depot.alerte_recente(sujet, debut - seuils.silence * MINUTE, debut)
        depot.indexer_alerte(alerte)
        alertes.append(alerte)
        if not deja:
            notifier(alerte, webhook)
    return alertes
