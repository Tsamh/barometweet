"""Flux filtré de l'API X (v2) : synchronisation des règles, lecture continue et reconnexions.

Les délais de reconnexion suivent les recommandations de l'API : attente linéaire et courte après une coupure
réseau, exponentielle à partir de 5 s pour une erreur du serveur et de 60 s lorsque le quota est dépassé.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Callable, Iterator

import requests

from .config import Regle

log = logging.getLogger("barometweet")
URL_FLUX = "https://api.x.com/2/tweets/search/stream"
URL_REGLES = URL_FLUX + "/rules"
CHAMPS = {"tweet.fields": "created_at,lang,public_metrics,entities,author_id"}
DELAI_SILENCE = 30  # l'API envoie une ligne vide toutes les 20 s : au-delà, la connexion est morte


class SourceError(RuntimeError):
    """Erreur définitive : jeton refusé ou requête invalide."""


class ClientX:
    def __init__(self, jeton: str, session: requests.Session | None = None, dormir: Callable[[float], None] = time.sleep):
        if not jeton:
            raise SourceError("X_BEARER_TOKEN est vide : renseigner le fichier .env ou utiliser --demo")
        self.session = session or requests.Session()
        self.session.headers["Authorization"] = f"Bearer {jeton}"
        self.dormir = dormir

    # --- Règles -------------------------------------------------------------------------------------------

    def _regles(self, methode: str, **options) -> dict:
        try:
            rep = self.session.request(methode, URL_REGLES, timeout=30, **options)
        except requests.RequestException as exc:
            raise SourceError(f"API X injoignable ({type(exc).__name__})") from exc
        corps = _json(rep)
        if not rep.ok or corps.get("errors"):
            raise SourceError(f"règles refusées par l'API X (HTTP {rep.status_code}) : {_detail(corps)}")
        return corps

    def synchroniser_regles(self, voulues: list[Regle]) -> tuple[int, int]:
        """Aligne les règles du serveur sur la configuration ; renvoie (ajoutées, supprimées)."""
        actuelles = {(r.get("tag"), r["value"]): r["id"] for r in self._regles("GET").get("data") or []}
        cibles = {(r.etiquette, r.requete) for r in voulues}
        perimees = [i for cle, i in actuelles.items() if cle not in cibles]
        nouvelles = [{"tag": t, "value": v} for t, v in sorted(cibles - set(actuelles))]
        # suppression d'abord : le nombre de règles est limité par compte
        if perimees:
            self._regles("POST", json={"delete": {"ids": perimees}})
        if nouvelles:
            self._regles("POST", json={"add": nouvelles})
        return len(nouvelles), len(perimees)

    # --- Flux ---------------------------------------------------------------------------------------------

    def _connexion(self) -> Iterator[dict]:
        """Une connexion au flux, jusqu'à sa coupure."""
        with self.session.get(URL_FLUX, params=CHAMPS, stream=True, timeout=(10, DELAI_SILENCE)) as rep:
            if rep.status_code == 429 or rep.status_code >= 500:
                raise _Indisponible(rep.status_code, rep.headers.get("x-rate-limit-reset"))
            if not rep.ok:
                raise SourceError(f"flux refusé par l'API X (HTTP {rep.status_code}) : {_detail(_json(rep))}")
            for ligne in rep.iter_lines():
                if not ligne:
                    continue  # signal de vie
                try:
                    evenement = json.loads(ligne)
                except ValueError:
                    log.warning("ligne illisible ignorée")
                    continue
                if "data" in evenement:
                    yield evenement
                elif evenement.get("errors"):
                    log.warning("message de l'API : %s", _detail(evenement))

    def lire(self) -> Iterator[dict]:
        """Flux sans fin : chaque coupure est suivie d'une nouvelle connexion."""
        reseau, serveur = 0, 0
        while True:
            try:
                for evenement in self._connexion():
                    reseau = serveur = 0
                    yield evenement
                raison, reseau = "flux fermé par le serveur", reseau + 1
                attente = min(0.25 * reseau, 16)
            except _Indisponible as exc:
                base = 60 if exc.code == 429 else 5
                attente, serveur = min(base * 2 ** serveur, 320 if base == 5 else 900), serveur + 1
                if exc.reprise:
                    attente = max(attente, min(exc.reprise - time.time(), 900))
                raison = f"HTTP {exc.code}"
            except requests.RequestException as exc:
                raison, reseau = type(exc).__name__, reseau + 1
                attente = min(0.25 * reseau, 16)
            log.warning("connexion perdue (%s), nouvel essai dans %.1f s", raison, attente)
            self.dormir(attente)


class _Indisponible(Exception):
    def __init__(self, code: int, reprise: str | None):
        self.code = code
        self.reprise = int(reprise) if reprise and reprise.isdigit() else None


def _json(rep: requests.Response) -> dict:
    try:
        corps = rep.json()
    except ValueError:
        return {}
    return corps if isinstance(corps, dict) else {}


def _detail(corps: dict) -> str:
    erreurs = corps.get("errors") or [corps]
    return "; ".join(str(e.get("detail") or e.get("title") or e.get("message") or "sans détail") for e in erreurs if isinstance(e, dict))
