"""Message échangé dans Kafka : un tweet aplati, indépendant du format de l'API."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone


def _entier(x) -> int:
    return x if isinstance(x, int) and not isinstance(x, bool) and x >= 0 else 0


def normaliser(charge: dict) -> dict | None:
    """Convertit un événement du flux filtré ; None si le tweet est inexploitable."""
    donnees = charge.get("data") or {}
    identifiant, texte = donnees.get("id"), " ".join((donnees.get("text") or "").split())
    if not identifiant or not texte:
        return None
    try:
        cree_le = datetime.fromisoformat(donnees["created_at"].replace("Z", "+00:00")).astimezone(timezone.utc)
    except (KeyError, ValueError, AttributeError):
        return None
    mesures, entites = donnees.get("public_metrics") or {}, donnees.get("entities") or {}
    auteur = donnees.get("author_id")
    return {
        "tweet_id": str(identifiant),
        "texte": texte,
        # l'auteur n'est utile que pour compter des comptes distincts : son identifiant n'est pas conservé
        "auteur": hashlib.sha256(str(auteur).encode()).hexdigest()[:16] if auteur else None,
        "langue": donnees.get("lang") or "und",
        "cree_le": cree_le.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "sujets": sorted({r["tag"] for r in charge.get("matching_rules") or [] if r.get("tag")}),
        "hashtags": sorted({h["tag"].lower() for h in entites.get("hashtags") or [] if h.get("tag")}),
        "retweets": _entier(mesures.get("retweet_count")),
        "likes": _entier(mesures.get("like_count")),
        "reponses": _entier(mesures.get("reply_count")),
    }


def serialiser(message: dict) -> bytes:
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
