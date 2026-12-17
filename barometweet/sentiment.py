"""Analyse du ton des tweets : modèle Hugging Face multilingue, ou lexique minimal pour les essais.

Le score va de -1 (négatif) à 1 (positif) : probabilité "positif" moins probabilité "négatif".
"""
from __future__ import annotations

import re
import unicodedata
from functools import lru_cache
from typing import Protocol

MODELE_LEXIQUE = "lexique"
TON_PAR_ETIQUETTE = {"positive": "positif", "neutral": "neutre", "negative": "negatif"}
MENTION, LIEN = re.compile(r"(?<!\w)@\w+"), re.compile(r"https?://\S+")

# Quelques mots français et anglais, sans accents : suffisant pour la démonstration, pas pour de vrais tweets
POSITIFS = set("""adore aime bien bon bonne bravo excellent excellente genial merci parfait parfaite rapide regle super top
good great love nice perfect thanks works""".split())
NEGATIFS = set("""arnaque attente bloque bloquee cher decu decue inadmissible lent mauvais nul nulle panne pire probleme
quitte secours bad broken hate slow terrible worst""".split())


class Analyseur(Protocol):
    def analyser(self, textes: list[str]) -> list[tuple[str, float]]:
        """Renvoie (ton, score) pour chaque texte, dans le même ordre."""


def preparer(texte: str) -> str:
    """Mentions et liens sont remplacés comme dans les données d'entraînement du modèle."""
    return LIEN.sub("http", MENTION.sub("@user", texte or ""))


class AnalyseurLexique:
    def analyser(self, textes: list[str]) -> list[tuple[str, float]]:
        return [self._un(t) for t in textes]

    @staticmethod
    def _un(texte: str) -> tuple[str, float]:
        sans_accents = unicodedata.normalize("NFD", preparer(texte).lower()).encode("ascii", "ignore").decode()
        mots = re.findall(r"[a-z]+", sans_accents)
        plus, moins = sum(m in POSITIFS for m in mots), sum(m in NEGATIFS for m in mots)
        if plus == moins:
            return "neutre", 0.0
        score = (plus - moins) / (plus + moins)
        return ("positif" if score > 0 else "negatif"), round(score, 4)


class AnalyseurTransformers:
    def __init__(self, modele: str, taille_lot: int = 32, classifieur=None):
        if classifieur is None:
            from transformers import pipeline  # import tardif : lourd, et inutile avec le lexique

            classifieur = pipeline("text-classification", model=modele, top_k=None, truncation=True, max_length=256)
        self.classifieur, self.taille_lot = classifieur, taille_lot

    def analyser(self, textes: list[str]) -> list[tuple[str, float]]:
        if not textes:
            return []
        return [self._lire(s) for s in self.classifieur([preparer(t) for t in textes], batch_size=self.taille_lot)]

    @staticmethod
    def _lire(sorties: list[dict]) -> tuple[str, float]:
        probas = {TON_PAR_ETIQUETTE.get(s["label"].lower()): s["score"] for s in sorties}
        if set(probas) != set(TON_PAR_ETIQUETTE.values()):
            raise ValueError(f"étiquettes inattendues pour ce modèle : {sorted(s['label'] for s in sorties)}")
        return max(probas, key=probas.get), round(probas["positif"] - probas["negatif"], 4)


@lru_cache(maxsize=1)
def charger(modele: str) -> Analyseur:
    """Un seul chargement par processus : les processus Python de Spark sont réutilisés d'un lot à l'autre."""
    return AnalyseurLexique() if modele == MODELE_LEXIQUE else AnalyseurTransformers(modele)
