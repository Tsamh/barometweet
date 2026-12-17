"""Lecture de la configuration : fichier YAML, surchargé par les variables d'environnement."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from dotenv import load_dotenv

from .alertes import Seuils

RACINE = Path(__file__).resolve().parent.parent
CHEMIN_DEFAUT = RACINE / "config" / "barometweet.yml"
FORMAT_ETIQUETTE = re.compile(r"^[a-z0-9_]+$")


class ConfigError(ValueError):
    """Configuration invalide."""


@dataclass(frozen=True)
class Regle:
    etiquette: str
    requete: str


@dataclass
class Config:
    regles: list[Regle] = field(default_factory=list)
    kafka_bootstrap: str = "localhost:9092"
    sujet: str = "tweets.bruts"
    # repr=False : le jeton ne doit jamais apparaître dans un journal
    jeton: str = field(default="", repr=False)
    sujet_analyses: str = "tweets.analyses"
    modele: str = "cardiffnlp/twitter-xlm-roberta-base-sentiment"
    intervalle: str = "10 seconds"
    retard: str = "2 minutes"
    tweets_par_lot: int = 1000
    points_de_controle: str = "checkpoints"
    elasticsearch: str = "http://localhost:9200"
    kibana: str = "http://localhost:5601"
    retention_jours: int = 30
    seuils: Seuils = field(default_factory=Seuils)
    webhook: str = field(default="", repr=False)


def _entier(valeur, nom: str) -> int:
    if not isinstance(valeur, int) or isinstance(valeur, bool) or valeur < 1:
        raise ConfigError(f"{nom} : entier strictement positif attendu, reçu {valeur!r}")
    return valeur


def _seuils(brut: dict) -> Seuils:
    inconnus = set(brut) - set(Seuils.__dataclass_fields__)
    if inconnus:
        raise ConfigError(f"réglage d'alerte inconnu : {', '.join(sorted(inconnus))}")
    for nom, valeur in brut.items():
        if not isinstance(valeur, (int, float)) or isinstance(valeur, bool) or valeur <= 0:
            raise ConfigError(f"alertes.{nom} : nombre strictement positif attendu, reçu {valeur!r}")
        if nom not in ("part_negative", "ecarts"):
            _entier(valeur, f"alertes.{nom}")
    seuils = Seuils(**brut)
    if seuils.part_negative > 1 or seuils.historique_min > seuils.historique:
        raise ConfigError("alertes : part_negative doit être inférieure à 1 et historique_min à historique")
    return seuils


def charger_config(chemin: str | Path | None = None, env: dict | None = None) -> Config:
    if env is None:
        load_dotenv(RACINE / ".env")  # les variables déjà définies (Docker) priment
        env = os.environ
    chemin = Path(chemin) if chemin else CHEMIN_DEFAUT
    try:
        brut = yaml.safe_load(chemin.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"fichier de configuration illisible : {chemin} ({exc})") from exc
    regles = []
    for r in brut.get("regles") or []:
        if not isinstance(r, dict) or not r.get("requete") or not FORMAT_ETIQUETTE.match(str(r.get("etiquette") or "")):
            raise ConfigError(f"règle invalide (etiquette en minuscules et requete attendues) : {r}")
        regles.append(Regle(str(r["etiquette"]), str(r["requete"]).strip()))
    if not regles:
        raise ConfigError("au moins une règle est nécessaire")
    if len({r.etiquette for r in regles}) != len(regles):
        raise ConfigError("chaque étiquette doit être unique")
    kafka, traitement, stockage = (brut.get(s) or {} for s in ("kafka", "traitement", "stockage"))
    defaut = Config()
    return Config(
        regles=regles,
        kafka_bootstrap=env.get("KAFKA_BOOTSTRAP") or kafka.get("bootstrap") or defaut.kafka_bootstrap,
        sujet=env.get("KAFKA_SUJET") or kafka.get("sujet") or defaut.sujet,
        jeton=(env.get("X_BEARER_TOKEN") or "").strip(),
        sujet_analyses=env.get("KAFKA_SUJET_ANALYSES") or kafka.get("sujet_analyses") or defaut.sujet_analyses,
        modele=env.get("SENTIMENT_MODELE") or traitement.get("modele") or defaut.modele,
        intervalle=traitement.get("intervalle") or defaut.intervalle,
        retard=traitement.get("retard") or defaut.retard,
        tweets_par_lot=_entier(traitement.get("tweets_par_lot", defaut.tweets_par_lot), "traitement.tweets_par_lot"),
        points_de_controle=env.get("POINTS_DE_CONTROLE") or defaut.points_de_controle,
        elasticsearch=env.get("ELASTICSEARCH_URL") or stockage.get("elasticsearch") or defaut.elasticsearch,
        kibana=env.get("KIBANA_URL") or stockage.get("kibana") or defaut.kibana,
        retention_jours=_entier(stockage.get("retention_jours", defaut.retention_jours), "stockage.retention_jours"),
        seuils=_seuils(brut.get("alertes") or {}),
        webhook=(env.get("ALERTES_WEBHOOK") or "").strip(),
    )
