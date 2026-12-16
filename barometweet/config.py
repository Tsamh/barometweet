"""Lecture de la configuration : fichier YAML, surchargé par les variables d'environnement."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from dotenv import load_dotenv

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
    kafka, defaut = brut.get("kafka") or {}, Config()
    return Config(
        regles=regles,
        kafka_bootstrap=env.get("KAFKA_BOOTSTRAP") or kafka.get("bootstrap") or defaut.kafka_bootstrap,
        sujet=env.get("KAFKA_SUJET") or kafka.get("sujet") or defaut.sujet,
        jeton=(env.get("X_BEARER_TOKEN") or "").strip(),
    )
