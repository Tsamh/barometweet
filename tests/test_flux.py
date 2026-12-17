"""Les deux flux tournent dans un vrai Spark Structured Streaming ; les messages sont lus dans des fichiers au lieu de Kafka."""
import itertools
import json
from collections import Counter
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

from barometweet import alertes, demo, flux  # noqa: E402
from barometweet.config import Config  # noqa: E402
from barometweet.depot import ALERTES, FENETRES, TWEETS, Depot  # noqa: E402
from barometweet.modele import normaliser, serialiser  # noqa: E402

DEBUT = datetime(2026, 12, 17, 10, 0, tzinfo=timezone.utc)


class Bus:
    """Dossier de fichiers JSON Lines : un fichier correspond à un lot de messages Kafka."""

    def __init__(self, dossier):
        self.dossier, self.numero = dossier, itertools.count()
        dossier.mkdir()

    def deposer(self, *messages):
        lignes = [m if isinstance(m, str) else serialiser(m).decode() for m in messages]
        temporaire = self.dossier / f".{next(self.numero)}"
        temporaire.write_text("\n".join(lignes), encoding="utf-8")
        temporaire.rename(self.dossier / f"{temporaire.name[1:]:0>4}.txt")

    def lire(self, spark):
        return spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(str(self.dossier))


@pytest.fixture
def chaine(spark, elastic, tmp_path):
    cfg = Config(modele="lexique", points_de_controle=str(tmp_path / "points"), elasticsearch=elastic.adresse)
    bruts, analyses, depot = Bus(tmp_path / "bruts"), Bus(tmp_path / "analyses"), Depot(elastic.adresse)

    def publier(lot):
        analyses.deposer(*[l.value for l in lot.select(F.to_json(F.struct(*lot.columns), {"ignoreNullFields": "false"}).alias("value")).collect()])

    def executer():
        flux.demarrer_analyse(bruts.lire(spark), cfg, depot, publier, availableNow=True).awaitTermination()
        flux.demarrer_fenetres(analyses.lire(spark), cfg, depot, availableNow=True).awaitTermination()

    return bruts, analyses, elastic, executer


def _tweet(i, texte="Bravo, super service", secondes=0, sujets=("wave",), auteur="a"):
    return normaliser({"data": {"id": str(i), "text": texte, "author_id": auteur,
                                "created_at": (DEBUT + timedelta(seconds=secondes)).isoformat()},
                       "matching_rules": [{"tag": s} for s in sujets]})


def _tweets(elastic):
    return {i: d for nom, docs in elastic.index.items() if nom.startswith(TWEETS) for i, d in docs.items()}


def test_de_bout_en_bout(chaine):
    bruts, analyses, elastic, executer = chaine
    bruts.deposer(_tweet(1), _tweet(2, "Encore en panne, inadmissible", 59, ("wave", "orange_money"), "b"), "{illisible", '{"texte": "sans id"}')
    bruts.deposer(_tweet(1), _tweet(3, "Une agence à Thiès", 60))  # le tweet 1 arrive deux fois
    executer()
    tweets = _tweets(elastic)
    assert {i: (t["ton"], t["score"]) for i, t in tweets.items()} == {"1": ("positif", 1.0), "2": ("negatif", -1.0), "3": ("neutre", 0.0)}
    assert tweets["2"]["sujets"] == ["orange_money", "wave"] and tweets["2"]["cree_le"] == "2026-12-17T10:00:59.000Z"
    f = elastic.index[FENETRES]
    assert set(f) == {"wave|2026-12-17T10:00:00.000Z", "orange_money|2026-12-17T10:00:00.000Z", "wave|2026-12-17T10:01:00.000Z"}
    assert f["wave|2026-12-17T10:00:00.000Z"] == {"sujet": "wave", "debut": "2026-12-17T10:00:00.000Z", "volume": 2, "positifs": 1, "neutres": 0,
                                                  "negatifs": 1, "score_moyen": 0.0, "auteurs": 2}


def test_reprise_et_analyses_republiees(chaine):
    bruts, analyses, elastic, executer = chaine
    bruts.deposer(_tweet(1))
    executer()
    # après un arrêt, le lot est republié en double et un nouveau tweet arrive dans la même minute
    analyses.deposer({**_tweet(1), "ton": "positif", "score": 1.0})
    bruts.deposer(_tweet(2, "trop lent", 30))
    executer()
    f = elastic.index[FENETRES]["wave|2026-12-17T10:00:00.000Z"]
    assert (f["volume"], f["positifs"], f["negatifs"]) == (2, 1, 1)


def test_incident_simule_declenche_une_alerte(chaine, monkeypatch):
    bruts, _, elastic, executer = chaine
    envois = []
    monkeypatch.setattr(alertes, "notifier", lambda a, w: envois.append(a))
    evenements = itertools.takewhile(lambda e: e["data"]["created_at"] < "2026-12-17T10:09:00",
                                     demo.flux(3, graine=3, debut=DEBUT, dormir=lambda s: None))
    tweets = [normaliser(e) for e in evenements]
    for _, minute in itertools.groupby(tweets, key=lambda t: t["cree_le"][:16]):
        bruts.deposer(*minute)
    executer()
    assert len(_tweets(elastic)) == len(tweets)
    attendu = Counter((s, t["cree_le"][:16]) for t in tweets for s in t["sujets"])
    assert {(d["sujet"], d["debut"][:16]): d["volume"] for d in elastic.index[FENETRES].values()} == attendu
    # l'incident dure de la cinquième à la septième minute, sur la première marque seulement
    assert {i.split("|")[0] for i in elastic.index[ALERTES]} == {demo.MARQUES[0]}
    assert {d["debut"][11:16] for d in elastic.index[ALERTES].values()} == {"10:05", "10:06"}
    assert [(e["sujet"], e["debut"]) for e in envois] == [(demo.MARQUES[0], DEBUT + timedelta(minutes=5))]
