import json
from concurrent.futures import Future
from datetime import datetime, timedelta, timezone

import pytest
from confluent_kafka import KafkaError, KafkaException
from elasticsearch.helpers import BulkIndexError

from barometweet import installation, kibana
from barometweet.depot import ALERTES, FENETRES, TWEETS, Depot

T = datetime(2026, 12, 17, 23, 59, tzinfo=timezone.utc)


def _tweet(i, cree_le=T):
    return {"tweet_id": str(i), "texte": "a", "cree_le": cree_le, "ton": "neutre", "score": 0.0}


def test_tweets_par_jour_et_sans_doublon(elastic):
    depot = Depot(elastic.adresse)
    lot = [_tweet(1), _tweet(2, T + timedelta(minutes=1))]
    assert depot.indexer_tweets(lot) == depot.indexer_tweets(lot) == 2  # lot rejoué
    assert {i: list(d) for i, d in elastic.index.items()} == {f"{TWEETS}-2026.12.17": ["1"], f"{TWEETS}-2026.12.18": ["2"]}
    assert elastic.index[f"{TWEETS}-2026.12.17"]["1"]["cree_le"] == "2026-12-17T23:59:00.000Z"
    assert depot.indexer_tweets([]) == 0


def test_document_refuse_fait_echouer_le_lot(elastic):
    elastic.refuser = True
    with pytest.raises(BulkIndexError):
        Depot(elastic.adresse).indexer_tweets([_tweet(1)])


def test_historique_et_alertes(elastic):
    depot = Depot(elastic.adresse)
    minute = timedelta(minutes=1)
    depot.indexer_fenetres([{"sujet": s, "debut": T - i * minute, "negatifs": i} for i in range(4) for s in ("wave", "autre")])
    assert depot.negatifs_par_minute("wave", T - 2 * minute, T) == {T - 2 * minute: 2, T - minute: 1}
    assert not depot.alerte_recente("wave", T - 10 * minute, T)
    depot.indexer_alerte({"sujet": "wave", "debut": T})
    assert depot.alerte_recente("wave", T - 10 * minute, T) and not depot.alerte_recente("autre", T - 10 * minute, T)


class FauxAdmin:
    """Broker où un sujet existe déjà ; `erreur` simule une panne."""
    erreur = KafkaError.TOPIC_ALREADY_EXISTS

    def __init__(self, reglages):
        pass

    def create_topics(self, sujets, **options):
        reponses = {s.topic: Future() for s in sujets}
        for nom, reponse in reponses.items():
            if nom == "tweets.bruts":
                reponse.set_exception(KafkaException(KafkaError(self.erreur)))
            else:
                reponse.set_result(None)
        return reponses


def test_sujet_kafka_existant_accepte_mais_pas_une_panne(monkeypatch):
    monkeypatch.setattr(installation, "AdminClient", FauxAdmin)
    installation.creer_sujets("x", ["tweets.bruts", "tweets.analyses"])
    monkeypatch.setattr(FauxAdmin, "erreur", KafkaError._TIMED_OUT)
    with pytest.raises(KafkaException):
        installation.creer_sujets("x", ["tweets.bruts"])


def test_installation_relancable(elastic, monkeypatch):
    monkeypatch.setattr(installation, "AdminClient", FauxAdmin)
    monkeypatch.setenv("ELASTICSEARCH_URL", elastic.adresse)
    monkeypatch.setenv("KIBANA_URL", elastic.adresse)
    assert installation.main() == installation.main() == 0
    modele = elastic.configuration[f"/_index_template/{TWEETS}"]
    assert modele["index_patterns"] == [f"{TWEETS}-*"] and modele["template"]["settings"]["index.lifecycle.name"] == TWEETS
    assert elastic.configuration[f"/_ilm/policy/{TWEETS}"]["policy"]["phases"]["delete"]["min_age"] == "30d"
    assert set(elastic.index) == {FENETRES, ALERTES} and len(elastic.imports) == 2


def test_installation_sans_kibana(elastic, monkeypatch, caplog):
    monkeypatch.setattr(installation, "AdminClient", FauxAdmin)
    monkeypatch.setenv("ELASTICSEARCH_URL", elastic.adresse)
    monkeypatch.setenv("KIBANA_URL", "http://127.0.0.1:1")
    assert installation.main() == 1 and "127.0.0.1" in caplog.text


def test_tableau_de_bord_coherent():
    *vues, tableau = kibana.objets()
    assert [v["attributes"]["title"] for v in vues] == [f"{TWEETS}-*", FENETRES, ALERTES]
    panneaux = json.loads(tableau["attributes"]["panelsJSON"])
    cases = [(x, y) for p in panneaux for g in [p["gridData"]] for x in range(g["x"], g["x"] + g["w"]) for y in range(g["y"], g["y"] + g["h"])]
    assert len(cases) == len(set(cases)) and max(x for x, _ in cases) < 48  # aucun chevauchement
    for p in panneaux:
        assert json.loads(p["embeddableConfig"]["savedVis"]["params"]["spec"])["$schema"] == kibana.SCHEMA
