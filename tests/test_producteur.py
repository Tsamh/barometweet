import itertools
import json
from collections import Counter
from datetime import datetime, timezone

import pytest
from confluent_kafka import Consumer

from barometweet import demo, producteur
from barometweet.modele import normaliser

DEBUT = datetime(2026, 12, 16, tzinfo=timezone.utc)


def _flux(**kw):
    return demo.flux(5, graine=1, debut=DEBUT, dormir=lambda s: None, **kw)


@pytest.fixture
def kafka():
    """Broker simulé intégré à librdkafka : il parle le vrai protocole Kafka sur un port local."""
    p = producteur.creer_producteur("", **{"test.mock.num.brokers": 1})
    courtier = next(iter(p.list_topics(timeout=10).brokers.values()))
    yield p, f"{courtier.host}:{courtier.port}"


def _consommer(adresse, sujet, nombre):
    c = Consumer({"bootstrap.servers": adresse, "group.id": "test", "auto.offset.reset": "earliest"})
    c.subscribe([sujet])
    try:
        return [m for m in c.consume(nombre, timeout=20) if not m.error()]
    finally:
        c.close()


def test_publication_jusqu_au_consommateur(kafka):
    p, adresse = kafka
    evenements = [*itertools.islice(_flux(), 50), {"data": {"id": "sans texte"}}]
    assert producteur.publier(evenements, p, "tweets") == producteur.Bilan(recus=51, ignores=1, livres=50)
    messages = _consommer(adresse, "tweets", 50)
    recus = {m.key().decode(): json.loads(m.value()) for m in messages}
    assert recus == {e["data"]["id"]: normaliser(e) for e in evenements[:50]}


def test_maximum(kafka):
    assert producteur.publier(_flux(), kafka[0], "tweets", maximum=7).livres == 7


def test_messages_en_attente_livres_a_l_arret(kafka):
    def interrompu():
        yield from itertools.islice(_flux(), 10)
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        producteur.publier(interrompu(), kafka[0], "tweets")
    assert len(_consommer(kafka[1], "tweets", 10)) == 10


def test_demo_simule_un_incident():
    tweets = list(itertools.islice(_flux(), 4000))
    assert tweets[:20] == list(itertools.islice(_flux(), 20))
    assert all(normaliser(t) for t in tweets) and len({t["data"]["id"] for t in tweets}) == 4000
    negatifs = tuple(x.split("{m}")[0] or x.split("{m}")[1] for x in demo.TEXTES["negatif"])
    calme, incident = Counter(), Counter()
    for t in tweets:
        s = (datetime.fromisoformat(t["data"]["created_at"].replace("Z", "+00:00")) - DEBUT).total_seconds()
        if t["matching_rules"][0]["tag"] == demo.MARQUES[0] and s < demo.CYCLE:
            (incident if demo.en_incident(s) else calme)[any(n in t["data"]["text"] for n in negatifs)] += 1
    assert incident[True] / incident.total() > 0.7 > 0.3 > calme[True] / calme.total()


def test_sans_jeton_message_clair(monkeypatch, caplog):
    monkeypatch.setenv("X_BEARER_TOKEN", "")
    assert producteur.main([]) == 1
    assert "X_BEARER_TOKEN" in caplog.text
