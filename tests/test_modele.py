import json

import pytest

from barometweet.modele import normaliser, serialiser


def _evenement(**donnees):
    return {"data": {"id": "1", "text": "Très  bien\n#Wave", "created_at": "2026-12-16T10:00:00.000Z", "author_id": "42", "lang": "fr",
                     "public_metrics": {"like_count": 3, "retweet_count": -1}, "entities": {"hashtags": [{"tag": "Wave"}]}, **donnees},
            "matching_rules": [{"id": "9", "tag": "wave"}, {"id": "8", "tag": "wave"}]}


def test_normalisation():
    m = normaliser(_evenement())
    assert (m["texte"], m["cree_le"], m["sujets"], m["hashtags"]) == ("Très bien #Wave", "2026-12-16T10:00:00.000Z", ["wave"], ["wave"])
    assert (m["likes"], m["retweets"], m["reponses"]) == (3, 0, 0)
    assert m["auteur"] and "42" != m["auteur"]
    assert json.loads(serialiser(m)) == m and "Très".encode() in serialiser(m)


def test_fuseau_ramene_en_utc():
    assert normaliser(_evenement(created_at="2026-12-16T12:00:00+02:00"))["cree_le"] == "2026-12-16T10:00:00.000Z"


@pytest.mark.parametrize("donnees", [{"id": None}, {"text": "  "}, {"created_at": "hier"}, {"created_at": None}])
def test_tweet_inexploitable(donnees):
    assert normaliser(_evenement(**donnees)) is None


def test_evenement_sans_donnees():
    assert normaliser({}) is None
