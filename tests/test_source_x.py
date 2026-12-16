import io
import itertools
import json
import time

import pytest
import requests

from barometweet.config import Regle
from barometweet.source_x import ClientX, SourceError


def _reponse(code=200, corps=b"", entetes=None):
    rep = requests.Response()
    rep.status_code, rep.raw = code, io.BytesIO(corps if isinstance(corps, bytes) else json.dumps(corps).encode())
    rep.headers.update(entetes or {})
    return rep


class Session:
    """Rejoue une liste de réponses ; une exception de la liste est levée."""

    def __init__(self, *reponses):
        self.reponses, self.appels, self.headers = list(reponses), [], {}

    def request(self, methode, url, **options):
        self.appels.append((methode, options.get("json")))
        rep = self.reponses.pop(0)
        if isinstance(rep, Exception):
            raise rep
        return rep

    def get(self, url, **options):
        return self.request("GET", url, **options)


def _client(*reponses):
    pauses = []
    return ClientX("jeton", Session(*reponses), pauses.append), pauses


def _ligne(i):
    return json.dumps({"data": {"id": str(i)}}).encode() + b"\r\n"


def test_jeton_obligatoire():
    with pytest.raises(SourceError, match="X_BEARER_TOKEN"):
        ClientX("")


def test_regles_synchronisees():
    client, _ = _client(_reponse(corps={"data": [{"id": "1", "value": "a", "tag": "a"}, {"id": "2", "value": "vieux", "tag": "b"}]}),
                        _reponse(corps={}), _reponse(201, {}))
    assert client.synchroniser_regles([Regle("a", "a"), Regle("b", "neuf")]) == (1, 1)
    assert client.session.appels[1:] == [("POST", {"delete": {"ids": ["2"]}}), ("POST", {"add": [{"tag": "b", "value": "neuf"}]})]


def test_regles_deja_a_jour():
    client, _ = _client(_reponse(corps={"data": [{"id": "1", "value": "a", "tag": "a"}]}))
    assert client.synchroniser_regles([Regle("a", "a")]) == (0, 0) and len(client.session.appels) == 1


def test_regle_refusee():
    client, _ = _client(_reponse(corps={}), _reponse(200, {"errors": [{"title": "Invalid Rule"}]}))
    with pytest.raises(SourceError, match="Invalid Rule"):
        client.synchroniser_regles([Regle("a", "((")])


def test_flux_reprend_apres_coupures():
    client, pauses = _client(
        _reponse(corps=_ligne(1) + b"\r\n" + b"{illisible\r\n" + _ligne(2)),       # fermeture par le serveur
        requests.ConnectionError(), _reponse(503), _reponse(503), _reponse(corps=_ligne(3)), _reponse(503), _reponse(corps=_ligne(4)))
    assert [e["data"]["id"] for e in itertools.islice(client.lire(), 4)] == ["1", "2", "3", "4"]
    # linéaire pour le réseau, exponentielle pour le serveur, remise à zéro dès qu'un tweet arrive
    assert pauses == [0.25, 0.5, 5, 10, 0.25, 5]


def test_quota_attend_la_reouverture():
    client, pauses = _client(_reponse(429, entetes={"x-rate-limit-reset": str(int(time.time()) + 300)}), _reponse(corps=_ligne(1)))
    next(client.lire())
    assert 290 < pauses[0] <= 300


def test_jeton_refuse_sans_nouvel_essai():
    client, pauses = _client(_reponse(401, {"title": "Unauthorized"}))
    with pytest.raises(SourceError, match="401.*Unauthorized"):
        next(client.lire())
    assert not pauses
