from datetime import datetime, timedelta, timezone

import pytest

from barometweet import alertes
from barometweet.alertes import MINUTE, Seuils, detecter, reference, surveiller

T = datetime(2026, 12, 17, 10, 0, tzinfo=timezone.utc)


def _fenetre(negatifs, volume=None, debut=T):
    return {"sujet": "wave", "debut": debut, "negatifs": negatifs, "volume": volume or negatifs}


def _passe(*valeurs):
    """Valeurs des minutes précédentes, la plus récente en dernier ; None = minute absente."""
    return {T - (len(valeurs) - i) * MINUTE: v for i, v in enumerate(valeurs) if v is not None}


def test_reference_compte_les_minutes_vides():
    assert reference(_passe(4, None, 2), T, Seuils()) == [2, 0, 4]
    assert reference({}, T, Seuils()) == []
    assert reference({T - timedelta(hours=2): 9}, T, Seuils()) == []


def test_afflux_detecte():
    a = detecter(_fenetre(30, 40), _passe(3, 2, 4, 3, 3, 2), Seuils())
    assert (a["negatifs"], a["part_negative"], a["habituel"]) == (30, 0.75, 3)
    assert "30 tweets négatifs à 10:00 UTC (75% des tweets, 3 par minute d'habitude)" in alertes.message(a)


@pytest.mark.parametrize("fenetre, passe", [
    (_fenetre(9), _passe(0, 0, 0, 0, 0, 0)),                   # trop peu de tweets
    (_fenetre(30, 100), _passe(1, 1, 1, 1, 1, 1)),             # part négative faible
    (_fenetre(30), _passe(1, 1, 1)),                           # historique trop court
    (_fenetre(30), _passe(28, 31, 25, 33, 29, 30)),            # niveau habituel pour cette marque
])
def test_pas_d_alerte(fenetre, passe):
    assert detecter(fenetre, passe, Seuils()) is None


def test_reference_stable_pendant_l_incident():
    # les deux premières minutes de l'incident font partie de l'historique et ne masquent pas la troisième
    assert detecter(_fenetre(40), _passe(2, 3, 2, 3, 2, 3, 40, 42), Seuils())


class DepotMemoire:
    def __init__(self, passe):
        self.passe, self.alertes = passe, {}

    def negatifs_par_minute(self, sujet, depuis, avant):
        return {d: n for d, n in self.passe.items() if depuis <= d < avant}

    def alerte_recente(self, sujet, depuis, jusqu_a):
        return any(depuis <= d <= jusqu_a for d in self.alertes)

    def indexer_alerte(self, alerte):
        self.alertes[alerte["debut"]] = alerte


def test_une_seule_notification_par_episode(monkeypatch):
    envois = []
    monkeypatch.setattr(alertes, "notifier", lambda a, w: envois.append(a["debut"]))
    depot = DepotMemoire(_passe(2, 3, 2, 3, 2, 3))
    suite = [_fenetre(20), _fenetre(40), _fenetre(45, debut=T + MINUTE), _fenetre(2, 9, debut=T + 2 * MINUTE)]
    for f in suite:  # la première minute est mise à jour deux fois
        surveiller([f], depot, Seuils())
    assert envois == [T] and depot.alertes[T]["negatifs"] == 40 and len(depot.alertes) == 2
    surveiller([_fenetre(50, debut=T + 20 * MINUTE)], depot, Seuils())
    assert envois == [T, T + 20 * MINUTE]


def test_panne_du_webhook_sans_fuite_de_l_adresse(caplog):
    alerte = detecter(_fenetre(30), _passe(1, 1, 1, 1, 1), Seuils())
    alertes.notifier(alerte, "http://127.0.0.1:1/secret")
    assert "ALERTE wave" in caplog.text and "non envoyée" in caplog.text and "secret" not in caplog.text
