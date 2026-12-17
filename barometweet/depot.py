"""Stockage dans Elasticsearch : modèles d'index, écriture idempotente et lectures utiles aux alertes."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

from elasticsearch import Elasticsearch, helpers

TWEETS, FENETRES, ALERTES = "barometweet-tweets", "barometweet-fenetres", "barometweet-alertes"
POLITIQUE = "barometweet-tweets"

_MOT, _DATE, _ENTIER, _REEL = {"type": "keyword"}, {"type": "date"}, {"type": "integer"}, {"type": "float"}
MAPPINGS = {
    TWEETS: {"tweet_id": _MOT, "texte": {"type": "text"}, "auteur": _MOT, "langue": _MOT, "cree_le": _DATE, "sujets": _MOT,
             "hashtags": _MOT, "retweets": _ENTIER, "likes": _ENTIER, "reponses": _ENTIER, "ton": _MOT, "score": _REEL},
    FENETRES: {"sujet": _MOT, "debut": _DATE, "volume": _ENTIER, "positifs": _ENTIER, "neutres": _ENTIER, "negatifs": _ENTIER,
               "score_moyen": _REEL, "auteurs": _ENTIER},
    ALERTES: {"sujet": _MOT, "debut": _DATE, "negatifs": _ENTIER, "volume": _ENTIER, "part_negative": _REEL, "habituel": _REEL,
              "seuil": _REEL},
}


def iso(instant: datetime) -> str:
    """Spark renvoie des dates sans fuseau, exprimées en UTC."""
    instant = instant.replace(tzinfo=timezone.utc) if instant.tzinfo is None else instant.astimezone(timezone.utc)
    return instant.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _lire_date(texte: str) -> datetime:
    return datetime.fromisoformat(texte.replace("Z", "+00:00"))


class Depot:
    def __init__(self, adresse: str, client: Elasticsearch | None = None):
        # les nouveaux essais couvrent un redémarrage d'Elasticsearch sans arrêter le flux
        self.es = client or Elasticsearch(adresse, request_timeout=30, max_retries=5, retry_on_timeout=True,
                                          retry_on_status=(429, 502, 503, 504))

    def installer(self, retention_jours: int) -> None:
        """Crée ou met à jour la politique de rétention et les modèles d'index. Peut être relancé sans risque."""
        self.es.ilm.put_lifecycle(name=POLITIQUE, policy={"phases": {
            "hot": {"actions": {}}, "delete": {"min_age": f"{retention_jours}d", "actions": {"delete": {}}}}})
        for nom, champs in MAPPINGS.items():
            reglages = {"number_of_shards": 1, "number_of_replicas": 0}
            if nom == TWEETS:
                reglages["index.lifecycle.name"] = POLITIQUE
            self.es.indices.put_index_template(
                name=nom, index_patterns=[f"{nom}-*" if nom == TWEETS else nom],
                template={"settings": reglages, "mappings": {"dynamic": "strict", "properties": champs}})
            if nom != TWEETS and not self.es.indices.exists(index=nom):
                self.es.indices.create(index=nom)

    def _ecrire(self, actions: Iterable[dict], rafraichir: bool = False) -> int:
        # helpers.bulk lève une erreur si un document est refusé : Spark rejoue alors le lot
        return helpers.bulk(self.es, actions, refresh=rafraichir, max_retries=5)[0]

    def indexer_tweets(self, tweets: Iterable[dict]) -> int:
        """Un index par jour de publication ; l'identifiant du tweet évite les doublons si un lot est rejoué."""
        def actions():
            for t in tweets:
                date = iso(t["cree_le"])
                yield {"_index": f"{TWEETS}-{date[:10].replace('-', '.')}", "_id": t["tweet_id"], "_source": {**t, "cree_le": date}}
        return self._ecrire(actions())

    def indexer_fenetres(self, fenetres: Iterable[dict]) -> int:
        return self._ecrire(({"_index": FENETRES, "_id": _cle(f), "_source": {**f, "debut": iso(f["debut"])}} for f in fenetres),
                            rafraichir=True)

    def indexer_alerte(self, alerte: dict) -> None:
        self._ecrire([{"_index": ALERTES, "_id": _cle(alerte), "_source": {**alerte, "debut": iso(alerte["debut"])}}], rafraichir=True)

    def _chercher(self, index: str, sujet: str, periode: dict, taille: int) -> list[dict]:
        rep = self.es.search(index=index, size=taille, query={"bool": {"filter": [
            {"term": {"sujet": sujet}}, {"range": {"debut": periode}}]}})
        return [h["_source"] for h in rep["hits"]["hits"]]

    def negatifs_par_minute(self, sujet: str, depuis: datetime, avant: datetime) -> dict[datetime, int]:
        docs = self._chercher(FENETRES, sujet, {"gte": iso(depuis), "lt": iso(avant)}, 1000)
        return {_lire_date(d["debut"]): d["negatifs"] for d in docs}

    def alerte_recente(self, sujet: str, depuis: datetime, jusqu_a: datetime) -> bool:
        return bool(self._chercher(ALERTES, sujet, {"gte": iso(depuis), "lte": iso(jusqu_a)}, 1))


def _cle(doc: dict) -> str:
    return f"{doc['sujet']}|{iso(doc['debut'])}"
