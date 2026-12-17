"""Prépare Kafka (sujets), Elasticsearch (rétention, modèles d'index) et Kibana (tableau de bord). Peut être relancé sans risque.

Utilisation :
    python -m barometweet.installation
"""
from __future__ import annotations

import logging

import requests
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from elasticsearch import ApiError, TransportError

from . import kibana
from .config import ConfigError, charger_config
from .depot import Depot

log = logging.getLogger("barometweet")
RETENTION_KAFKA = 3 * 24 * 3600 * 1000  # trois jours, en millisecondes : de quoi rejouer un week-end


def creer_sujets(bootstrap: str, sujets: list[str], partitions: int = 2) -> None:
    """Les sujets doivent exister avant le démarrage de Spark, qui refuse de lire un sujet inconnu."""
    client = AdminClient({"bootstrap.servers": bootstrap})  # la référence doit vivre jusqu'à la dernière réponse
    demandes = client.create_topics(
        [NewTopic(s, partitions, 1, config={"retention.ms": str(RETENTION_KAFKA)}) for s in sujets], request_timeout=30)
    for demande in demandes.values():
        try:
            demande.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    try:
        cfg = charger_config()
        creer_sujets(cfg.kafka_bootstrap, [cfg.sujet, cfg.sujet_analyses])
        log.info("Kafka prêt : %s, %s", cfg.sujet, cfg.sujet_analyses)
        Depot(cfg.elasticsearch).installer(cfg.retention_jours)
        log.info("Elasticsearch prêt, tweets conservés %d jours", cfg.retention_jours)
        log.info("Kibana : %d objets importés, tableau de bord sur %s/app/dashboards#/view/barometweet", kibana.importer(cfg.kibana), cfg.kibana)
    except (ConfigError, KafkaException, ApiError, TransportError, requests.RequestException, RuntimeError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
