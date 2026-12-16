"""Ingestion : flux de tweets (API X ou simulation) vers un sujet Kafka.

Utilisation :
    python -m barometweet.producteur                       # règles de la configuration, jeton dans .env
    python -m barometweet.producteur --demo --debit 20     # tweets simulés
"""
from __future__ import annotations

import argparse
import logging
import signal
from dataclasses import dataclass
from typing import Iterable

from confluent_kafka import KafkaException, Producer

from . import demo
from .config import ConfigError, charger_config
from .modele import normaliser, serialiser
from .source_x import ClientX, SourceError

log = logging.getLogger("barometweet")


@dataclass
class Bilan:
    recus: int = 0
    ignores: int = 0
    livres: int = 0
    echecs: int = 0


def creer_producteur(bootstrap: str, **options) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "barometweet",
        # pas de doublon ni de perte en cas de nouvel essai réseau
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 50,
        "delivery.timeout.ms": 60_000,
        **options,
    })


def publier(evenements: Iterable[dict], producteur: Producer, sujet: str, maximum: int = 0, journal_tous: int = 500) -> Bilan:
    """Publie les tweets valides ; la clé est l'identifiant, un même tweet va donc toujours dans la même partition."""
    bilan = Bilan()

    def livraison(erreur, _message):
        if erreur is None:
            bilan.livres += 1
        else:
            bilan.echecs += 1
            log.error("message non livré : %s", erreur)

    try:
        for evenement in evenements:
            bilan.recus += 1
            message = normaliser(evenement)
            if message is None:
                bilan.ignores += 1
            else:
                while True:
                    try:
                        producteur.produce(sujet, key=message["tweet_id"], value=serialiser(message), on_delivery=livraison)
                        break
                    except BufferError:  # broker lent : on laisse la file se vider au lieu de perdre le tweet
                        producteur.poll(0.5)
            producteur.poll(0)
            if bilan.recus % journal_tous == 0:
                log.info("%s", bilan)
            if maximum and bilan.recus >= maximum:
                break
    finally:
        # arrêt demandé ou erreur : les messages en attente partent avant de rendre la main
        restants = producteur.flush(30)
        if restants:
            log.error("%d messages encore en attente à l'arrêt", restants)
        log.info("%s", bilan)
    return bilan


def _arreter(*_):
    raise KeyboardInterrupt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tweets en temps réel vers Kafka")
    parser.add_argument("--demo", action="store_true", help="tweets simulés, sans compte développeur X")
    parser.add_argument("--debit", type=float, default=5, help="tweets simulés par seconde (avec --demo)")
    parser.add_argument("--maximum", type=int, default=0, help="s'arrêter après ce nombre de tweets (0 = sans fin)")
    args = parser.parse_args(argv)
    if args.debit <= 0:
        parser.error("--debit doit être strictement positif")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    signal.signal(signal.SIGTERM, _arreter)  # docker stop
    try:
        cfg = charger_config()
        if args.demo:
            evenements = demo.flux(args.debit)
        else:
            client = ClientX(cfg.jeton)
            log.info("règles : %d ajoutées, %d supprimées", *client.synchroniser_regles(cfg.regles))
            evenements = client.lire()
        bilan = publier(evenements, creer_producteur(cfg.kafka_bootstrap), cfg.sujet, args.maximum)
    except KeyboardInterrupt:
        return 0
    except (ConfigError, SourceError, KafkaException) as exc:
        log.error("%s", exc)
        return 1
    return 1 if bilan.echecs else 0


if __name__ == "__main__":
    raise SystemExit(main())
