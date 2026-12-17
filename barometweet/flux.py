"""Traitement continu avec Spark Structured Streaming.

Deux flux tournent dans la même application :
1. analyse : tweets.bruts -> dédoublonnage et analyse de sentiment -> Elasticsearch et sujet tweets.analyses ;
2. fenêtres : tweets.analyses -> indicateurs par marque et par minute -> Elasticsearch et alertes.
Le sujet intermédiaire évite d'appliquer le modèle deux fois et peut servir à d'autres consommateurs.

Utilisation :
    python -m barometweet.flux
"""
from __future__ import annotations

import logging
import os
import signal
import sys
from datetime import timezone
from typing import Callable, Iterator

import pandas as pd
from pyspark import StorageLevel
from pyspark import __version__ as VERSION_SPARK
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, StringType, StructField, StructType, TimestampType)

from .alertes import surveiller
from .config import Config, ConfigError, charger_config
from .depot import Depot
from .sentiment import charger

log = logging.getLogger("barometweet")
CONNECTEUR = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{VERSION_SPARK}"

_CHAMPS = [
    StructField("tweet_id", StringType()), StructField("texte", StringType()), StructField("auteur", StringType()),
    StructField("langue", StringType()), StructField("cree_le", TimestampType()), StructField("sujets", ArrayType(StringType())),
    StructField("hashtags", ArrayType(StringType())), StructField("retweets", IntegerType()), StructField("likes", IntegerType()),
    StructField("reponses", IntegerType())]
SCHEMA_TWEET = StructType(_CHAMPS)
SCHEMA_TON = StructType([StructField("ton", StringType()), StructField("score", DoubleType())])
SCHEMA_ANALYSE = StructType(_CHAMPS + SCHEMA_TON.fields)


def session_spark(nom: str = "barometweet", paquets: str = CONNECTEUR) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # même interpréteur pour les processus de Spark
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    constructeur = (SparkSession.builder.appName(nom).master(os.environ.get("SPARK_MASTER", "local[2]"))
                    .config("spark.driver.host", "127.0.0.1")
                    .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
                    .config("spark.sql.session.timeZone", "UTC")
                    # chaque partition garde son état : un petit nombre suffit pour quelques dizaines de tweets par seconde
                    .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_PARTITIONS", "2"))
                    .config("spark.ui.enabled", "false"))
    if paquets:
        constructeur = constructeur.config("spark.jars.packages", paquets)
    return constructeur.getOrCreate()


# --- Transformations (indépendantes de Kafka) -------------------------------------------------------------

def decoder(messages: DataFrame, schema: StructType) -> DataFrame:
    """Colonne `value` (JSON) vers des colonnes typées ; un message illisible ou incomplet est écarté."""
    lus = messages.select(F.from_json(F.col("value").cast("string"), schema).alias("t")).select("t.*")
    return lus.where(F.col("tweet_id").isNotNull() & F.col("texte").isNotNull() & F.col("cree_le").isNotNull())


def sans_doublons(tweets: DataFrame, retard: str) -> DataFrame:
    return tweets.withWatermark("cree_le", retard).dropDuplicatesWithinWatermark(["tweet_id"])


def avec_sentiment(tweets: DataFrame, modele: str) -> DataFrame:
    @F.pandas_udf(SCHEMA_TON)
    def evaluer(lots: Iterator[pd.Series]) -> Iterator[pd.DataFrame]:
        analyseur = charger(modele)
        for textes in lots:
            yield pd.DataFrame(analyseur.analyser(textes.tolist()), columns=["ton", "score"])

    return tweets.withColumn("_t", evaluer("texte")).select(*tweets.columns, "_t.ton", "_t.score")


def par_minute(analyses: DataFrame) -> DataFrame:
    """Indicateurs par marque et par minute ; un tweet qui cite deux marques compte pour chacune."""
    def nombre(ton: str):
        return F.count_if(F.col("ton") == ton).cast("int")

    return (analyses.withColumn("sujet", F.explode("sujets"))
            .groupBy(F.window("cree_le", "1 minute"), "sujet")
            .agg(F.count("*").cast("int").alias("volume"), nombre("positif").alias("positifs"), nombre("neutre").alias("neutres"),
                 nombre("negatif").alias("negatifs"), F.round(F.avg("score"), 4).alias("score_moyen"),
                 F.approx_count_distinct("auteur").cast("int").alias("auteurs"))
            .select("sujet", F.col("window.start").alias("debut"), "volume", "positifs", "neutres", "negatifs", "score_moyen", "auteurs"))


# --- Flux -------------------------------------------------------------------------------------------------

def lire_sujet(spark: SparkSession, cfg: Config, sujet: str) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap).option("subscribe", sujet)
            .option("startingOffsets", "earliest")  # premier démarrage seulement : ensuite, reprise au point de contrôle
            .option("maxOffsetsPerTrigger", cfg.tweets_par_lot)
            .load())


def publier_analyses(cfg: Config) -> Callable[[DataFrame], None]:
    def publier(lot: DataFrame) -> None:
        (lot.select(F.col("tweet_id").alias("key"), F.to_json(F.struct(*lot.columns), {"ignoreNullFields": "false"}).alias("value"))
         .write.format("kafka").option("kafka.bootstrap.servers", cfg.kafka_bootstrap).option("topic", cfg.sujet_analyses).save())
    return publier


def _demarrer(donnees: DataFrame, nom: str, cfg: Config, mode: str, traiter, **declencheur) -> StreamingQuery:
    return (donnees.writeStream.queryName(nom).outputMode(mode).foreachBatch(traiter)
            .option("checkpointLocation", f"{cfg.points_de_controle}/{nom}")
            .trigger(**(declencheur or {"processingTime": cfg.intervalle})).start())


def demarrer_analyse(messages: DataFrame, cfg: Config, depot, publier: Callable[[DataFrame], None], **declencheur) -> StreamingQuery:
    analyses = avec_sentiment(sans_doublons(decoder(messages, SCHEMA_TWEET), cfg.retard), cfg.modele)

    def traiter(lot: DataFrame, numero: int) -> None:
        lot.persist(StorageLevel.MEMORY_AND_DISK)  # le lot est écrit deux fois, le modèle ne doit tourner qu'une fois
        try:
            nombre = depot.indexer_tweets(l.asDict() for l in lot.toLocalIterator())
            if nombre:
                publier(lot)
                log.info("analyse, lot %d : %d tweets", numero, nombre)
        finally:
            lot.unpersist()

    return _demarrer(analyses, "analyse", cfg, "append", traiter, **declencheur)


def demarrer_fenetres(messages: DataFrame, cfg: Config, depot, **declencheur) -> StreamingQuery:
    # un lot d'analyse rejoué republie ses tweets : second dédoublonnage avant de compter
    fenetres = par_minute(sans_doublons(decoder(messages, SCHEMA_ANALYSE), cfg.retard))

    def traiter(lot: DataFrame, numero: int) -> None:
        lignes = [{**l.asDict(), "debut": l["debut"].replace(tzinfo=timezone.utc)} for l in lot.collect()]
        if lignes:
            depot.indexer_fenetres(lignes)
            surveiller(lignes, depot, cfg.seuils, cfg.webhook)
            log.info("fenêtres, lot %d : %d mises à jour", numero, len(lignes))

    # mode update : la minute en cours est publiée sans attendre sa fermeture
    return _demarrer(fenetres, "fenetres", cfg, "update", traiter, **declencheur)


def _arreter(*_):
    raise KeyboardInterrupt


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    logging.getLogger("elastic_transport").setLevel(logging.WARNING)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    signal.signal(signal.SIGTERM, _arreter)  # docker stop
    try:
        cfg = charger_config()
    except ConfigError as exc:
        log.error("%s", exc)
        return 1
    spark = session_spark()
    spark.sparkContext.setLogLevel("WARN")
    depot = Depot(cfg.elasticsearch)
    log.info("modèle de sentiment : %s", cfg.modele)
    try:
        demarrer_analyse(lire_sujet(spark, cfg, cfg.sujet), cfg, depot, publier_analyses(cfg))
        demarrer_fenetres(lire_sujet(spark, cfg, cfg.sujet_analyses), cfg, depot)
        spark.streams.awaitAnyTermination()  # si un flux échoue, l'application s'arrête et Docker la relance
    except KeyboardInterrupt:
        return 0
    except Exception as exc:
        log.error("arrêt du traitement : %s", exc)
        return 1
    finally:
        for requete in spark.streams.active:
            requete.stop()
        spark.stop()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
