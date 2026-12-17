# Deux images : "collecte" (légère) et "traitement" (Java, Spark et modèle de langue)
FROM python:3.11-slim-bookworm AS collecte
WORKDIR /app
RUN useradd --create-home --uid 1000 app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY config config
COPY barometweet barometweet
USER app
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "barometweet.producteur"]

FROM python:3.11-slim-bookworm AS traitement
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN useradd --create-home --uid 1000 app \
    && mkdir -p /donnees/points /donnees/modeles && chown -R app /donnees
COPY requirements.txt requirements-traitement.txt ./
# torch sans les bibliothèques pour carte graphique : image plus légère de plusieurs Go
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu "torch>=2.6,<3" \
    && pip install --no-cache-dir -r requirements-traitement.txt
COPY config config
COPY barometweet barometweet
USER app
# le connecteur Kafka est téléchargé à la construction, pas à chaque démarrage
RUN python -c "from barometweet.flux import session_spark; session_spark().stop()"
ENV PYTHONUNBUFFERED=1 POINTS_DE_CONTROLE=/donnees/points HF_HOME=/donnees/modeles
CMD ["python", "-m", "barometweet.flux"]
