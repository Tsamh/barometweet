# barometweet

> **Baromètre + tweet** : prendre la température d'une marque en direct. Ce pipeline de streaming collecte
> les tweets qui citent une marque, en analyse le ton et signale les changements d'humeur au moment où ils
> se produisent.

> Projet en cours de construction : l'ingestion dans Kafka est en place.

## Contexte

Une agence de marketing digital veut suivre ce qui se dit de ses clients sur X (Twitter) pour adapter ses
campagnes et répondre vite aux mécontents. Un bilan quotidien arrive trop tard : une panne ou une polémique
se joue en quelques minutes.

## Architecture visée

```mermaid
flowchart LR
    X[API X<br/>flux filtré] --> P[Producteur Python]
    D[Simulateur<br/>hors ligne] --> P
    P --> K[(Kafka<br/>tweets.bruts)]
    K --> S[Spark Structured Streaming<br/>Hugging Face Transformers]
    S --> E[(Elasticsearch)]
    E --> B[Kibana]
```

## Technologies

| Étape | Choix | Pourquoi |
|---|---|---|
| Collecte | **API X v2** - requests | flux filtré par règles : seuls les tweets utiles sont reçus |
| Transport | **Apache Kafka** | absorbe les pics et permet de rejouer les messages |
| Traitement | **Spark Structured Streaming** | fenêtres temporelles et reprise sur incident |
| Sentiment | **Hugging Face Transformers** | modèle multilingue entraîné sur des tweets |
| Stockage | **Elasticsearch** | recherche plein texte et agrégations rapides sur des données récentes |
| Visualisation | **Kibana** | tableau de bord en direct |

## Avancement

- [x] Configuration (YAML surchargé par `.env`) et règles de suivi par marque
- [x] Client du flux filtré : règles synchronisées, reconnexions progressives, respect des quotas
- [x] Simulateur de tweets, avec un incident périodique sur une marque
- [x] Producteur Kafka idempotent
- [ ] Analyse de sentiment en continu et fenêtres par marque
- [ ] Indexation, tableau de bord et alertes
- [ ] Docker Compose

## Essai rapide

Python 3.10 ou plus récent, et un broker Kafka sur `localhost:9092`.

```bash
pip install -r requirements.txt
python -m barometweet.producteur --demo --debit 20     # tweets simulés
```

Pour de vrais tweets, définir les règles dans `config/barometweet.yml`, copier `.env.example` en `.env`, y
placer le jeton de l'application X, puis lancer la commande sans `--demo`. L'accès au flux filtré dépend de
l'offre souscrite auprès de X.

## Choix techniques

- **Aucune perte silencieuse** : les messages en attente partent avant l'arrêt du producteur, et un message
  non livré fait échouer la commande.
- **Reconnexion** : attente courte après une coupure réseau, exponentielle après une erreur du serveur, et
  jusqu'à la réouverture annoncée lorsque le quota est atteint.
- **Doublons** : la clé Kafka est l'identifiant du tweet, ce qui permet un dédoublonnage en aval.
- **Vie privée** : l'identifiant de l'auteur est remplacé par une empreinte, qui sert seulement à compter les
  comptes distincts.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Les tests du producteur utilisent le broker simulé de librdkafka : les messages passent par le vrai protocole
Kafka, sans service à installer.
