# barometweet

> **Baromètre + tweet** : prendre la température d'une marque en direct. Ce pipeline de streaming collecte
> les tweets qui citent une marque, en analyse le ton et signale les changements d'humeur au moment où ils
> se produisent.

## Contexte

Une agence de marketing digital veut suivre ce qui se dit de ses clients sur X (Twitter) pour adapter ses
campagnes et répondre vite aux mécontents. Un bilan quotidien arrive trop tard : une panne ou une polémique
se joue en quelques minutes.

Le pipeline répond à quatre questions :

- combien de tweets citent chaque marque, minute par minute, et sur quel ton ?
- un afflux de messages négatifs est-il en cours, et dépasse-t-il le niveau habituel de cette marque ?
- que disent les derniers tweets mécontents ?
- quels hashtags accompagnent la conversation ?

## Architecture

```mermaid
flowchart LR
    X[API X<br/>flux filtré] --> P[Producteur Python]
    D[Simulateur<br/>hors ligne] --> P
    P --> K[(Kafka<br/>tweets.bruts)]
    subgraph Spark [Spark Structured Streaming]
        A[analyse<br/>Hugging Face Transformers]
        F[indicateurs par minute<br/>et détection d'afflux]
    end
    K --> A
    A --> K2[(Kafka<br/>tweets.analyses)]
    K2 --> F
    A --> E[(Elasticsearch)]
    F --> E
    F --> W[Webhook<br/>Slack]
    E --> B[Kibana]
```

## Technologies

| Étape | Choix | Pourquoi |
|---|---|---|
| Collecte | **API X v2** - requests | flux filtré par règles : seuls les tweets utiles sont reçus |
| Transport | **Apache Kafka** | absorbe les pics et permet de rejouer les messages |
| Traitement | **Spark Structured Streaming** | fenêtres temporelles, dédoublonnage et reprise sur incident |
| Sentiment | **Hugging Face Transformers** | modèle multilingue entraîné sur des tweets |
| Stockage | **Elasticsearch** | recherche plein texte et agrégations rapides sur des données récentes |
| Visualisation | **Kibana** - Vega-Lite | tableau de bord en direct, décrit en code et installé automatiquement |
| Conteneurisation | Docker Compose | toute la chaîne en une commande |

## Démarrage rapide

### Avec Docker

Prévoir environ 6 Go de mémoire pour Docker.

```bash
cp .env.example .env
docker compose up -d --build
```

Le tableau de bord est sur http://localhost:5601/app/dashboards#/view/barometweet. Par défaut, les tweets sont
simulés : deux marques fictives, et un incident de deux minutes sur la première, cinq minutes après le départ
puis toutes les dix minutes.

Au premier démarrage, le modèle de langue est téléchargé (environ 1 Go). Pour un essai plus léger, mettre
`SENTIMENT_MODELE=lexique` dans `.env` : une courte liste de mots remplace le modèle, ce qui suffit pour les
tweets simulés mais pas pour de vrais messages.

### Suivre de vrais tweets

1. Définir une règle par marque dans `config/barometweet.yml`.
2. Dans `.env`, renseigner `X_BEARER_TOKEN` et ajouter la ligne `PRODUCTEUR_OPTIONS=` (valeur vide).
3. Relancer `docker compose up -d --build`.

L'accès au flux filtré dépend de l'offre souscrite auprès de X.

### Sans Docker

Il faut Python 3.10 ou 3.11, Java 17, et des services Kafka, Elasticsearch et Kibana accessibles. Sous
Windows, préférer Docker ou WSL : Spark y demande des binaires Hadoop supplémentaires.

```bash
pip install -r requirements-traitement.txt
python -m barometweet.installation                     # sujets, index et tableau de bord
python -m barometweet.producteur --demo --debit 5      # premier terminal
python -m barometweet.flux                             # second terminal
```

## Alertes

Une alerte est levée pour une marque quand, sur une minute :

- au moins 10 tweets sont négatifs ;
- ils représentent au moins la moitié des messages ;
- leur nombre dépasse nettement l'habitude : plus de 4 écarts types au-dessus de la médiane des 30 dernières
  minutes.

La médiane et l'écart absolu médian remplacent la moyenne et l'écart type classiques : les premières minutes
d'un incident ne gonflent pas la référence, et la suite de l'incident reste visible. Les minutes sans tweet
comptent pour zéro. Sans cinq minutes d'historique, aucune alerte n'est levée.

Chaque alerte est enregistrée dans Elasticsearch. Une seule notification part par épisode, vers un webhook au
format Slack si `ALERTES_WEBHOOK` est défini. Les seuils se règlent dans `config/barometweet.yml`.

## Choix techniques

- **Aucune perte silencieuse** : les messages en attente partent avant l'arrêt du producteur, et un message
  non livré fait échouer la commande. Un document refusé par Elasticsearch fait échouer le lot Spark, qui est
  rejoué.
- **Pas de doublon** : Spark écarte un tweet déjà vu, et l'identifiant du tweet sert de clé dans
  Elasticsearch. Un lot rejoué après une panne remplace donc les mêmes documents.
- **Un seul passage du modèle** : les tweets analysés repartent dans un second sujet Kafka. Le calcul des
  indicateurs le lit, et d'autres applications peuvent s'y brancher.
- **Minute en cours visible** : les indicateurs sont mis à jour toutes les 10 secondes sans attendre la fin de
  la minute. Un tweet en retard de plus de 2 minutes peut ne plus être compté.
- **Reconnexion à l'API** : attente courte après une coupure réseau, exponentielle après une erreur du
  serveur, et jusqu'à la réouverture annoncée lorsque le quota est atteint.
- **Vie privée** : l'identifiant de l'auteur est remplacé par une empreinte, qui sert seulement à compter les
  comptes distincts. Les tweets sont supprimés après 30 jours ; seuls les indicateurs agrégés restent.

**Limites.** Le modèle juge le ton général d'un message, pas l'avis sur chaque marque quand plusieurs sont
citées, et l'ironie lui échappe souvent. L'écriture dans Elasticsearch passe par le pilote Spark, ce qui
convient à quelques centaines de tweets par seconde, pas davantage.

## Données dans Elasticsearch

| Index | Contenu |
|---|---|
| `barometweet-tweets-AAAA.MM.JJ` | un document par tweet : texte, ton, score de -1 à 1, marques, hashtags, engagement |
| `barometweet-fenetres` | par marque et par minute : volume, nombre de tweets par ton, score moyen, auteurs distincts |
| `barometweet-alertes` | afflux détectés, avec le niveau habituel et le seuil appliqué |

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Les tests font tourner les deux flux dans un vrai Spark Structured Streaming, dont un incident simulé du
premier tweet à l'alerte. Le producteur est testé avec le broker simulé de librdkafka. Elasticsearch et Kibana
sont remplacés par un petit serveur HTTP, et les messages lus par Spark viennent de fichiers plutôt que de
Kafka : la liaison entre les vrais services se vérifie avec Docker Compose.

## Organisation

```
barometweet/
  source_x.py, demo.py     tweets réels ou simulés
  producteur.py, modele.py publication dans Kafka
  sentiment.py, flux.py    analyse et indicateurs avec Spark
  alertes.py               détection d'afflux et notification
  depot.py, kibana.py      index Elasticsearch et tableau de bord
  installation.py          préparation des services
config/                    marques suivies, traitement, seuils d'alerte
tests/
```
