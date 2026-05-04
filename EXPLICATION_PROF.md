# Explication Complète du Projet Big Data Météo

---

## 1. Pourquoi ce projet est un projet Big Data ?

Le Big Data se définit par les **3V** :

| V | Définition | Dans notre projet |
|---|---|---|
| **Volume** | Grande quantité de données | 21 villes × toutes les 30s = des milliers de mesures |
| **Velocity** | Données qui arrivent vite | Données météo en temps réel, flux continu |
| **Variety** | Données de types différents | Température, vent, humidité, description, pays... |

Notre projet collecte des données météo **en temps réel** depuis Internet,
les transporte via **Apache Kafka**, les traite via **Apache Spark**,
et les affiche dans un **dashboard web interactif**.

---

## 2. Architecture complète du projet

```
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│   🌐 OpenWeatherMap API                                         │
│   (source de données météo mondiales)                           │
│           │                                                     │
│           ▼                                                     │
│   📤 producer.py                                                │
│   (collecte les données et les envoie à Kafka)                  │
│           │                                                     │
│           ▼                                                     │
│   📨 Apache Kafka  ←─── cœur du système ───►                   │
│   topic: "meteo"                                                │
│           │                                                     │
│    ┌──────┼──────────────┐                                      │
│    ▼      ▼              ▼                                      │
│  🌐     💾            ⚡                                        │
│ dashboard  save_data   spark_streaming                          │
│ (Flask)   (CSV)        (alertes temps réel)                     │
│                │                                                │
│                ▼                                                │
│        meteo_historique.csv                                     │
│                │                                                │
│                ▼                                                │
│        🔥 spark_batch.py                                        │
│        (statistiques globales)                                  │
│                                                                 │
│   🐳 Docker orchestre tout automatiquement                      │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Explication de chaque technologie

---

### Apache Kafka — Le transporteur de données

**C'est quoi ?**
Kafka est un système de messagerie distribué. Il joue le rôle
d'intermédiaire entre celui qui produit les données et ceux qui
les consomment.

**Analogie simple :**
Imagine un bureau de poste géant. Le facteur (producer) dépose
des lettres (messages météo). Plusieurs destinataires (consumer,
dashboard, save_data) récupèrent ces lettres indépendamment,
sans que la perte d'un destinataire n'affecte les autres.

**Vocabulaire Kafka utilisé dans le projet :**

```
Topic "meteo"
│
├── Producer  = producer.py      → envoie les données météo
├── Consumer  = dashboard.py     → lit pour afficher en temps réel
├── Consumer  = save_data.py     → lit pour sauvegarder en CSV
└── Consumer  = spark_streaming  → lit pour analyser avec Spark
```

**Pourquoi Kafka et pas une simple API directe ?**

```
SANS Kafka (mauvais) :
producer → dashboard         Si dashboard tombe → données perdues
producer → save_data         Couplage fort entre composants
producer → spark             Difficile à maintenir

AVEC Kafka (bon) :
producer → Kafka → dashboard     Si dashboard tombe → Kafka garde
                → save_data      les messages, rien perdu
                → spark          Composants indépendants
```

**Dans notre code (dashboard.py) :**
```python
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "meteo",                        # nom du topic
    bootstrap_servers="localhost:9092",  # adresse Kafka
    auto_offset_reset="latest",     # lire seulement les nouveaux msgs
    group_id="meteo_dashboard",     # identifiant du consommateur
)

for msg in consumer:
    data = msg.value    # données météo JSON
    # traitement...
```

---

### Apache Spark — Le moteur d'analyse

**C'est quoi ?**
Spark est un moteur de traitement de données massivement parallèle.
Il peut traiter des milliards de lignes en quelques secondes là où
Python normal mettrait des heures.

**Dans notre projet, Spark est utilisé de 2 façons :**

#### Spark Streaming (spark_streaming.py) — Temps réel
```
Kafka ──► Spark lit en continu ──► applique des règles ──► affiche alertes

Règles appliquées :
temperature > 35  →  ALERTE CHALEUR EXTREME
temperature > 30  →  Température élevée
temperature < 5   →  ALERTE FROID EXTREME
vent > 20 m/s     →  ALERTE VENT FORT
sinon             →  Normal
```

**Dans notre code (spark_streaming.py) :**
```python
# Lire depuis Kafka en temps réel
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "meteo") \
    .load()

# Appliquer les règles d'alerte
df_alertes = df_meteo.withColumn("alerte",
    when(col("temperature") > 35, "ALERTE CHALEUR EXTREME")
    .when(col("temperature") > 30, "Température élevée")
    .when(col("temperature") < 5,  "ALERTE FROID EXTREME")
    .when(col("vent") > 20,        "ALERTE VENT FORT")
    .otherwise("Normal")
)
```

#### Spark Batch (spark_batch.py) — Analyse historique
```
CSV ──► Spark charge tout ──► calcule des statistiques ──► affiche résultats

Calculs effectués :
- Température moyenne / min / max par ville
- Ville la plus chaude et la plus froide
- Humidité moyenne par pays
- Nombre d'alertes historiques
```

**Dans notre code (spark_batch.py) :**
```python
# Charger le CSV
df = spark.read.csv("meteo_historique.csv", header=True, inferSchema=True)

# Calculer les statistiques par ville
df.groupBy("ville").agg(
    avg("temperature").alias("temp_moyenne"),
    min("temperature").alias("temp_min"),
    max("temperature").alias("temp_max"),
    count("ville").alias("nb_mesures")
).orderBy("temp_moyenne", ascending=False).show()
```

---

### Flask — Le serveur web

**C'est quoi ?**
Flask est un framework web Python léger. Il sert deux rôles :
1. Exposer des APIs REST (JSON) que le navigateur interroge
2. Servir la page HTML du dashboard

**Les APIs du projet :**

```
GET /api/current    → retourne les données météo de toutes les villes
GET /api/alerts     → retourne les alertes actives
GET /api/kafka-log  → retourne les 60 derniers messages Kafka
GET /api/status     → retourne l'état de la connexion Kafka
GET /api/batch      → lance l'analyse CSV et retourne les statistiques
```

**Exemple de réponse de /api/current :**
```json
[
  {
    "ville": "Tunis",
    "pays": "TN",
    "temperature": 22.3,
    "humidite": 65,
    "vent": 4.2,
    "description": "clear sky",
    "alerte": {"level": "normal", "icon": "🟢", "message": "Normal"}
  },
  ...
]
```

---

### OpenWeatherMap API — La source de données

**C'est quoi ?**
Une API météo qui fournit les données météo en temps réel
pour n'importe quelle ville du monde.

**Dans notre code (producer.py) :**
```python
API_KEY = "3c272e1bd3630c6a309e84af0024fd80"

url = f"http://api.openweathermap.org/data/2.5/weather?q={ville}&appid={API_KEY}&units=metric"
response = requests.get(url)
data = response.json()

meteo = {
    "ville":       data["name"],
    "pays":        data["sys"]["country"],
    "temperature": data["main"]["temp"],
    "humidite":    data["main"]["humidity"],
    "vent":        data["wind"]["speed"],
    "description": data["weather"][0]["description"],
    "timestamp":   time.strftime("%Y-%m-%d %H:%M:%S")
}
```

**21 villes couvertes :**
```
Tunisie      → Tunis, Sfax, Sousse, Bizerte, Gabes
Afrique Nord → Algiers, Oran, Casablanca, Rabat, Cairo, Alexandria, Tripoli
Europe       → Paris, London, Rome, Madrid, Berlin, Amsterdam
Moyen-Orient → Dubai, Riyadh, Beirut, Istanbul
```

---

### Docker — La conteneurisation

**C'est quoi ?**
Docker emballe chaque application dans un conteneur isolé.
Un conteneur contient l'application + toutes ses dépendances.

**Avantage principal :**
Le projet fonctionne sur n'importe quel ordinateur
sans installation manuelle de Kafka ou ZooKeeper.

**Notre docker-compose.yml orchestre 5 services :**

```yaml
services:
  zookeeper:   # gestionnaire de cluster Kafka
  kafka:       # le broker Kafka
  dashboard:   # notre Flask + Chart.js
  producer:    # collecte météo → Kafka
  save-data:   # Kafka → CSV
```

**Lancer tout le projet en 1 commande :**
```bash
docker-compose up --build
```

**Avant Docker :**  6 terminaux ouverts manuellement
**Après Docker :**  1 seule commande

---

## 4. Explication fichier par fichier

### producer.py
```
Rôle    : Collecte les données météo et les envoie à Kafka
Cycle   : Toutes les 30 secondes pour 21 villes
Entrée  : API OpenWeatherMap (Internet)
Sortie  : Messages JSON dans Kafka topic "meteo"
```

### consumer.py
```
Rôle    : Lit et affiche les messages Kafka dans le terminal
Usage   : Test et vérification que Kafka fonctionne
```

### save_data.py
```
Rôle    : Sauvegarde les données Kafka dans un fichier CSV
Entrée  : Messages Kafka topic "meteo"
Sortie  : meteo_historique.csv (données historiques)
```

### spark_streaming.py
```
Rôle    : Analyse les données en temps réel avec Spark
Entrée  : Flux Kafka topic "meteo"
Sortie  : Alertes affichées dans le terminal
```

### spark_batch.py
```
Rôle    : Analyse statistique de tout l'historique
Entrée  : meteo_historique.csv
Sortie  : Tableaux de statistiques dans le terminal
```

### dashboard.py
```
Rôle    : Interface web centrale du projet
Entrée  : Messages Kafka (thread arrière-plan)
Sortie  : Dashboard web sur http://localhost:5000
Contient: Consumer Kafka + serveur Flask + page HTML/CSS/JS
```

### docker-compose.yml
```
Rôle    : Orchestre tous les services Docker
Contient: ZooKeeper + Kafka + Dashboard + Producer + Save-data
```

---

## 5. Flux de données étape par étape

```
Étape 1 : Le producer appelle l'API OpenWeatherMap
          → Reçoit température, humidité, vent de Tunis

Étape 2 : Le producer envoie un message JSON à Kafka
          → {"ville":"Tunis","temperature":22.3,"humidite":65,...}

Étape 3 : Kafka stocke le message dans le topic "meteo"
          → Le message est conservé même si les consumers sont éteints

Étape 4 : dashboard.py reçoit le message (thread Kafka)
          → Stocke les données en mémoire (latest_data, kafka_log)

Étape 5 : Le navigateur appelle /api/current toutes les 30s
          → Flask retourne les données JSON

Étape 6 : Le JavaScript du navigateur met à jour l'affichage
          → Graphiques Chart.js, cards villes, alertes, log

Étape 7 : save_data.py reçoit aussi le message
          → L'écrit dans meteo_historique.csv

Étape 8 : Sur demande, /api/batch lit le CSV
          → Retourne les statistiques globales
```

---

## 6. Ce qu'affiche le dashboard

```
┌─────────────────────────────────────────────────────┐
│  Kafka ✓    Dashboard Météo Big Data          🌙 🔄 │
├───────────┬──────────┬───────────┬──────────────────┤
│ 21 Villes │ Alertes  │ Messages  │ Temp. moyenne     │
│  actives  │ actives  │  reçus    │ de toutes villes  │
├───────────┴──────────┴───────────┴──────────────────┤
│                                  │                  │
│  Graphique interactif            │  Alertes actives │
│  (Température / Humidité / Vent) │  en temps réel   │
│  par ordre décroissant           │                  │
├──────────────────────────────────┴──────────────────┤
│  Cards de chaque ville                              │
│  [Tunis 22°C 🟢] [Rome 25°C 🟠] [Dubai 38°C 🔴]   │
├─────────────────────────┬───────────────────────────┤
│ Graphique Humidité+Vent │  Log Kafka live            │
│ par ville               │  (60 derniers messages)    │
├─────────────────────────┴───────────────────────────┤
│  Analyse Spark Batch                                │
│  Tableau: ville, moy, min, max, humidité, vent      │
└─────────────────────────────────────────────────────┘
```

---

## 7. Systèmes d'alertes

Le projet détecte automatiquement les conditions dangereuses :

| Condition         | Alerte              | Couleur |
|-------------------|---------------------|---------|
| Température > 35° | CHALEUR EXTREME      | Rouge   |
| Température > 30° | Température élevée   | Orange  |
| Température < 5°  | FROID EXTREME        | Bleu    |
| Vent > 20 m/s     | VENT FORT            | Jaune   |
| Sinon             | Normal               | Vert    |

---

## 8. Résumé pour le prof en 5 phrases

1. Notre projet collecte des données météo en temps réel
   depuis l'API OpenWeatherMap pour 21 villes mondiales.

2. Apache Kafka sert de pipeline central : le producer envoie
   les données, et plusieurs consumers les lisent indépendamment.

3. Apache Spark traite ces données en deux modes : Streaming
   pour les alertes en temps réel, et Batch pour les statistiques
   globales sur l'historique CSV.

4. Un dashboard web Flask affiche tout en temps réel :
   graphiques interactifs Chart.js, cartes par ville, alertes,
   log Kafka, et analyse batch sur demande.

5. Docker conteneurise l'ensemble du projet (Kafka, ZooKeeper,
   Dashboard, Producer) permettant de tout lancer avec une
   seule commande : docker-compose up --build.
