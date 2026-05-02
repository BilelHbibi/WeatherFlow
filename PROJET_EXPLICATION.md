# Projet Big Data Météo — Comprendre de A à Z

---

## 1. C'est quoi le Big Data ?

Le **Big Data** c'est la gestion de grandes quantités de données qui arrivent **vite**, en **volume** et en **variété**.

Dans ce projet, on simule un système réel qui :
- Reçoit des données météo de 21 villes **en continu**
- Les traite **en temps réel** via Kafka + Spark
- Les affiche dans un **dashboard web** interactif
- Les analyse **en lot** via Spark Batch

---

## 2. Architecture globale

```
OpenWeatherMap API (internet)
        │
        ▼
   producer.py          ← récupère les données météo
        │
        ▼
  Apache KAFKA           ← cœur du système (transport des messages)
  topic: "meteo"
        │
   ┌────┼──────────────┐
   ▼    ▼              ▼
dashboard.py    save_data.py    spark_streaming.py
(interface web) (sauvegarde CSV) (alertes live)
                      │
                      ▼
          meteo_historique.csv
                      │
                      ▼
              spark_batch.py
              (statistiques)
```

---

## 3. C'est quoi Apache Kafka ?

Kafka est un **système de messagerie distribué**. Comme une boîte aux lettres géante et fiable.

```
PRODUCTEUR          KAFKA               CONSOMMATEUR
producer.py  ──►  topic "meteo"  ──►  dashboard.py
                  (stocke les          save_data.py
                   messages)           spark_streaming.py
```

### Vocabulaire Kafka

| Terme        | Définition                              | Analogie              |
|--------------|-----------------------------------------|-----------------------|
| **Broker**   | Serveur Kafka qui stocke les messages   | La Poste              |
| **Topic**    | Canal thématique de messages            | Boîte aux lettres     |
| **Producer** | Envoie des messages dans un topic       | L'expéditeur          |
| **Consumer** | Lit les messages d'un topic             | Le destinataire       |
| **Offset**   | Position du message dans le topic       | Numéro de page        |

### Pourquoi Kafka ?

```
SANS Kafka :                        AVEC Kafka :

producer ──► dashboard              producer ──► Kafka ──► dashboard
          ──► save_data                                  ──► save_data
          ──► spark                                      ──► spark

Si dashboard tombe → tout perdu     Si dashboard tombe → Kafka garde
                                    les messages → rien perdu
```

---

## 4. C'est quoi Apache Spark ?

Spark est un **moteur de calcul distribué**. Il traite de grandes quantités de données très rapidement.

```
KAFKA          SPARK
Transport  ──► Streaming : traite les données au fil de l'eau (temps réel)
des msgs       Batch     : traite tout le CSV d'un coup (comme SQL puissant)
```

---

## 5. C'est quoi Docker ?

Docker permet d'emballer une application et toutes ses dépendances dans un **conteneur** isolé.

```
SANS Docker :                        AVEC Docker :
- Installer Kafka manuellement       - Une seule commande : docker-compose up
- Installer ZooKeeper manuellement   - Tout démarre automatiquement
- Configurer les ports               - Fonctionne sur n'importe quel PC
- 4 à 6 terminaux ouverts            - 1 seul terminal
```

### Fichiers Docker du projet

| Fichier              | Rôle                                           |
|----------------------|------------------------------------------------|
| `Dockerfile`         | Recette pour créer l'image Python du projet    |
| `docker-compose.yml` | Orchestre tous les services ensemble           |
| `.dockerignore`      | Fichiers exclus de l'image Docker              |
| `requirements.txt`   | Dépendances Python installées dans l'image     |

### Architecture Docker

```
docker-compose.yml
├── zookeeper      → image confluentinc/cp-zookeeper:7.6.0  (port 2181)
├── kafka          → image confluentinc/cp-kafka:7.6.0      (port 9092)
├── dashboard      → Dockerfile → python dashboard.py       (port 5000)
├── producer       → Dockerfile → python producer.py
└── save-data      → Dockerfile → python save_data.py
```

---

## 6. Les fichiers du projet

### producer.py — L'expéditeur

- Appelle l'API OpenWeatherMap toutes les 30 secondes
- Récupère : température, humidité, vent, description
- Envoie un message JSON dans Kafka topic "meteo"

**Message envoyé :**
```json
{
  "ville": "Tunis",
  "pays": "TN",
  "temperature": 22.3,
  "humidite": 65,
  "vent": 4.2,
  "description": "clear sky",
  "timestamp": "2026-04-28 01:00:00"
}
```

**21 villes couvertes :**
```
Tunisie      : Tunis, Sfax, Sousse, Bizerte, Gabes
Afrique Nord : Algiers, Oran, Casablanca, Rabat, Cairo, Alexandria, Tripoli
Europe       : Paris, London, Rome, Madrid, Berlin, Amsterdam
Moyen-Orient : Dubai, Riyadh, Beirut, Istanbul
```

---

### consumer.py — Le lecteur simple

- Lit les messages Kafka et les affiche dans le terminal
- Usage : vérifier que Kafka reçoit bien les données

---

### save_data.py — L'archiviste

- Lit les messages Kafka
- Les sauvegarde ligne par ligne dans `meteo_historique.csv`

```
Kafka ──► save_data.py ──► meteo_historique.csv
ville, pays, temperature, humidite, vent, description, timestamp
Tunis, TN, 22.3, 65, 4.2, clear sky, 2026-04-28 01:00:00
Rome, IT, 25.1, 50, 3.9, sunny, 2026-04-28 01:00:01
```

---

### spark_streaming.py — Analyse temps réel

- Lit les messages Kafka en direct avec Spark
- Applique des règles d'alerte automatiques

```
temperature > 35  →  ALERTE CHALEUR EXTREME
temperature > 30  →  Température élevée
temperature < 5   →  ALERTE FROID EXTREME
vent > 20         →  ALERTE VENT FORT
sinon             →  Normal
```

---

### spark_batch.py — Analyse historique

- Lit le fichier CSV complet
- Calcule des statistiques globales

```
- Température moyenne / min / max par ville
- Humidité moyenne par pays
- Ville la plus chaude
- Ville la plus froide
- Nombre d'alertes température > 25°C
```

---

### dashboard.py — Le tableau de bord web

Rassemble tout dans une interface web interactive.

**Ses 3 fonctions :**

```
1. CONSUMER KAFKA (thread arrière-plan)
   └── Lit les messages Kafka → stocke en mémoire

2. SERVEUR WEB Flask
   ├── GET /               → page HTML dashboard
   ├── GET /api/current    → données temps réel (JSON)
   ├── GET /api/alerts     → alertes actives (JSON)
   ├── GET /api/kafka-log  → 60 derniers messages (JSON)
   ├── GET /api/status     → état de Kafka (JSON)
   └── GET /api/batch      → analyse CSV (JSON)

3. INTERFACE WEB
   └── Graphiques Chart.js + rafraîchissement automatique 30s
```

---

## 7. Flux complet de A à Z

```
ÉTAPE 1 : OpenWeatherMap API
          └── Données météo mondiales en temps réel

ÉTAPE 2 : producer.py
          └── Récupère les données → JSON → envoie à Kafka

ÉTAPE 3 : Apache Kafka (localhost:9092)
          └── Topic "meteo" stocke les messages dans l'ordre

ÉTAPE 4 : Trois consommateurs en parallèle
          ├── dashboard.py        → affichage web temps réel
          ├── save_data.py        → sauvegarde CSV historique
          └── spark_streaming.py  → alertes Spark en terminal

ÉTAPE 5 : Analyse batch (à la demande)
          └── spark_batch.py ou bouton dans le dashboard
              → lit le CSV → statistiques globales
```

---

## 8. Lancer le projet avec Docker

### Démarrer tout
```bash
cd "d:\TEK-UP\2 annee\semester 2\Big Data\Projet"
docker-compose up --build
```

Attendre dans le terminal :
```
kafka     | INFO [KafkaServer id=0] started
dashboard | ✅  Dashboard connecté à Kafka
producer  | 📤 Envoyé : Tunis - 22.3°C - clear sky
```

Ouvrir le navigateur : **http://localhost:5000**

### Arrêter tout
```bash
docker-compose down
```

### Voir les logs d'un service
```bash
docker-compose logs dashboard
docker-compose logs producer
docker-compose logs kafka
```

### Redémarrer un seul service
```bash
docker-compose restart producer
```

---

## 9. Spark (optionnel — en dehors de Docker)

Spark est trop lourd pour Docker dans ce projet. On le lance séparément si besoin.

```bash
# Analyse temps réel
python spark_streaming.py

# Analyse batch
python spark_batch.py
```

---

## 10. Comparaison avant / après Docker

| | Sans Docker | Avec Docker |
|---|---|---|
| ZooKeeper | installer + configurer manuellement | automatique |
| Kafka | installer + configurer manuellement | automatique |
| Terminaux nécessaires | 4 à 6 | **1 seule commande** |
| Fonctionne sur n'importe quel PC | non | **oui** |
| Installation sur nouveau PC | 1 heure | **5 minutes** |

---

## 11. Technologies utilisées

| Technologie       | Rôle                        | Version  |
|-------------------|-----------------------------|----------|
| Python            | Langage principal           | 3.11     |
| Apache Kafka      | Transport des messages      | 7.6.0    |
| Apache Spark      | Traitement des données      | 4.1.1    |
| Flask             | Serveur web Python          | 3.x      |
| Chart.js          | Graphiques interactifs      | 4.4.0    |
| OpenWeatherMap    | Source données météo        | API v2.5 |
| Docker            | Conteneurisation            | 27.x     |
| Docker Compose    | Orchestration des services  | 2.x      |

---

## 12. Ce que le dashboard affiche

```
┌─────────────────────────────────────────────────────┐
│  Kafka ✓    🌤️ Dashboard Météo Big Data             │
├─────────────────────────────────────────────────────┤
│  Villes : 21  │ Alertes : X │ Messages : X │ Moy °C │
├─────────────────────────────────────────────────────┤
│  Graphique Température / Humidité / Vent            │
│                              │  Alertes actives     │
├─────────────────────────────────────────────────────┤
│  Cards villes (température, humidité, vent, alerte) │
├─────────────────────────────────────────────────────┤
│  Graphique Humidité+Vent  │  Log Kafka live         │
├─────────────────────────────────────────────────────┤
│  Analyse Spark Batch (tableau statistiques CSV)     │
└─────────────────────────────────────────────────────┘
```
