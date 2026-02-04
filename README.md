# 🔍 Real-Time Fraud Detection Platform

![Architecture](https://img.shields.io/badge/Architecture-Streaming-blue)
![License](https://img.shields.io/badge/License-MIT-green)
![Python](https://img.shields.io/badge/Python-3.11-yellow)
![Docker](https://img.shields.io/badge/Docker-Ready-brightgreen)

## 📖 Table des Matières

- [Introduction](#introduction)
- [Architecture](#architecture)
- [Technologies](#technologies)
- [Installation](#installation)
- [Utilisation](#utilisation)
- [Composants](#composants)
- [Monitoring](#monitoring)
- [Développement](#développement)
- [FAQ](#faq)
- [Contributeurs](#contributeurs)

---

## 🎯 Introduction

### Qu'est-ce que c'est ?

Plateforme de **détection de fraude en temps réel** capable de traiter **des millions de transactions par seconde** et d'identifier les activités frauduleuses **en quelques millisecondes** avant la finalisation de la transaction.

### Pourquoi ce projet ?

- 🚀 **Démonstration de compétences** en Data Engineering et Machine Learning
- 💼 **Portfolio professionnel** pour entretiens techniques
- 🎓 **Apprentissage** des architectures streaming modernes
- 🔧 **Pratique** avec des outils Big Data production-ready

### Cas d'usage

- Détection de fraude par carte bancaire
- Surveillance de transactions suspectes
- Analyse comportementale en temps réel
- Alertes automatiques pour équipes de sécurité

---

## 🏗️ Architecture
```
┌─────────────┐      ┌──────────────┐      ┌─────────────────┐
│  Producer   │─────▶│   Redpanda   │─────▶│  Spark/Flink    │
│  (Python)   │      │   (Kafka)    │      │   Streaming     │
└─────────────┘      └──────────────┘      └────────┬────────┘
                                                     │
                                         ┌───────────┴──────────┐
                                         ▼                      ▼
                                    ┌──────────┐         ┌────────────┐
                                    │  Redis   │         │  ML Model  │
                                    │  Cache   │         │ (Sklearn)  │
                                    └──────────┘         └────────────┘
                                         │
                       ┌─────────────────┴─────────────────┐
                       ▼                                   ▼
             ┌──────────────────┐              ┌────────────────────┐
             │  MinIO (S3)      │              │   PostgreSQL       │
             │  Data Lake       │              │   (Alerts)         │
             └──────────────────┘              └─────────┬──────────┘
                                                         │
                                                         ▼
                                               ┌──────────────────┐
                                               │   Streamlit      │
                                               │   Dashboard      │
                                               └──────────────────┘
```

### Flux de données

1. **Ingestion**: Le Producer génère des transactions → Redpanda (Kafka)
2. **Traitement**: Spark Streaming lit les événements
3. **Enrichissement**: Jointure avec données Redis (pays d'origine, historique)
4. **Agrégation**: Calcul de métriques sur fenêtres glissantes (5min, 1h)
5. **ML**: Modèle Random Forest prédit le score de fraude
6. **Stockage**:
   - Toutes les transactions → MinIO (Data Lake, format Parquet)
   - Fraudes détectées → PostgreSQL (pour équipe de sécurité)
7. **Visualisation**: Dashboard Streamlit affiche les alertes en temps réel

---

## 🛠️ Technologies

### Infrastructure

| Composant | Technologie | Rôle |
|-----------|------------|------|
| **Message Broker** | Redpanda (Kafka) | File de messages haute performance |
| **Stream Processing** | Apache Spark / Flink | Traitement temps réel |
| **Cache** | Redis | Enrichissement rapide |
| **Data Lake** | MinIO (S3) | Stockage historique (Parquet) |
| **Database** | PostgreSQL | Alertes pour équipe fraude |
| **Orchestration** | Docker Compose | Déploiement simplifié |

### Application

| Composant | Technologie | Rôle |
|-----------|------------|------|
| **Producer** | Python + confluent-kafka | Simulation de transactions |
| **Processor** | PySpark | Détection en temps réel |
| **ML Model** | Scikit-learn (Random Forest) | Classification fraude/légitime |
| **Dashboard** | Streamlit + Plotly | Visualisation temps réel |

### Monitoring (Optionnel)

- **Prometheus**: Métriques système
- **Grafana**: Dashboards de monitoring
- **Exporters**: PostgreSQL, Redis, Kafka metrics

---

## 📥 Installation

### Prérequis

- **Docker** (v20.10+) et **Docker Compose** (v2.0+)
- **8 GB RAM** minimum (16 GB recommandé)
- **Ports disponibles**: 5432, 6379, 8080, 8501, 9000, 9001, 18081, 18082, 19092

### Installation rapide
```bash
# 1. Cloner le repository
git clone https://github.com/votre-username/fraud-detection-platform.git
cd fraud-detection-platform

# 2. Vérifier Docker
docker --version
docker-compose --version

# 3. Démarrer tous les services
docker-compose up -d

# 4. Attendre 30 secondes pour l'initialisation
sleep 30

# 5. Vérifier que tout fonctionne
docker-compose ps
```

### Vérification
```bash
# Tous les services doivent être "Up" ou "running"
docker-compose ps

# Vérifier PostgreSQL
docker-compose exec postgres psql -U frauduser -d frauddb -c "\dt"

# Vérifier Redis
docker-compose exec redis redis-cli PING

# Vérifier Redpanda
docker-compose exec redpanda rpk topic list
```

---

## 🚀 Utilisation

### Accès aux interfaces

| Service | URL | Credentials |
|---------|-----|-------------|
| **Dashboard Principal** | http://localhost:8501 | - |
| **Redpanda Console** | http://localhost:8080 | - |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin123 |
| **Grafana** (optionnel) | http://localhost:3000 | admin / admin |

### Commandes utiles
```bash
# Voir les logs en temps réel
docker-compose logs -f producer processor

# Arrêter tous les services
docker-compose down

# Supprimer toutes les données
docker-compose down -v

# Redémarrer un service spécifique
docker-compose restart dashboard

# Voir les statistiques
docker stats
```

### Tester avec des données
```bash
# Insérer des transactions de test
docker cp test-data.sql postgres:/tmp/
docker-compose exec postgres psql -U frauduser -d frauddb -f /tmp/test-data.sql

# Vérifier les données
docker-compose exec postgres psql -U frauduser -d frauddb -c "SELECT COUNT(*) FROM fraud_alerts;"
```

---

## 🧩 Composants

### 1. Producer (Générateur de transactions)

**Rôle**: Simule des millions de transactions de cartes bancaires

**Fichiers**:
- `producer/transaction_generator.py`: Générateur principal
- `schemas/transaction.avsc`: Schéma Avro pour validation

**Fonctionnalités**:
- Génère 100 transactions/seconde (configurable)
- 10% de transactions frauduleuses (montants élevés, pays suspects)
- Utilise Avro pour sérialisation et évolution du schéma
- Stocke les métadonnées utilisateurs dans Redis

**Configuration**:
```bash
# Modifier le débit
docker-compose up -d -e TRANSACTIONS_PER_SECOND=500 producer
```

### 2. Stream Processor (Détection)

**Rôle**: Traite les transactions en temps réel et détecte les fraudes

**Fichiers**:
- `processor/stream_processor.py`: Pipeline Spark Streaming

**Pipeline**:
1. Lit les événements de Kafka
2. Parse le JSON / Avro
3. Enrichit avec Redis (pays d'origine, historique)
4. Calcule des agrégations glissantes (fenêtres de 5min et 1h)
5. Appelle le modèle ML pour prédiction
6. Écrit les fraudes dans PostgreSQL
7. Archive toutes les transactions dans MinIO (Parquet)

**Métriques calculées**:
- Montant dépensé dans les 5 dernières minutes
- Nombre de transactions dans la dernière heure
- Détection de pays différent du pays d'origine

### 3. ML Model (Intelligence Artificielle)

**Rôle**: Modèle Random Forest pour classifier fraude/légitime

**Fichiers**:
- `ml-model/train_model.py`: Script d'entraînement
- `ml-model/fraud_model.pkl`: Modèle entraîné

**Features utilisées**:
1. `amount`: Montant de la transaction
2. `hour_of_day`: Heure (transactions de nuit suspectes)
3. `country_mismatch`: Pays différent de l'origine
4. `amount_last_5min`: Dépenses rapides successives
5. `transactions_last_hour`: Rafale de transactions
6. `account_age_days`: Comptes récents plus risqués
7. `amount_vs_avg_ratio`: Ratio avec montant moyen

**Performance**:
- ROC AUC: ~0.95
- Précision: ~92%
- Rappel: ~88%

**Entraînement**:
```bash
cd ml-model
pip install -r requirements.txt
python train_model.py
```

### 4. Dashboard (Visualisation)

**Rôle**: Interface web temps réel pour équipe fraude

**Fichiers**:
- `dashboard/app.py`: Application Streamlit

**Fonctionnalités**:
- KPIs en temps réel (transactions, fraudes, montants)
- Graphique de tendance (évolution fraudes)
- Carte des fraudes par pays
- Tableau des alertes récentes
- Auto-refresh toutes les 10 secondes

**Utilisation**:
1. Ouvrir http://localhost:8501
2. Sélectionner la période (Last Hour, Last 6 Hours, etc.)
3. Observer les fraudes en temps réel

---

## 📊 Monitoring

### Prometheus + Grafana (Optionnel)

Pour activer le monitoring avancé :
```bash
# Décommenter la section monitoring dans docker-compose.yml
# Puis redémarrer
docker-compose down
docker-compose up -d
```

**Accès**:
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)

**Métriques disponibles**:
- Throughput Kafka (messages/sec)
- Latence de traitement
- Utilisation mémoire Redis
- Connexions PostgreSQL actives
- Consumer lag

---

## 💻 Développement

### Structure du projet
```
fraud-detection-platform/
├── producer/              # Générateur de transactions
│   ├── Dockerfile
│   ├── requirements.txt
│   └── transaction_generator.py
│
├── processor/             # Traitement streaming
│   ├── Dockerfile
│   ├── requirements.txt
│   └── stream_processor.py
│
├── ml-model/              # Machine Learning
│   ├── train_model.py
│   ├── fraud_model.pkl
│   └── requirements.txt
│
├── dashboard/             # Interface web
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py
│
├── init-scripts/          # Scripts d'initialisation
│   └── init-postgres.sql
│
├── schemas/               # Schémas Avro
│   └── transaction.avsc
│
├── monitoring/            # Configuration monitoring
│   ├── prometheus.yml
│   └── grafana-dashboard.json
│
├── docker-compose.yml     # Orchestration
└── README.md
```

### Ajouter une nouvelle feature

1. Modifier `schemas/transaction.avsc`
2. Mettre à jour `producer/transaction_generator.py`
3. Adapter `processor/stream_processor.py`
4. Réentraîner le modèle ML
5. Rebuild les images Docker

### Tester localement (sans Docker)
```bash
# Producer
cd producer
pip install -r requirements.txt
python transaction_generator.py

# Processor
cd processor
pip install -r requirements.txt
python stream_processor.py

# Dashboard
cd dashboard
pip install -r requirements.txt
streamlit run app.py
```

---

## ❓ FAQ

### Le dashboard affiche "No data available"

**Réponse**: C'est normal au démarrage. Attendez 2-3 minutes que le producer génère des transactions et que le processor les traite.

**Vérifications**:
```bash
# Vérifier le producer
docker-compose logs producer --tail 20

# Vérifier le processor
docker-compose logs processor --tail 20

# Vérifier les données
docker-compose exec postgres psql -U frauduser -d frauddb -c "SELECT COUNT(*) FROM fraud_alerts;"
```

### Erreur "Port already in use"

**Réponse**: Un autre service utilise déjà le port.

**Solution**:
```bash
# Trouver le processus utilisant le port 5432 (exemple)
lsof -i :5432  # macOS/Linux
netstat -ano | findstr :5432  # Windows

# Tuer le processus ou modifier le port dans docker-compose.yml
ports:
  - "15432:5432"  # Utiliser 15432 à la place
```

### Comment augmenter le débit de transactions ?

**Réponse**: Modifier la variable d'environnement `TRANSACTIONS_PER_SECOND`
```yaml
# Dans docker-compose.yml
producer:
  environment:
    TRANSACTIONS_PER_SECOND: 500  # Au lieu de 100
```

### Le système consomme trop de RAM

**Réponse**: Réduire les ressources allouées
```yaml
# Dans docker-compose.yml
redpanda:
  command:
    - --memory 512M  # Au lieu de 1G
```

### Comment exporter les données vers un vrai S3 ?

**Réponse**: Modifier les credentials MinIO dans processor
```python
# Dans processor/stream_processor.py
MINIO_ENDPOINT = "s3.amazonaws.com"
MINIO_ACCESS_KEY = "votre_access_key"
MINIO_SECRET_KEY = "votre_secret_key"
```

---

## 🤝 Contributeurs

- **Votre Nom** - Créateur initial - [GitHub](https://github.com/votre-username)

### Comment contribuer ?

1. Fork le projet
2. Créez une branche (`git checkout -b feature/AmazingFeature`)
3. Commitez (`git commit -m 'Add some AmazingFeature'`)
4. Push (`git push origin feature/AmazingFeature`)
5. Ouvrez une Pull Request

---

## 📄 Licence

Ce projet est sous licence MIT - voir le fichier [LICENSE](LICENSE) pour plus de détails.

---

## 🙏 Remerciements

- Apache Kafka / Redpanda pour le streaming
- Apache Spark pour le traitement distribué
- Scikit-learn pour le Machine Learning
- Streamlit pour le dashboard rapide

---

## 📞 Contact

Pour toute question : [votre.email@example.com](mailto:votre.email@example.com)

Project Link: [https://github.com/votre-username/fraud-detection-platform](https://github.com/votre-username/fraud-detection-platform)

---

**⭐ N'oubliez pas de star le projet si vous l'avez trouvé utile !**