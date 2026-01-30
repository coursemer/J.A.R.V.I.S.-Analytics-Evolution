# stark-jarvis-analytics

Projet d'exemple pour J.A.R.V.I.S. Analytics Evolution — infrastructure minimale Spark + Delta + Airflow (dev).

Structure:
- `dags/` : DAGs Airflow
- `scripts/` : scripts d'ingestion et d'initialisation
- `data/` : données brutes / traitées / tables Delta
- `config/` : configuration Spark / Airflow

Démarrage rapide (dev):
1. Copier l'exemple d'env : `cp .env.example .env`
2. Installer les dépendances locales : `pip install -r requirements.txt` (ou utiliser Docker)
3. Lancer Airflow / Spark en local (option Docker / docker-compose si fourni)

Voir les fichiers et commentaires dans `scripts/` et `dags/` pour exemples d'exécution.
