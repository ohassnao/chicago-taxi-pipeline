# Chicago Taxi Trips : pipeline de données médaillon

[![CI](https://github.com/ohassnao/chicago-taxi-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ohassnao/chicago-taxi-pipeline/actions/workflows/ci.yml)

Pipeline de bout en bout, orchestré et reproductible en local, qui **ingère** les trajets de taxi de Chicago depuis l'API SODA, les **nettoie** avec PySpark et **expose** des KPIs prêts pour la BI.

| Brique | Choix |
|---|---|
| Orchestration | Apache Airflow 2.10 (LocalExecutor) |
| Processing | PySpark 3.5 (mode local) |
| Stockage objet | MinIO (compatible S3) : buckets `bronze`, `silver`, `gold` |
| Format des tables | CSV brut en Bronze, **Delta Lake** en Silver et Gold |
| Exposition | Dashboard Streamlit + explorateur SQL DuckDB, lecture Delta sans Spark (`deltalake`) |
| Exécution | Docker Compose, une seule commande |

---

## 1. Lancement pas à pas

**Prérequis** : Docker Desktop (ou Docker Engine + Compose v2), environ 6 Go de RAM alloués à Docker, une connexion internet (API SODA).

```bash
# 1. Variables d'environnement (secrets hors du code)
cp .env.example .env
#    Linux uniquement : echo "AIRFLOW_UID=$(id -u)" >> .env
#    Optionnel : renseigner SODA_APP_TOKEN (gratuit) pour éviter le throttling de l'API

# 2. Démarrer toute la stack (premier build : quelques minutes)
docker compose up -d --build

# 3. Déclencher le pipeline (fenêtre par défaut : T1 2023)
docker compose exec airflow-scheduler airflow dags trigger chicago_taxi_pipeline
#    ou, plus rapide, un seul mois :
docker compose exec airflow-scheduler airflow dags trigger chicago_taxi_pipeline \
  --conf '{"start_date": "2023-01-01", "end_date": "2023-02-01"}'
```

Raccourcis équivalents : `make up`, `make run`, `make run-month`, `make test`, `make clean`. Sous Windows sans GNU Make, le script PowerShell `make.ps1` expose les mêmes cibles : `.\make up`, `.\make test`, etc.

| Interface | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MinIO (console) | http://localhost:9001 | voir `.env` |
| Dashboard Gold | http://localhost:8501 | n/a |

Le DAG peut aussi être lancé depuis l'UI Airflow via **Trigger DAG w/ config** en modifiant `start_date` / `end_date`.

**Deux DAGs, deux modes** :

| DAG | Déclenchement | Fenêtre | Écriture Silver / Gold |
|---|---|---|---|
| `chicago_taxi_pipeline` | Manuel, paramétré | `start_date` → `end_date` (T1 2023 par défaut) | `replaceWhere` sur la fenêtre / recalcul complet |
| `chicago_taxi_daily` | `@daily`, `catchup` sur 2023 | Le jour du run (`data_interval_start`) | `MERGE` sur `trip_id` / `MERGE` de `daily_revenue` sur `trip_date` |

Le DAG quotidien est **en pause à la création**. Pour rejouer 2023 jour par jour (backfill), l'activer dans l'UI ou via `docker compose exec airflow-scheduler airflow dags unpause chicago_taxi_daily`. Ne pas faire tourner les deux DAGs en même temps : ils écrivent dans les mêmes tables Delta.

**Tests** (aucun appel réseau : API et S3 simulés) :

```bash
make test               # toute la suite dans le conteneur : unitaires + intégration Spark/Delta + DAG
make test-unit          # rapide
make test-integration
make lint               # ruff
```

Résultat sur la version actuelle : **85 tests verts** (68 unitaires + 17 d'intégration) et lint propre.

```text
$ make test
collected 85 items

tests/integration/test_dag_integrity.py ...                              [  3%]
tests/integration/test_pipeline_e2e.py ........                          [ 12%]
tests/integration/test_storage_s3.py ......                              [ 20%]
tests/unit/test_config.py ................                               [ 38%]
tests/unit/test_gold.py ....                                             [ 43%]
tests/unit/test_ingestion.py .............                               [ 58%]
tests/unit/test_quality.py .......                                       [ 67%]
tests/unit/test_silver.py ......................                         [ 92%]
tests/unit/test_star.py ......                                           [100%]

======================== 85 passed in 527.81s (0:08:47) ========================

$ make lint
All checks passed!
```

Les mêmes commandes tournent en CI (`.github/workflows/ci.yml`) à chaque push.

**Dépannage (Windows / Docker Desktop)** :

- **Mémoire** : Spark a besoin d'au moins 6 Go alloués à Docker (vérifier avec `docker info --format "{{.MemTotal}}"`). Avec le moteur WSL2, créer `%UserProfile%\.wslconfig` (`[wsl2]` puis `memory=6GB`), puis `wsl --shutdown`. Avec le moteur Docker VMM, régler **Settings → Resources → Memory limit**. Pour un premier essai rapide, lancer la fenêtre d'un mois (janvier 2023).
- **Images MinIO** : MinIO ne publie plus d'images communautaires (`minio/minio` et `minio/mc` ont disparu de Docker Hub). Le Compose utilise donc le fork communautaire `pgsty/minio` / `pgsty/mc`, qui reste compatible.

---

## 2. Jeu de données et reproductibilité

- **Source** : [Taxi Trips (2013-2023)](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew), endpoint SODA `https://data.cityofchicago.org/resource/wrvz-psew.csv`.
- **Période choisie** : **T1 2023** (`2023-01-01` inclus → `2023-04-01` exclu), soit quelques millions de lignes au plus : assez pour que Spark ait du sens, assez léger pour un laptop. Configurable dans `config/pipeline.yaml` ou au déclenchement du DAG.
- **Téléchargement** : `python -m taxi_pipeline.cli ingest --start 2023-01-01 --end 2023-04-01` (c'est ce qu'exécute la tâche `ingest_trips_to_bronze`). Pour chaque jour, le client appelle :

  ```
  GET /resource/wrvz-psew.csv
      ?$where=trip_start_timestamp >= '2023-01-01T00:00:00' AND trip_start_timestamp < '2023-01-02T00:00:00'
      &$order=trip_id&$limit=50000&$offset=0, 50000, 100000…
  ```

  Le tri `$order=trip_id` garantit une pagination stable ; la boucle s'arrête à la première page incomplète. Retries avec backoff exponentiel sur les erreurs 429/5xx.
- **Référentiel** : `data/reference/community_areas.csv` (les 77 community areas officielles de Chicago), utilisé pour nommer les zones en Gold.

---

## 3. Architecture

![Architecture du pipeline : sources, datalake MinIO Bronze/Silver/Gold, exposition, orchestration Airflow](docs/images/architecture.svg)

### Exécution réelle du DAG

Run complet sur la fenêtre par défaut (T1 2023) : les cinq tâches en succès.

![Graphe Airflow du DAG chicago_taxi_pipeline : toutes les tâches en succès](docs/images/airflow_dag_run.png)

Dans la grille de gauche, le premier run (colonne rouge) a échoué sur `bronze_to_silver` faute de mémoire : Docker ne disposait que de 2 Go. Les tâches en aval sont restées en `upstream_failed`, donc Gold n'a pas été publié. Après passage à 6 Go, le second run est entièrement vert ; dans ce run, une coupure réseau pendant l'ingestion a été absorbée par un retry en mode reprise.

### Dashboard Gold

Résultat de ce run dans le dashboard (http://localhost:8501) : **1 415 235 trajets**, **36,4 M$** de revenu, ticket moyen de **25,72 $** et **12,4 %** de pourboire sur T1 2023. Tout est lu directement depuis les tables Delta Gold, sans Spark. Le dashboard contient :

- **KPIs** : trajets, revenu, ticket moyen, taux de pourboire, période couverte ;
- **Activité quotidienne** : revenu, trajets ou ticket moyen au choix, avec moyenne mobile sur 7 jours ;
- **Top 10 des zones de prise en charge** et **mix des moyens de paiement** ;
- **Profil horaire de la semaine** : heatmap jour × heure (volume, durée ou vitesse) ;
- **Données détaillées** en onglets, et **explorateur SQL** DuckDB sur les quatre tables Gold.

![Dashboard Streamlit de la couche Gold : KPIs, activité quotidienne, top zones, moyens de paiement, heatmap jour × heure, tables détaillées, explorateur SQL](docs/images/dashboard_gold.png)

### Couches

| Couche | Contenu | Format / partition | Stratégie d'écriture |
|---|---|---|---|
| **Bronze** | Réponses CSV de l'API **telles quelles** + un `_manifest.json` par jour (requête, nb de lignes, horodatage) | CSV, `trip_date=` | Préfixe du jour vidé puis réécrit |
| **Silver** | `taxi_trips` : typé, dédoublonné, validé, enrichi (date, heure, jour, durée en min, vitesse, flag aéroport) | Delta, `trip_date` | `replaceWhere` sur la fenêtre traitée + `OPTIMIZE` |
| | `quarantine/taxi_trips` : lignes écartées **avec motif, fichier source et jour d'origine** | Delta, `source_date` | `replaceWhere` sur la fenêtre |
| | `_quality_reports/*.json` : résultat des contrôles qualité | JSON | n/a |
| **Gold** | 4 tables de KPIs (voir ci-dessous) | Delta | Recalcul complet (`overwrite`), ou `MERGE` de `daily_revenue` en quotidien |
| | `star/` : schéma en étoile, `fact_trips` + 4 dimensions (voir plus bas) | Delta, `fact_trips` partitionnée par `date_key` | Recalcul complet, ou `replaceWhere` des jours traités en quotidien |

### Tables Gold

| Table | Grain | Usage BI |
|---|---|---|
| `daily_revenue` | 1 ligne / jour | Revenus, nb de trajets, ticket moyen, taux de pourboire |
| `trip_duration_by_hour` | 1 ligne / jour de semaine × heure | Durée moyenne et médiane, vitesse : heatmap |
| `top_pickup_areas` | Top N zones | Classement des zones de prise en charge, part du trafic, revenu |
| `payment_type_breakdown` | 1 ligne / moyen de paiement | Mix de paiement, pourboire moyen |

### Modèle dimensionnel (schéma en étoile)

En plus des tables de KPIs, Gold publie un **schéma en étoile Kimball** dans `gold/star/`, pour une BI en libre-service : n'importe quel outil (Power BI, Tableau, Superset, SQL) peut croiser les mesures par date, zone, moyen de paiement ou compagnie, sans passer par Silver.

```mermaid
erDiagram
    fact_trips }o--|| dim_date : date_key
    fact_trips }o--|| dim_community_area : "pickup_area_key / dropoff_area_key"
    fact_trips }o--|| dim_payment_type : payment_type_key
    fact_trips }o--|| dim_company : company_key
    fact_trips {
        string trip_id
        int date_key FK
        int pickup_area_key FK
        int dropoff_area_key FK
        bigint payment_type_key FK
        bigint company_key FK
        decimal fare_tips_tolls_extras_trip_total
        double trip_minutes_trip_miles
    }
    dim_date {
        int date_key PK
        date date
        int year_quarter_month
        string day_of_week
        boolean is_weekend
    }
    dim_community_area {
        int area_key PK
        string area_name
        boolean is_airport
    }
    dim_payment_type {
        bigint payment_type_key PK
        string payment_type
    }
    dim_company {
        bigint company_key PK
        string company_name
    }
```

| Table | Grain | Lignes (T1 2023) |
|---|---|---|
| `fact_trips` | 1 trajet | 1 415 235 |
| `dim_date` | 1 jour (calendrier continu) | 90 |
| `dim_community_area` | 1 zone officielle + Unknown | 78 |
| `dim_payment_type` | 1 moyen de paiement | 7 |
| `dim_company` | 1 compagnie de taxi | 36 |

- **Clés de substitution déterministes** : clé naturelle quand elle existe (`date_key` = `yyyymmdd`, numéro officiel de la zone), sinon un hash stable du libellé (`xxhash64`). Une même valeur donne toujours la même clé d'un run à l'autre : pas de table de correspondance à maintenir, et le modèle reste compatible avec le mode incrémental.
- **Membre Unknown (clé -1)** : une zone absente ou hors référentiel, un libellé vide pointent vers lui. Aucun trajet n'est perdu par une jointure.
- **Contrôlé avant publication** : la table de faits doit réconcilier avec Silver (nombre de trajets et revenu au centime), et l'intégrité référentielle est vérifiée (aucune clé orpheline), sinon `ReconciliationError`.
- **Incrémental** : `fact_trips` est partitionnée par `date_key` ; le DAG quotidien ne remplace que les partitions du jour, les dimensions (petites) sont recalculées.

```sql
-- Revenu et pourboire moyen par compagnie, le week-end, au départ des aéroports
SELECT c.company_name, COUNT(*) AS trips, SUM(f.trip_total) AS revenue, AVG(f.tips) AS avg_tip
FROM fact_trips f
JOIN dim_date d            ON f.date_key = d.date_key
JOIN dim_community_area a  ON f.pickup_area_key = a.area_key
JOIN dim_company c         ON f.company_key = c.company_key
WHERE d.is_weekend AND a.is_airport
GROUP BY c.company_name
ORDER BY revenue DESC
LIMIT 10;
```

### Règles de nettoyage (Silver)

Une ligne part en **quarantaine**, avec le **premier** motif violé : `missing_trip_id`, `duplicate_trip_id`, `invalid_start_timestamp`, `invalid_end_timestamp`, `end_before_start`, `non_positive_duration`, `duration_too_long` (> 6 h), `invalid_distance` (< 0 ou > 300 miles), `invalid_fare`, `invalid_trip_total` (< 0 ou > 1 000 $). Seuils dans `config/pipeline.yaml`. En cas de doublon de `trip_id`, on garde la version du fichier le plus récent.

### Quarantaine

Aucune ligne n'est supprimée silencieusement : `valides + quarantaine = lignes lues` (testé). Chaque ligne en quarantaine garde `reject_reason`, `_source_file`, `source_date` et `quarantined_at`, ce qui permet de l'auditer, de corriger une règle puis de rejouer la fenêtre **sans réingérer**. Le taux de quarantaine est surveillé par le contrôle qualité `reject_ratio`.

```sql
-- ex. dans un notebook : pourquoi a-t-on écarté des lignes ?
SELECT reject_reason, COUNT(*) FROM delta.`s3a://silver/quarantine/taxi_trips` GROUP BY 1 ORDER BY 2 DESC
```

### Contrôles qualité (bloquants)

- **Silver** : `min_rows`, `unique_trip_id`, `not_null_keys`, `non_negative_amounts`, `reject_ratio ≤ 25 %`. Rapport JSON dans `silver/_quality_reports/`. Un échec fait échouer la tâche **avant** la publication de Gold : la BI ne voit jamais de données douteuses.
- **Gold** : réconciliation avec Silver (même nombre de trajets, même revenu total) avant l'écriture des tables.

---

## 4. Robustesse : ce qui ne casse pas le pipeline, et ce qui le fait échouer proprement

| Situation | Comportement |
|---|---|
| API lente, erreur 429/5xx | Retries HTTP avec backoff exponentiel (respect de `Retry-After`), puis 3 retries Airflow sur la tâche |
| Connexion coupée en cours de téléchargement (`IncompleteRead`) | La page seule est retentée (4 essais, backoff). Si la tâche échoue quand même, le retry Airflow passe `--resume` : les jours déjà commités sont sautés, on reprend au jour en échec (testé) |
| L'API change de schéma (colonne supprimée ou renommée) | **Contrat de schéma** vérifié sur chaque page *avant* écriture : arrêt immédiat avec la liste des colonnes manquantes, rien n'atteint le datalake |
| Pagination qui boucle (offset ignoré) | Garde-fou `MAX_PAGES_PER_WINDOW` → `PaginationError` |
| Crash au milieu de l'ingestion d'un jour | Le `_manifest.json` est écrit **en dernier** (marqueur de commit). Silver refuse une fenêtre dont un jour n'a pas de manifest → `BronzeIncompleteError` explicite. Une relance réingère le jour proprement |
| Relance d'une tâche ou de tout le DAG | **Idempotent** : Bronze vide le préfixe du jour, Silver/quarantaine utilisent `replaceWhere`, Gold est recalculé. Testé : deux runs donnent exactement les mêmes tables |
| Correction de la source sur un jour | Rejouer uniquement ce jour : seules ses partitions sont remplacées (testé). En mode quotidien, `MERGE` sur `trip_id` met à jour le trajet corrigé sans doublon, et `daily_revenue` est fusionné sur `trip_date` (testé) |
| Ligne invalide, doublon, horodatage illisible | Quarantaine avec motif, le run continue |
| Trop de lignes invalides | Contrôle qualité en échec, Gold non publié (testé) |
| Agrégation Gold incohérente | Réconciliation Silver/Gold → `ReconciliationError` avant écriture |
| Configuration incohérente (dates inversées, seuil > 100 %…) | `ConfigError` au démarrage, avec la liste des erreurs |
| Fenêtre sans aucune donnée | `EmptyIngestionError` explicite plutôt qu'un Gold vide |
| Grosse fenêtre (trimestre) sur un laptop | Silver traité **par lots de 7 jours** (`silver.batch_days`) : mémoire bornée, chaque lot est une transaction Delta. Timeouts Spark et seuil « zombie » d'Airflow adaptés à une machine chargée |
| Deux runs simultanés | `max_active_runs=1` sur chaque DAG, DAG quotidien en pause à la création ; et toute écriture Delta est transactionnelle |
| Pipeline en retard de plusieurs jours | `catchup=True` : Airflow rejoue chaque jour manquant dans l'ordre, un run par jour. Des runs quotidiens successifs donnent exactement les mêmes tables qu'un run unique sur la fenêtre (testé) |
| Échec d'une tâche | `on_failure_callback` : log structuré `PIPELINE_FAILURE` (point d'accroche pour Slack ou e-mail) |

---

## 5. Stratégie de tests

| Niveau | Fichiers | Ce qui est vérifié |
|---|---|---|
| **Unitaires** (68) | `tests/unit/` | Typage et parsing des horodatages, chaque règle de quarantaine, priorité des motifs, déduplication, lineage de quarantaine, contrat de schéma, KPIs Gold, schéma en étoile (membres Unknown, clés déterministes, calendrier continu, détection des clés orphelines), contrôles qualité, réconciliation, pagination SODA (cas limites, boucle infinie, coupure réseau), protocole de commit et reprise Bronze, validation de la configuration |
| **Intégration stockage** | `tests/integration/test_storage_s3.py` | Vrai client boto3 contre un S3 simulé (moto) **et** le backend disque : même contrat, suppression des pages obsolètes à la ré-ingestion, détection d'une ingestion interrompue |
| **Intégration bout en bout** | `tests/integration/test_pipeline_e2e.py` | API simulée → Bronze → Silver/quarantaine → qualité → Gold en **vrai Spark + Delta** : résultats attendus, idempotence, rejeu d'un seul jour, blocage de Gold par la qualité, refus d'un Bronze incomplet, **mode incrémental** (runs quotidiens = run complet, `MERGE` d'une correction tardive sans doublon) |
| **Intégrité des DAGs** | `tests/integration/test_dag_integrity.py` | Import sans erreur, graphe de dépendances, politiques de retries, paramètres ; DAG quotidien : `@daily`, `catchup`, en pause à la création, Silver en `--merge` |

Les fonctions de transformation sont **pures** (DataFrame → DataFrame), ce qui les rend testables sans stockage. Le stockage passe par une interface `ObjectStore` (S3/MinIO ou disque local), ce qui permet de tester tout le pipeline sans Docker.

---

## 6. Organisation du code

```
├── dags/
│   ├── chicago_taxi_pipeline.py       # DAG manuel sur une fenêtre (orchestration uniquement)
│   └── chicago_taxi_daily.py          # DAG incrémental @daily : MERGE Silver/Gold, backfill 2023
├── src/taxi_pipeline/
│   ├── cli.py                         # point d'entrée unique appelé par les tâches
│   ├── config.py                      # YAML + variables d'environnement (secrets)
│   ├── spark_session.py               # SparkSession : Delta + S3A/MinIO + AQE
│   ├── contracts.py                   # contrat de schéma avec la source
│   ├── storage.py                     # interface ObjectStore : S3/MinIO ou disque local
│   ├── lake.py                        # lecture/écriture Delta centralisée (replaceWhere, OPTIMIZE)
│   ├── ingestion/                     # client SODA paginé + écriture Bronze (protocole de commit)
│   ├── transformations/               # fonctions pures DataFrame -> DataFrame (silver, gold, star)
│   ├── quality/checks.py              # contrôles qualité + réconciliation Gold
│   └── jobs/                          # jobs Spark : lecture -> transformations -> écriture
├── config/pipeline.yaml               # fenêtre, seuils, tuning Spark
├── data/reference/community_areas.csv
├── dashboard/                         # couche d'exposition (Streamlit + DuckDB)
├── tests/
│   ├── unit/                          # 68 tests, fonctions pures
│   ├── integration/                   # S3 simulé, pipeline Spark + Delta complet, DAG
│   └── helpers.py                     # données de test + API SODA simulée
├── .github/workflows/ci.yml           # lint + tests à chaque push
├── pyproject.toml                     # packaging, config pytest et ruff
├── Dockerfile · docker-compose.yml · Makefile · make.ps1 (Windows)
├── docs/images/                       # schéma d'architecture, captures du run Airflow et du dashboard
```

Principe : trois couches séparées. **Transformations pures** (aucune I/O) ← **jobs** (lecture, écriture, sessions) ← **DAG** (orchestration uniquement). Les jobs acceptent une SparkSession et un ObjectStore injectés : c'est ce qui rend le pipeline testable de bout en bout.

---

## 7. Choix techniques et arbitrages

- **Airflow plutôt que Dagster** : standard du marché, que je pratique déjà ; DAG lisible et paramétrable (`params`), retries par tâche (3 sur l'API, 0 sur la qualité, car un échec qualité n'est pas transitoire).
- **Tâches `BashOperator` → CLI** plutôt que du code Spark dans le DAG : chaque étape s'exécute dans son propre process (JVM isolée, mémoire libérée), est lançable à la main pour déboguer, et le DAG reste un simple graphe. En production, on passerait à `SparkSubmitOperator` ou à un job Databricks sans toucher au code métier.
- **Spark en mode local** plutôt qu'un cluster master/workers dans Compose : même API PySpark, beaucoup moins de complexité et de RAM pour ce volume. Le passage sur cluster ne change que `spark.master`.
- **MinIO** comme stockage objet, pour reproduire un datalake S3/ADLS en local.
- **Bronze en CSV brut, non modifié** : rejouabilité totale et traçabilité (`_manifest.json`, `_source_file` propagé jusqu'en Silver). Partitionnement par jour = granularité d'ingestion et de reprise.
- **Delta Lake en Silver/Gold** : transactions ACID, `replaceWhere` pour des réécritures idempotentes d'une fenêtre, `MERGE` pour l'incrémental, time travel, `OPTIMIZE` pour compacter les petits fichiers.
- **`replaceWhere` en manuel, `MERGE` en quotidien** : `replaceWhere` reflète exactement la source sur la fenêtre (y compris les suppressions), idéal pour retraiter une période. `MERGE` sur `trip_id` est un upsert : il absorbe les corrections tardives sans doublon et ne touche que les lignes concernées. Le `MERGE` est borné à la fenêtre du run (`t.trip_date` dans la condition) pour que Delta ne lise que ces partitions.
- **Lecture Bronze sans `inferSchema`** : tout en string puis typage explicite (plus rapide, déterministe, et une valeur mal formée devient un rejet tracé plutôt qu'un crash). Montants en `decimal(10,2)` pour éviter les erreurs d'arrondi des `double`.
- **Idempotence partout** : relancer une même fenêtre donne le même résultat (Bronze : préfixe vidé ; Silver : `replaceWhere` ; Gold : recalcul complet, tables petites).
- **Optimisations Spark** : partition pruning sur `trip_date`, AQE activé (coalescing, skew join), broadcast du référentiel (77 lignes), cache ciblé des DataFrames réutilisés (labellisé en Silver, Silver lu 4 fois en Gold).
- **Quarantaine plutôt que suppression** : on peut auditer et ajuster les règles sans réingérer.
- **Manifest = marqueur de commit** en Bronze (même principe que le fichier `_SUCCESS` de Hadoop) : un lecteur ne voit jamais un jour à moitié écrit.
- **Exposition sans Spark** : le dashboard lit Delta via `deltalake` (delta-rs) et propose du SQL via DuckDB. Léger, et ça montre que le format est ouvert et lisible hors Spark.
- **Silver par lots de jours** plutôt qu'en une passe : sur un trimestre, une passe unique saturait la mémoire d'un laptop (pauses GC → timeouts Spark et Airflow). Le découpage borne la mémoire sans changer le résultat (testé avec 1 et 7 jours par lot).
- **Deux DAGs** : le dataset est historique (2013-2023), d'où un DAG manuel paramétré pour traiter une période d'un coup. Le DAG `@daily` montre le fonctionnement de production : un jour par run, `catchup` pour le backfill, écritures par `MERGE`.
- **Schéma en étoile en plus des tables de KPIs** : les tables de KPIs servent le dashboard (pré-agrégées, rapides) ; le schéma en étoile sert l'analyse libre (un trajet = une ligne de faits, croisable par toutes les dimensions). Clés de substitution par hash pour rester déterministes et incrémentales.
- **Gold incrémental partiel** : seul `daily_revenue` est fusionné jour par jour. Le classement des zones, le profil horaire et le mix de paiement dépendent de tout l'historique : ils sont recalculés, ce qui reste peu coûteux à ce volume.

---

## 8. Avec plus de temps

- **Incrémental complet** : le DAG quotidien existe ; il resterait à rendre les tables Gold globales incrémentales (agrégats additifs stockés par jour puis cumulés) et à gérer les suppressions côté source (`whenNotMatchedBySourceDelete` borné à la fenêtre).
- **Qualité plus riche** : Great Expectations ou Soda Core, contrôles de fraîcheur et de volumétrie vs J-1, branchement du callback d'échec sur Slack ou e-mail.
- **Modélisation dimensionnelle plus poussée** : le schéma en étoile existe ; il resterait des dimensions à historique (SCD type 2, par exemple pour les compagnies), une dimension `dim_taxi`, et dbt pour versionner et tester la couche SQL.
- **Ingestion parallèle** (dynamic task mapping Airflow, un mapping par jour ou par semaine) et checkpoint de reprise au niveau de la page.
- **Observabilité** : métriques par run (lignes ingérées, ratio de rejet, durées) dans une table de monitoring, lineage OpenLineage.
- **Gouvernance / sécurité** : catalogue (Hive Metastore ou Unity Catalog), secrets dans un vault, buckets chiffrés, `taxi_id` pseudonymisé.
- **CD** : la CI existe (lint + tests) ; ajouter le build et le push de l'image, et un test de fumée `docker compose` sur un jour de données réelles.
- **Performance** : Z-ORDER / liquid clustering sur `pickup_community_area`, tuning de la taille des fichiers.
