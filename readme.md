# Airbnb : quelle ville, quels quartiers offrent le meilleur rapport qualité-prix ?

Noura Seddouki et Jinane Janus

Dans ce projet, nous avons construit un traitement batch distribué avec PySpark et Spark SQL, en utilisant un cluster Docker composé d'un master Spark, de deux workers et d'un système de stockage HDFS. Les résultats sont ensuite affichés dans un tableau de bord Streamlit.

---

## 1. Notre question

Quelle ville, et quels quartiers, offrent le meilleur rapport qualité-prix pour un séjour Airbnb ?

Nous comparons d'abord les 10 villes entre elles. Ensuite, nous regardons les quartiers d'une ville, pour un type de logement choisi.

## 2. Les données

Nous avons utilisé le jeu de données public « Airbnb Listings & Reviews ». Il vient d'Inside Airbnb et il est diffusé par Maven Analytics :

https://mavenanalytics.io/data-playground/airbnb-listings-reviews

Il contient deux fichiers :
- `Listings.csv` : 279 712 logements et 33 colonnes ;
- `Reviews.csv` : 5 373 143 avis, laissés entre 2008 et mars 2021.

Les logements se trouvent dans 10 villes : Paris, New York, Sydney, Rome, Rio de Janeiro, Istanbul, Mexico, Bangkok, Le Cap et Hong Kong.

Ces fichiers sont trop lourds pour être envoyés avec le projet sur GitHub. Il faut télécharger le ZIP depuis Maven Analytics, extraire les deux fichiers et les placer dans :

`cluster-airbnb/data/airbnb/`

Nous avons aussi ajouté deux petits fichiers :
- `taux_change.csv` : le taux de chaque monnaie locale vers le dollar, au 1er février 2021. Spark s'en sert pour convertir les prix.
- `devises.csv` : le taux du dollar vers l'euro et le dirham, à la même date. Il sert seulement à l'affichage dans Streamlit.

Le fichier `taux_change.csv` doit également être présent dans `cluster-airbnb/data/airbnb/` pour son chargement dans HDFS.

Ces données ont des limites. Les prix sont convertis avec un taux fixe, les données datent de la période Covid, un tiers des logements n'a pas de note, et la médiane calculée par Spark est approchée.

## 3. Les indicateurs

Nous calculons :
- le nombre de logements par ville ;
- le prix moyen et le prix médian par nuit, en dollars ;
- le prix médian par personne, c'est-à-dire le prix divisé par le nombre de voyageurs accueillis ;
- la note moyenne, sur 100 ;
- l'indice qualité-prix, égal à la note moyenne divisée par le prix médian par personne. Nous le calculons par ville, par type de logement et par quartier ;
- le nombre d'avis par ville et par année.

Les prix atypiques, en dehors des 1 % les plus bas et des 1 % les plus hauts de leur ville et de leur type de logement, ne comptent ni dans les moyennes ni dans les classements. Un quartier n'est classé que s'il compte au moins 30 logements notés.

## 4. Organisation du projet

```text
projet-airbnb/
│
├── app/
│   └── dashboard.py
│
├── cluster-airbnb/
│   ├── compose.yaml
│   ├── Dockerfile
│   ├── hadoop.env
│   ├── requirements-jupyter.txt
│   │
│   ├── data/
│   │   └── airbnb/
│   │       ├── Listings.csv
│   │       ├── Reviews.csv
│   │       └── taux_change.csv
│   │
│   ├── notebooks/
│   │   └── airbnb/
│   │       ├── scripts/
│   │       │   ├── config.py
│   │       │   ├── 00_test_env.py
│   │       │   ├── 01_ingestion.py
│   │       │   ├── 02_transformation.py
│   │       │   ├── 03_analyse.py
│   │       │   ├── 04_explain.py
│   │       │   └── 05_verification.py
│   │
│   └── output/
│       └── airbnb/
│           └── resultats/
│
├── scripts/
│   ├── config.py
│   ├── 00_test_env.py
│   ├── 01_ingestion.py
│   ├── 02_transformation.py
│   ├── 03_analyse.py
│   ├── 04_explain.py
│   └── 05_verification.py
│
├── output/
│   └── airbnb/
│       └── resultats/
│           ├── avis_annee.csv
│           ├── par_ville.csv
│           ├── quartiers.csv
│           └── ville_type.csv
│
├── .streamlit/
│   └── config.toml
│
├── taux_change.csv
├── devises.csv
├── requirements.txt
├── .gitignore
└── readme.md
```

Remarque : les fichiers volumineux des datasets et les fichiers temporaires générés par le cluster ne sont pas envoyés sur GitHub. Ils doivent être présents localement pour exécuter le projet.

## 5. Installation

### Prérequis

- Docker Desktop installé et démarré ;
- Python installé sur le PC pour exécuter le tableau de bord Streamlit ;
- Git pour récupérer le projet depuis GitHub.

### Installation des dépendances du tableau de bord

Depuis le dossier principal `projet-airbnb`, ouvrir un terminal et exécuter :

```bash
pip install -r requirements.txt
```

Les dépendances nécessaires aux traitements Spark et à JupyterLab sont installées automatiquement lors de la construction de l'image Docker, grâce au fichier `cluster-airbnb/requirements-jupyter.txt`.

## 6. Relancer le traitement sur le cluster

Les traitements sont exécutés dans un environnement distribué Docker comprenant :
- un Spark Master ;
- deux Spark Workers ;
- un NameNode HDFS ;
- deux DataNodes HDFS ;
- un conteneur JupyterLab.

### 6.1. Préparer les chemins

Dans PowerShell, depuis n'importe quel dossier, définir les chemins du projet :

```powershell
$PROJET = "$HOME\Documents\projet-airbnb"
$CLUSTER = "$PROJET\cluster-airbnb"
```

Adapter `$PROJET` si le projet se trouve dans un autre dossier (par exemple `projet_airbnb`). Si PowerShell est fermé, il faut retaper ces deux lignes.

### 6.2. Préparer les données et les scripts

Télécharger le ZIP des données depuis Maven Analytics, puis placer les fichiers `Listings.csv` et `Reviews.csv` dans :

```text
cluster-airbnb/data/airbnb/
```

Le fichier `taux_change.csv` doit également être présent dans ce dossier.

Créer les dossiers nécessaires :

```powershell
New-Item -ItemType Directory -Force -Path "$CLUSTER\data\airbnb"
New-Item -ItemType Directory -Force -Path "$CLUSTER\notebooks\airbnb\scripts"
```

Copier les scripts du projet vers le dossier utilisé par Jupyter :

```powershell
Copy-Item -Path "$PROJET\scripts\*" -Destination "$CLUSTER\notebooks\airbnb\scripts" -Recurse -Force
```

Copier le fichier des taux de change :

```powershell
Copy-Item -Path "$PROJET\taux_change.csv" -Destination "$CLUSTER\data\airbnb\taux_change.csv" -Force
```

Vérifier que les trois fichiers de données sont présents :

```powershell
Get-ChildItem "$CLUSTER\data\airbnb"
```

### 6.3. Démarrer le cluster Docker

Se placer dans le dossier du cluster :

```powershell
cd $CLUSTER
```

Construire les images et démarrer les services :

```powershell
docker compose --profile hdfs up -d --build
```

Vérifier l'état des conteneurs :

```powershell
docker compose --profile hdfs ps
```

Interfaces disponibles :

- Spark Master : http://localhost:8080
- JupyterLab : http://localhost:8888
- HDFS NameNode : http://localhost:9870

### 6.4. Envoyer les données dans HDFS

Au premier démarrage, le NameNode a besoin d'environ une minute pour être prêt. Si une commande affiche « Connection refused », attendre un peu puis la relancer.

Créer le dossier de destination dans HDFS :

```powershell
docker compose exec namenode hdfs dfs -mkdir -p /user/etudiant/airbnb/data
```

Envoyer les trois fichiers dans HDFS :

```powershell
docker compose exec namenode hdfs dfs -put -f /data/airbnb/Listings.csv /data/airbnb/Reviews.csv /data/airbnb/taux_change.csv /user/etudiant/airbnb/data/
```

Vérifier que les fichiers ont bien été transférés :

```powershell
docker compose exec namenode hdfs dfs -ls -h /user/etudiant/airbnb/data
```

### 6.5. Lancer les traitements Spark

Les scripts doivent être exécutés dans le conteneur Jupyter, et non directement avec Python sur Windows.

Depuis le dossier `cluster-airbnb`, lancer les scripts un par un, dans cet ordre :

**1. Vérification de l'environnement**

```powershell
docker compose exec jupyter python3 /opt/kit/notebooks/airbnb/scripts/00_test_env.py
```

**2. Ingestion des données**

```powershell
docker compose exec jupyter python3 /opt/kit/notebooks/airbnb/scripts/01_ingestion.py
```

**3. Transformation et nettoyage**

Pour tester d'abord la transformation sur un échantillon :

```powershell
docker compose exec jupyter python3 /opt/kit/notebooks/airbnb/scripts/02_transformation.py --echantillon
```

Puis lancer le traitement complet :

```powershell
docker compose exec jupyter python3 /opt/kit/notebooks/airbnb/scripts/02_transformation.py
```

**4. Analyse avec Spark SQL et export des résultats**

```powershell
docker compose exec jupyter python3 /opt/kit/notebooks/airbnb/scripts/03_analyse.py
```

**5. Explication du plan d'exécution et du partitionnement**

```powershell
docker compose exec jupyter python3 /opt/kit/notebooks/airbnb/scripts/04_explain.py
```

**6. Vérification des résultats**

```powershell
docker compose exec jupyter python3 /opt/kit/notebooks/airbnb/scripts/05_verification.py
```

### 6.6. Récupérer les résultats pour Streamlit

Les résultats générés par Spark sont enregistrés dans :

```text
cluster-airbnb/output/airbnb/resultats/
```

Pour les utiliser dans le tableau de bord, les copier vers le dossier principal du projet :

```powershell
New-Item -ItemType Directory -Force -Path "$PROJET\output\airbnb\resultats"

Copy-Item -Path "$CLUSTER\output\airbnb\resultats\*.csv" -Destination "$PROJET\output\airbnb\resultats" -Force
```

Les quatre fichiers CSV attendus sont :
- `par_ville.csv`
- `ville_type.csv`
- `quartiers.csv`
- `avis_annee.csv`

## 7. Résultats obtenus et vérifications

Les traitements ont été exécutés avec succès sur le cluster distribué.

### 7.1. Ingestion

- Listings : 279 712 lignes et 33 colonnes.
- Reviews : 5 373 143 lignes et 4 colonnes.
- 10 villes analysées.

### 7.2. Transformation

- Logements initiaux : 279 712.
- Doublons supprimés : 0.
- Lignes rejetées : 113.
  - 85 logements avec une capacité nulle.
  - 28 logements avec un prix nul.
- Logements conservés : 279 599.
- Prix atypiques : 5 131.
- Logements sans note : 91 292.
- Avis conservés : 5 372 983.

### 7.3. Analyse

Le traitement a généré quatre fichiers CSV :

- `par_ville.csv` : 10 lignes ;
- `ville_type.csv` : 40 lignes ;
- `quartiers.csv` : 559 lignes ;
- `avis_annee.csv` : 123 lignes.

Le classement obtenu met notamment en évidence :
- Mexico City : indice qualité-prix de 7,46 ;
- Istanbul : 7,05 ;
- Bangkok : 6,48 ;
- New York : 2,29.

### 7.4. Exécution distribuée

Le traitement a également permis de vérifier :
- la lecture des données avec 4 partitions ;
- l'utilisation de 200 partitions lors du shuffle ;
- le partition pruning sur la ville de Paris.

### 7.5. Vérification manuelle

Pour le quartier Port Richmond à New York, les résultats obtenus sont :

- Nombre de logements : 5 ;
- Prix moyen : 50,6 ;
- Prix médian : 50 ;
- Prix médian par personne : 24 ;
- Note moyenne : 96,4 ;
- Indice qualité-prix : 4,02.

## 8. Ouvrir le tableau de bord

Depuis le dossier principal `projet-airbnb`, exécuter :

```bash
streamlit run app/dashboard.py
```

La page s'ouvre sur :

http://localhost:8501

Le tableau de bord lit les fichiers CSV du dossier `output/airbnb/resultats/`. Spark et Docker n'ont donc pas besoin de tourner pour consulter les résultats déjà exportés.

Le tableau de bord comporte trois pages :

- **Villes** : classement des 10 villes et carte du monde, avec un filtre par type de logement ;
- **Quartiers** : choix d'une ville et d'un type de logement, puis affichage du podium et du top 10 des quartiers ;
- **Avis** : évolution du nombre d'avis chaque année, pour les 10 villes ou pour les villes choisies.

En haut de la page, on peut afficher les prix en dollars, en euros, en dirhams ou dans la monnaie de chaque ville. Les calculs et le classement restent en dollars.

## 9. Arrêter le cluster

Depuis le dossier `cluster-airbnb`, pour arrêter tous les conteneurs, HDFS compris, sans perdre les données déjà envoyées dans HDFS :

```powershell
docker compose --profile hdfs stop
```

Ne pas utiliser `docker compose down` : cette commande supprime les conteneurs et vide HDFS. Il faudrait alors renvoyer les fichiers dans HDFS (partie 6.4) et relancer les scripts.

Pour redémarrer ultérieurement les services :

```powershell
docker compose --profile hdfs up -d
```