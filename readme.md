# Airbnb : quelle ville, quels quartiers offrent le meilleur rapport qualité-prix ?

Projet de fin de module Big Data et Programmation Distribuée

Noura Seddouki et Jinane Janus

Dans ce projet, nous avons construit un traitement batch avec PySpark et Spark SQL, puis nous avons affiché les résultats dans un tableau de bord Streamlit.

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

Ces fichiers sont trop lourds pour être envoyés avec le projet. Il faut télécharger le zip sur Maven Analytics, puis placer `Listings.csv` et `Reviews.csv` dans le dossier `data/`.

Nous avons aussi ajouté deux petits fichiers :
- `taux_change.csv` : le taux de chaque monnaie locale vers le dollar, au 1er février 2021. Spark s'en sert pour convertir les prix.
- `devises.csv` : le taux du dollar vers l'euro et le dirham, à la même date. Il sert seulement à l'affichage dans Streamlit.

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

```
projet_airbnb/
├── data/                     Listings.csv, Reviews.csv (à télécharger)
├── scripts/
│   ├── 00_test_env.py        vérifie Python, Spark et les fichiers
│   ├── 01_ingestion.py       lecture des CSV et schéma
│   ├── 02_transformation.py  nettoyage, table des rejets, conversion en dollars, Parquet partitionné par ville
│   ├── 03_analyse.py         indicateurs en Spark SQL et export CSV
│   ├── 04_explain.py         plan d'exécution et partitionnement
│   └── 05_verification.py    comparaison avec un calcul fait à la main
├── app/
│   └── dashboard.py          tableau de bord Streamlit
├── .streamlit/config.toml    thème du tableau de bord
├── output/                   créé par les scripts (Parquet et résultats en CSV)
├── captures_rapport/         captures d'écran du rapport
├── taux_change.csv
├── devises.csv
└── requirements.txt
```

## 5. Installation

Il faut d'abord installer :
- Python 3.10 ou 3.11 ;
- Java 17 (Eclipse Temurin, https://adoptium.net) et la variable `JAVA_HOME`. PySpark 3.5 ne marche pas avec une version plus récente de Java ;
- sous Windows seulement, `winutils.exe` et `hadoop.dll` (https://github.com/cdarlint/winutils, dossier `hadoop-3.3.5/bin`), à placer dans `C:\hadoop\bin`. Il faut ensuite créer la variable `HADOOP_HOME=C:\hadoop` et ajouter `C:\hadoop\bin` au `Path`.

Puis les bibliothèques Python :
```
pip install -r requirements.txt
```

## 6. Relancer le traitement

Depuis le dossier `projet_airbnb`, lancez les scripts dans cet ordre :

```
python scripts/00_test_env.py
python scripts/01_ingestion.py
python scripts/02_transformation.py
python scripts/03_analyse.py
python scripts/04_explain.py
python scripts/05_verification.py
```

Pour tester d'abord la transformation sur 5 % des données (le résultat va dans `output/test/`) :
```
python scripts/02_transformation.py --echantillon
```

Voici ce que chaque script doit afficher :
- `00` : trois fichiers `OK`, puis `Lignes relues : 10` ;
- `02` : 279 599 logements conservés et 113 rejetés (85 capacités nulles, 28 prix nuls), 5 372 983 avis conservés, 10 dossiers `city=...` dans `output/listings_clean`, et les lignes écartées dans `output/rejets_logements` et `output/rejets_avis` ;
- `03` : `Contrôle logements : 274474 = 274474 = 274474`, `Contrôle avis : 5372983 = 5372983`, puis 4 fichiers CSV dans `output/resultats/` ;
- `04` : deux `Exchange` dans le premier plan, et `PartitionFilters: [... (city = Paris)]` dans le second ;
- `05` : pour Port Richmond (New York), un prix moyen de 50,6, un prix médian de 50, un prix médian par personne de 24, une note moyenne de 96,4 et un indice de 4,02.

## 7. Ouvrir le tableau de bord

```
streamlit run app/dashboard.py
```

La page s'ouvre sur http://localhost:8501. Elle lit seulement les CSV de `output/resultats/`, donc Spark n'a pas besoin de tourner.

Le tableau de bord a trois pages :
- Villes : le classement des 10 villes et une carte du monde, avec un filtre par type de logement ;
- Quartiers : on choisit une ville et un type de logement, puis on voit le podium et le top 10 des quartiers ;
- Avis : l'évolution du nombre d'avis chaque année, pour les 10 villes ou pour les villes choisies.

En haut de la page, on peut afficher les prix en dollars, en euros, en dirhams ou dans la monnaie de chaque ville. Les calculs et le classement restent en dollars.