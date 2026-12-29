import csv
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parent.parent
DOSSIER = ROOT / "output" / "resultats"

# Un quartier n'entre dans le classement que s'il a assez de logements notés
MIN_NOTES = 30

spark = (SparkSession.builder.appName("03_analyse")
         .master("local[*]")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# ---------- 1. LIRE LES DONNÉES PRÉPARÉES ----------
logements = spark.read.parquet(str(ROOT / "output" / "listings_clean"))
avis = spark.read.parquet(str(ROOT / "output" / "reviews_clean"))
logements.createOrReplaceTempView("logements")
avis.createOrReplaceTempView("avis")
print("Logements :", logements.count(), "| Avis :", avis.count())

# ---------- 2. KPI PAR VILLE ----------
# Prix et classements : sans les prix atypiques
# AVG ignore les notes manquantes
par_ville = spark.sql("""
    SELECT city,
           COUNT(*)                                     AS nb_logements,
           COUNT(review_scores_rating)                  AS nb_notes,
           ROUND(AVG(prix_usd), 2)                      AS prix_moyen,
           ROUND(percentile_approx(prix_usd, 0.5), 2)   AS prix_median,
           ROUND(percentile_approx(prix_par_personne, 0.5), 2) AS prix_median_personne,
           ROUND(AVG(review_scores_rating), 1)          AS note_moyenne,
           ROUND(AVG(review_scores_rating)
                 / percentile_approx(prix_par_personne, 0.5), 2) AS indice_qp
    FROM logements
    WHERE NOT prix_atypique
    GROUP BY city
    ORDER BY indice_qp DESC""")
par_ville.show(truncate=False)

# ---------- 3. KPI PAR VILLE ET TYPE DE LOGEMENT ----------
# On compare un logement entier à un logement entier,
# une chambre privée à une chambre privée...
ville_type = spark.sql("""
    SELECT city, room_type,
           COUNT(*)                                     AS nb_logements,
           ROUND(percentile_approx(prix_usd, 0.5), 2)   AS prix_median,
           ROUND(percentile_approx(prix_par_personne, 0.5), 2) AS prix_median_personne,
           ROUND(AVG(review_scores_rating), 1)          AS note_moyenne,
           ROUND(AVG(review_scores_rating)
                 / percentile_approx(prix_par_personne, 0.5), 2) AS indice_qp
    FROM logements
    WHERE NOT prix_atypique
    GROUP BY city, room_type
    ORDER BY city, room_type""")
ville_type.show(10, truncate=False)

# ---------- 4. CLASSEMENT DES QUARTIERS (fonction de fenêtre) ----------
# Un classement séparé pour chaque ville et chaque type de logement
quartiers = spark.sql(f"""
    SELECT * FROM (
        SELECT city, room_type, neighbourhood, nb_logements, nb_notes,
               prix_median, prix_median_personne, note_moyenne, indice_qp,
               ROW_NUMBER() OVER (PARTITION BY city, room_type
                                  ORDER BY indice_qp DESC) AS rang
        FROM (
            SELECT city, room_type, neighbourhood,
                   COUNT(*)                                     AS nb_logements,
                   COUNT(review_scores_rating)                  AS nb_notes,
                   ROUND(percentile_approx(prix_usd, 0.5), 2)   AS prix_median,
                   ROUND(percentile_approx(prix_par_personne, 0.5), 2) AS prix_median_personne,
                   ROUND(AVG(review_scores_rating), 1)          AS note_moyenne,
                   ROUND(AVG(review_scores_rating)
                         / percentile_approx(prix_par_personne, 0.5), 2) AS indice_qp
            FROM logements
            WHERE NOT prix_atypique
            GROUP BY city, room_type, neighbourhood)
        WHERE nb_notes >= {MIN_NOTES})
    ORDER BY city, room_type, rang""")
quartiers.filter("city = 'Paris' AND room_type = 'Entire place'").show(5, truncate=False)

# ---------- 5. AVIS PAR VILLE ET PAR ANNÉE ----------
# Granularité : on agrège d'abord les avis (une ligne par logement et par
# année), puis on joint aux logements (une ligne par logement)
avis_annee = spark.sql("""
    WITH avis_logement AS (
        SELECT listing_id, annee, COUNT(*) AS nb_avis
        FROM avis
        GROUP BY listing_id, annee)
    SELECT l.city, a.annee, SUM(a.nb_avis) AS nb_avis
    FROM avis_logement a
    JOIN logements l ON a.listing_id = l.listing_id
    GROUP BY l.city, a.annee
    ORDER BY l.city, a.annee""")
avis_annee.show(5)

# ---------- 6. TOTAUX DE CONTRÔLE ----------
print("Contrôle logements :",
      par_ville.agg(F.sum("nb_logements")).first()[0], "=",
      ville_type.agg(F.sum("nb_logements")).first()[0], "=",
      logements.filter("NOT prix_atypique").count())
print("Contrôle avis      :",
      avis_annee.agg(F.sum("nb_avis")).first()[0], "=", avis.count())

# ---------- 7. EXPORT EN CSV ----------
os.makedirs(DOSSIER, exist_ok=True)


def exporter(df, nom):
    chemin = DOSSIER / f"{nom}.csv"
    lignes = df.collect()          # petit résultat agrégé : sans risque
    with open(chemin, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows(lignes)
    print(nom, ":", len(lignes), "lignes,", os.path.getsize(chemin), "octets")


exporter(par_ville, "par_ville")
exporter(ville_type, "ville_type")
exporter(quartiers, "quartiers")
exporter(avis_annee, "avis_annee")

spark.stop()
