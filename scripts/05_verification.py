from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent

# Un petit quartier de New York : 5 logements, tous notés, prix déjà en dollars
VILLE, QUARTIER = "New York", "Port Richmond"

spark = (SparkSession.builder.appName("05_verification")
         .master("local[*]")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

logements = spark.read.parquet(str(ROOT / "output" / "listings_clean"))
logements.createOrReplaceTempView("logements")

# ---------- 1. LES LIGNES À CALCULER À LA MAIN ----------
spark.sql(f"""
    SELECT listing_id, room_type, accommodates,
           prix_usd, prix_par_personne, review_scores_rating
    FROM logements
    WHERE city = '{VILLE}' AND neighbourhood = '{QUARTIER}'
      AND NOT prix_atypique
    ORDER BY prix_usd""").show()

# Faites le calcul à la main AVANT de regarder la suite :
# prix moyen, prix médian, prix médian par personne, note moyenne, indice

# ---------- 2. LE MÊME CALCUL PAR SPARK (même formule qu'en 03) ----------
spark.sql(f"""
    SELECT city, neighbourhood,
           COUNT(*)                                     AS nb_logements,
           ROUND(AVG(prix_usd), 2)                      AS prix_moyen,
           ROUND(percentile_approx(prix_usd, 0.5), 2)   AS prix_median,
           ROUND(percentile_approx(prix_par_personne, 0.5), 2) AS prix_median_personne,
           ROUND(AVG(review_scores_rating), 1)          AS note_moyenne,
           ROUND(AVG(review_scores_rating)
                 / percentile_approx(prix_par_personne, 0.5), 2) AS indice_qp
    FROM logements
    WHERE city = '{VILLE}' AND neighbourhood = '{QUARTIER}'
      AND NOT prix_atypique
    GROUP BY city, neighbourhood""").show(truncate=False)

spark.stop()
