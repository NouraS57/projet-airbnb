import sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parent.parent

# Mode test : python scripts/02_transformation.py --echantillon
TEST = "--echantillon" in sys.argv
SORTIE = ROOT / "output" / ("test" if TEST else ".")

# Un prix est "atypique" hors des percentiles 1 % et 99 % de sa ville et de
# son type de logement (convention statistique, à ajuster selon le métier)
BAS, HAUT = 0.01, 0.99

spark = (SparkSession.builder.appName("02_transformation")
         .master("local[*]")
         .config("spark.driver.memory", "4g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def lire_csv(chemin):
    return (spark.read
            .option("header", True)
            .option("inferSchema", True)
            .option("multiLine", True)
            .option("quote", '"')
            .option("escape", '"')
            .option("encoding", "ISO-8859-1")
            .csv(str(chemin)))


listings = lire_csv(ROOT / "data" / "Listings.csv")
reviews = lire_csv(ROOT / "data" / "Reviews.csv")
if TEST:
    listings = listings.sample(fraction=0.05, seed=42)
    reviews = reviews.sample(fraction=0.05, seed=42)

# ---------- LOGEMENTS ----------
# 1) Colonnes utiles
df = listings.select("listing_id", "city", "neighbourhood", "room_type",
                     "accommodates", "price", "review_scores_rating")
n_depart = df.count()

print("Valeurs manquantes par colonne :")
df.select([F.count(F.when(F.col(c).isNull(), 1)).alias(c)
           for c in df.columns]).show()

# 2) Doublons
df = df.dropDuplicates(["listing_id"])     # un vrai doublon est supprimé
n_doublons = df.count()

# 3) Lignes valides et lignes rejetées (comme au TP 5, E6)
#    Une valeur impossible n'est pas perdue : la ligne part dans une table de
#    rejets, avec le motif. Les notes manquantes sont gardées : avg() les ignore.
valide = (F.col("listing_id").isNotNull() & F.col("city").isNotNull()
          & F.col("neighbourhood").isNotNull() & F.col("room_type").isNotNull()
          & (F.col("accommodates") > 0) & (F.col("price") > 0))
motif = (F.when(F.col("listing_id").isNull() | F.col("city").isNull()
                | F.col("neighbourhood").isNull() | F.col("room_type").isNull(),
                "champ obligatoire manquant")
          .when(F.col("accommodates").isNull() | (F.col("accommodates") <= 0), "capacité nulle")
          .when(F.col("price").isNull() | (F.col("price") <= 0), "prix nul ou négatif"))

# ~valide | valide.isNull() : une ligne avec une valeur vide (condition NULL)
# va bien dans les rejets au lieu de disparaître
rejets = df.filter(~valide | valide.isNull()).withColumn("motif", motif)
df = df.filter(valide)
n_final = df.count()
n_rejets = rejets.count()

# 4) Conversion en dollars (jointure avec la table des taux)
taux = (spark.read.csv(str(ROOT / "taux_change.csv"),
                       header=True, inferSchema=True)
        .select("city", "taux_usd"))
df = (df.join(F.broadcast(taux), "city", "inner")
        .withColumn("prix_usd", F.round(F.col("price") * F.col("taux_usd"), 2)))

print("Distribution du prix en dollars AVANT filtrage :")
df.select("prix_usd").summary("min", "1%", "25%", "50%", "75%", "99%", "max").show()

# 5) Atypique = signalé mais conservé

seuils = df.groupBy("city", "room_type").agg(
    F.percentile_approx("prix_usd", BAS).alias("seuil_bas"),
    F.percentile_approx("prix_usd", HAUT).alias("seuil_haut"))
df = (df.join(F.broadcast(seuils), ["city", "room_type"])
        .withColumn("prix_atypique",
                    (F.col("prix_usd") < F.col("seuil_bas")) |
                    (F.col("prix_usd") > F.col("seuil_haut")))
        .withColumn("prix_par_personne",
                    F.round(F.col("prix_usd") / F.col("accommodates"), 2))
        .withColumnRenamed("price", "prix_local"))

print("===== BILAN LOGEMENTS =====")
print("Au départ                 :", n_depart)
print("Doublons supprimés        :", n_depart - n_doublons)
print("Lignes rejetées           :", n_rejets)
rejets.groupBy("motif").count().show(truncate=False)
print("Logements conservés       :", n_final)
print("dont prix atypiques       :", df.filter("prix_atypique").count())
print("dont sans note            :",
      df.filter(F.col("review_scores_rating").isNull()).count())
print("Contrôle :", n_doublons, "=", n_final, "conservés +", n_rejets, "rejetés")

# ---------- AVIS ----------
n_avis = reviews.count()
avis = reviews.select("listing_id", "review_id", "date")
valide_avis = (F.col("listing_id").isNotNull() & F.col("review_id").isNotNull()
               & F.col("date").isNotNull())
rejets_avis = (avis.filter(~valide_avis | valide_avis.isNull())
                   .withColumn("motif", F.lit("valeur manquante")))
avis = avis.filter(valide_avis)
n_avis_valides = avis.count()
avis = avis.dropDuplicates(["review_id"]).withColumn("annee", F.year("date"))
n_avis_final = avis.count()
print("===== BILAN AVIS =====")
print("Au départ :", n_avis, "| Rejetés :", rejets_avis.count(),
      "| Doublons supprimés :", n_avis_valides - n_avis_final,
      "| Conservés :", n_avis_final)

# ---------- PARQUET ----------
df.write.mode("overwrite").partitionBy("city").parquet(str(SORTIE / "listings_clean"))
avis.write.mode("overwrite").parquet(str(SORTIE / "reviews_clean"))
# Traçabilité : les lignes écartées sont gardées, avec leur motif
rejets.write.mode("overwrite").parquet(str(SORTIE / "rejets_logements"))
rejets_avis.write.mode("overwrite").parquet(str(SORTIE / "rejets_avis"))

# Relecture de contrôle
controle = spark.read.parquet(str(SORTIE / "listings_clean"))
controle.printSchema()
controle.show(5, False)
print("Parquet écrit dans :", SORTIE.resolve())

spark.stop()