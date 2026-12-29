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
df = df.dropDuplicates(["listing_id"])
n_doublons = df.count()

# 3) Champs indispensables et capacité valide
#    (les notes manquantes sont gardées : avg() les ignore)
df = (df.dropna(subset=["listing_id", "city", "neighbourhood",
                        "room_type", "accommodates", "price"])
        .filter(F.col("accommodates") > 0))
n_complets = df.count()

# 4) Conversion en dollars (jointure avec la table des taux)
taux = (spark.read.csv(str(ROOT / "taux_change.csv"),
                       header=True, inferSchema=True)
        .select("city", "taux_usd"))
df = (df.join(F.broadcast(taux), "city", "inner")
        .withColumn("prix_usd", F.round(F.col("price") * F.col("taux_usd"), 2)))

print("Distribution du prix en dollars AVANT filtrage :")
df.select("prix_usd").summary("min", "1%", "25%", "50%", "75%", "99%", "max").show()

# 5) Impossible = supprimé ; atypique = signalé mais conservé
df = df.filter(F.col("prix_usd") > 0)
n_final = df.count()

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
print("Lignes incomplètes        :", n_doublons - n_complets)
print("Prix nuls ou négatifs     :", n_complets - n_final)
print("Logements conservés       :", n_final)
print("dont prix atypiques       :", df.filter("prix_atypique").count())
print("dont sans note            :",
      df.filter(F.col("review_scores_rating").isNull()).count())

# ---------- AVIS ----------
n_avis = reviews.count()
avis = (reviews.select("listing_id", "review_id", "date")
        .dropna()
        .dropDuplicates(["review_id"])
        .withColumn("annee", F.year("date")))
print("===== BILAN AVIS =====")
print("Au départ :", n_avis, "| Conservés :", avis.count())

# ---------- PARQUET ----------
df.write.mode("overwrite").partitionBy("city").parquet(str(SORTIE / "listings_clean"))
avis.write.mode("overwrite").parquet(str(SORTIE / "reviews_clean"))

# Relecture de contrôle
controle = spark.read.parquet(str(SORTIE / "listings_clean"))
controle.printSchema()
controle.show(5, False)
print("Parquet écrit dans :", SORTIE.resolve())

spark.stop()