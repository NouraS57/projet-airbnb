from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent

spark = (SparkSession.builder.appName("01_ingestion")
         .master("local[*]")
         .config("spark.driver.memory", "4g")
         .getOrCreate())


def lire_csv(chemin):
    return (spark.read
            .option("header", True)        # 1re ligne = noms des colonnes
            .option("inferSchema", True)   # Spark devine les types
            .option("multiLine", True)     # certains textes tiennent sur plusieurs lignes
            .option("quote", '"')
            .option("escape", '"')         # guillemets à l'intérieur d'un texte
            .option("encoding", "ISO-8859-1")
            .csv(str(chemin)))


listings = lire_csv(ROOT / "data" / "Listings.csv")
reviews = lire_csv(ROOT / "data" / "Reviews.csv")

for nom, df in [("LISTINGS", listings), ("REVIEWS", reviews)]:
    print(f"\n===== {nom} =====")
    df.printSchema()
    print("Lignes :", df.count(), "| Colonnes :", len(df.columns))

print("\nVilles des logements :")
listings.groupBy("city").count().orderBy("count", ascending=False).show(20, False)

# Les villes de taux_change.csv correspondent-elles à celles des données ?
taux = spark.read.csv(str(ROOT / "taux_change.csv"), header=True, inferSchema=True)
print("Villes sans taux (le tableau doit être vide) :")
listings.select("city").distinct().join(taux, "city", "left_anti").show(20, False)

listings.select("listing_id", "city", "neighbourhood", "room_type",
                "accommodates", "price", "review_scores_rating").show(5, False)

spark.stop()