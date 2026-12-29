import sys
from pathlib import Path
import pyspark
from pyspark.sql import SparkSession

# Racine du projet = dossier parent de scripts/
ROOT = Path(__file__).resolve().parent.parent

print("Python :", sys.version.split()[0])
print("PySpark :", pyspark.__version__)

spark = SparkSession.builder.appName("test_env").master("local[*]").getOrCreate()

# 1) Les fichiers sont-ils au bon endroit ?
for nom in ["data/Listings.csv", "data/Reviews.csv", "taux_change.csv"]:
    print(nom, "->", "OK" if (ROOT / nom).exists() else "MANQUANT")

# 2) Spark sait-il lire un CSV ?
taux = spark.read.csv(str(ROOT / "taux_change.csv"), header=True, inferSchema=True)
taux.show()

# 3) Spark sait-il écrire et relire du Parquet ?
chemin = str(ROOT / "output" / "test_parquet")
taux.write.mode("overwrite").parquet(chemin)
print("Lignes relues :", spark.read.parquet(chemin).count())

spark.stop()