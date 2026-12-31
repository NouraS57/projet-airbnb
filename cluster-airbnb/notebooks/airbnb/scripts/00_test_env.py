import sys
import pyspark
from config import DATA, TAUX, OUTPUT, session


print("Python :", sys.version.split()[0])
print("PySpark :", pyspark.__version__)

spark = session("00_test_env")

# 1) Les fichiers sont-ils au bon endroit (HDFS sur le cluster) ?
for chemin in [DATA + "/Listings.csv", DATA + "/Reviews.csv", TAUX]:
    p = spark._jvm.org.apache.hadoop.fs.Path(chemin)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    print(chemin, "->", "OK" if fs.exists(p) else "MANQUANT")

# 2) Spark sait-il lire un CSV ?
taux = spark.read.csv(TAUX, header=True, inferSchema=True)
taux.show()

# 3) Spark sait-il écrire et relire du Parquet ?
chemin = OUTPUT + "/test_parquet"
taux.write.mode("overwrite").parquet(chemin)
print("Lignes relues :", spark.read.parquet(chemin).count())

spark.stop()