from config import OUTPUT, session


spark = session("04_explain")
spark.sparkContext.setLogLevel("ERROR")

logements = spark.read.parquet(OUTPUT + "/listings_clean")
logements.createOrReplaceTempView("logements")

# ---------- 1. LES PARTITIONS ----------
print("Partitions à la lecture du Parquet :", logements.rdd.getNumPartitions())
print("Partitions après un shuffle (spark.sql.shuffle.partitions) :",
      spark.conf.get("spark.sql.shuffle.partitions"))

# ---------- 2. LE PLAN D'UNE AGRÉGATION ----------
par_ville = spark.sql("""
    SELECT city,
           COUNT(*)                                   AS nb_logements,
           ROUND(percentile_approx(prix_usd, 0.5), 2) AS prix_median
    FROM logements
    WHERE NOT prix_atypique
    GROUP BY city
    ORDER BY prix_median DESC""")
par_ville.show()
print("===== PLAN : GROUP BY city puis ORDER BY =====")
par_ville.explain()

# ---------- 3. L'ÉLAGAGE DES PARTITIONS ----------
# Le Parquet est rangé en un dossier par ville (partitionBy("city"))
paris = spark.sql("""
    SELECT COUNT(*) AS nb_logements
    FROM logements
    WHERE city = 'Paris'""")
paris.show()
print("===== PLAN : filtre sur une seule ville =====")
paris.explain()

spark.stop()
