"""Réglages communs aux scripts.

Par défaut : cluster des TP (Spark standalone + HDFS), lancé depuis le conteneur jupyter.
Dépannage sur le PC : définir la variable d'environnement MODE=local.
"""
import os
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
LOCAL = os.environ.get("MODE", "cluster") == "local"

if LOCAL:
    DATA = str(ROOT / "data")
    TAUX = str(ROOT / "taux_change.csv")
    OUTPUT = str(ROOT / "output")
    RESULTATS = ROOT / "output" / "resultats"
else:
    HDFS = "hdfs://namenode:8020/user/etudiant/airbnb"
    DATA = HDFS + "/data"
    TAUX = DATA + "/taux_change.csv"
    OUTPUT = HDFS + "/output"
    # Petits CSV écrits par le driver : dossier partagé avec Windows (mon-cluster/output)
    RESULTATS = Path("/opt/kit/output/airbnb/resultats")


def session(nom):
    builder = SparkSession.builder.appName(nom)
    if LOCAL:
        builder = (builder.master("local[*]")
                   .config("spark.driver.memory", "4g"))
    else:
        builder = (builder.master("spark://spark-master:7077")
                   .config("spark.executor.memory", os.environ.get("SPARK_MEM", "512m"))
                   .config("spark.driver.memory", "1g"))
    spark = builder.getOrCreate()
    print("Master Spark :", spark.sparkContext.master)
    return spark
