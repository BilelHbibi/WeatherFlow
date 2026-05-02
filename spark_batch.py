from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, min, max, round, count

# Créer la session Spark
spark = SparkSession.builder \
    .appName("Meteo_Batch") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("🔥 Spark Batch démarré...\n")

# Lire le fichier CSV
df = spark.read.csv(
    "meteo_historique.csv",
    header=True,
    inferSchema=True
)

print(f"📊 Total lignes chargées : {df.count()}")
print()

# ── Analyse 1 : Température moyenne par ville ──
print("🌡️  Température moyenne par ville :")
df.groupBy("ville") \
  .agg(
      round(avg("temperature"), 2).alias("temp_moyenne"),
      round(min("temperature"), 2).alias("temp_min"),
      round(max("temperature"), 2).alias("temp_max"),
      count("ville").alias("nb_mesures")
  ) \
  .orderBy("temp_moyenne", ascending=False) \
  .show()

# ── Analyse 2 : Humidité moyenne par pays ──
print("💧 Humidité moyenne par pays :")
df.groupBy("pays") \
  .agg(round(avg("humidite"), 2).alias("humidite_moyenne")) \
  .orderBy("humidite_moyenne", ascending=False) \
  .show()

# ── Analyse 3 : Ville la plus chaude ──
print("🔥 Ville la plus chaude :")
df.orderBy("temperature", ascending=False).select(
    "ville", "temperature", "description", "timestamp"
).show(1)

# ── Analyse 4 : Ville la plus froide ──
print("🥶 Ville la plus froide :")
df.orderBy("temperature", ascending=True).select(
    "ville", "temperature", "description", "timestamp"
).show(1)

# ── Analyse 5 : Alertes température > 25°C ──
print("⚠️  Alertes température élevée (> 25°C) :")
df.filter(df.temperature > 25).select(
    "ville", "temperature", "description", "timestamp"
).show()

print("✅ Analyse Batch terminée !")
spark.stop()