import os
import sys
import glob
import shutil
import zipfile
sys.stdout.reconfigure(encoding='utf-8')

os.environ['HADOOP_HOME'] = 'C:\\hadoop'
os.environ['PATH'] = os.environ['PATH'] + ';C:\\hadoop\\bin'
os.environ['JAVA_HOME'] = 'C:\\Program Files\\Java\\jdk-17.0.19'

def _patch_nativeio_in_jars():
    """
    Workaround pour PySpark 4.0 sur Windows :
    Hadoop 3.4.x appelle access0() directement sans vérifier isAvailable().
    Patch les JARs hadoop-client-api en place pour que access() retourne true
    sans appel natif, évitant UnsatisfiedLinkError quand hadoop.dll est absent.
    Idempotent : ne modifie pas un JAR déjà patché.
    """
    import pyspark
    TARGET = 'org/apache/hadoop/io/nativeio/NativeIO$Windows.class'
    # Bytecode valide 9 octets (sans code mort) : charge et jette les 2 args, retourne 1 (true)
    # aload_0, pop, aload_1, pop, iconst_1, nop, nop, nop, ireturn
    PATCH = bytes([0x2a, 0x57, 0x2b, 0x57, 0x04, 0x00, 0x00, 0x00, 0xac])

    pyspark_jars = os.path.join(os.path.dirname(pyspark.__file__), 'jars')
    ivy_jars = os.path.expanduser(r'~\.ivy2.5.2\jars')
    jars = (glob.glob(os.path.join(pyspark_jars, 'hadoop-client-api-*.jar')) +
            glob.glob(os.path.join(ivy_jars, 'org.apache.hadoop_hadoop-client-api-*.jar')))

    for jar_path in jars:
        try:
            with zipfile.ZipFile(jar_path, 'r') as zin:
                if TARGET not in zin.namelist():
                    continue
                cls = bytearray(zin.read(TARGET))

            # Cherche le motif original: aload_0, aload_1, invokevirtual+2b, invokestatic+2b, ireturn
            idx = next(
                (i for i in range(len(cls) - 8)
                 if cls[i]==0x2a and cls[i+1]==0x2b and cls[i+2]==0xb6
                 and cls[i+5]==0xb8 and cls[i+8]==0xac),
                -1
            )
            # Cherche aussi l'ancien mauvais patch: iconst_1, ireturn, 7 nops
            if idx < 0:
                idx = next(
                    (i for i in range(len(cls) - 8)
                     if (cls[i:i+9] == bytes([0x04, 0xac, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]))),
                    -1
                )
            if idx < 0:
                continue  # déjà patché correctement ou pattern absent

            cls[idx:idx+9] = PATCH
            tmp = jar_path + '.patching'
            with zipfile.ZipFile(jar_path, 'r') as zin:
                with zipfile.ZipFile(tmp, 'w', zipfile.ZIP_DEFLATED) as zout:
                    for info in zin.infolist():
                        zout.writestr(info, bytes(cls) if info.filename == TARGET
                                      else zin.read(info.filename))
            shutil.move(tmp, jar_path)
        except Exception:
            pass  # best-effort, continuer si un JAR est en lecture seule

_patch_nativeio_in_jars()

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when
from pyspark.sql.types import StructType, StructField, StringType, FloatType

# Créer la session Spark
spark = SparkSession.builder \
    .appName("Meteo_Streaming") \
    .master("local[2]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.executor.heartbeatInterval", "60s") \
    .config("spark.network.timeout", "800s") \
    .config("spark.storage.blockManagerTimeoutIntervalMs", "600000") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("⚡ Spark Streaming démarré...\n")

# Schéma des données météo
schema = StructType([
    StructField("ville", StringType()),
    StructField("pays", StringType()),
    StructField("temperature", FloatType()),
    StructField("humidite", FloatType()),
    StructField("vent", FloatType()),
    StructField("description", StringType()),
    StructField("timestamp", StringType())
])

# Lire depuis Kafka
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "meteo") \
    .option("startingOffsets", "latest") \
    .load()

# Parser le JSON
df_meteo = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Ajouter les alertes
df_alertes = df_meteo.withColumn(
    "alerte",
    when(col("temperature") > 35, "🔴 ALERTE CHALEUR EXTREME")
    .when(col("temperature") > 30, "🟠 Température élevée")
    .when(col("temperature") < 5, "🔵 ALERTE FROID EXTREME")
    .when(col("vent") > 20, "🟡 ALERTE VENT FORT")
    .otherwise("🟢 Normal")
)

# Afficher en temps réel
query = df_alertes.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", "D:/tmp/checkpoint") \
    .start()

print("👀 En attente des données en temps réel...\n")
query.awaitTermination()