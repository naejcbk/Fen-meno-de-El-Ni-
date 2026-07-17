"""
================================================================================
SPARK STRUCTURED STREAMING — Cerebro calculador de riesgo El Niño / Guayaquil
================================================================================
Consume los 4 tópicos de Kafka, calcula un índice de riesgo compuesto
(lluvia + marea + embalse + TOPOGRAFÍA) por sector, y escribe a:
  1. HDFS zona RAW       (mensajes crudos, particionados por fuente y fecha)
  2. HDFS zona PROCESSED (resultado del join+riesgo, particionado por fecha)
  3. PostgreSQL          (para que dashboard_elnino.py lo visualice)
  4. Consola             (para depuración en vivo)

FACTOR TOPOGRÁFICO: ELEVACIONES_REFERENCIA_MSNM son valores aproximados de
referencia (no un DEM certificado — ver limitaciones en el informe técnico).
Idealmente se derivarían de un DEM abierto (SRTM 30m / Copernicus DEM); aquí
se usan como aproximación justificada de qué tan bajo/expuesto es cada
sector, consistente con los mismos valores que usa dashboard_elnino.py para
su capa de "vulnerabilidad estructural".
================================================================================
"""

import os
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, when, lit, to_timestamp, expr, create_map,
    current_timestamp, to_date, current_date, window, sum as sql_sum
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from itertools import chain


def _cargar_env_local():
    ruta_env = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.exists(ruta_env):
        return
    with open(ruta_env, encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if not linea or linea.startswith("#") or "=" not in linea:
                continue
            clave, _, valor = linea.partition("=")
            os.environ.setdefault(clave.strip(), valor.strip())


_cargar_env_local()

# --------------------------------------------------------------------------
# CONFIGURACIÓN DE POSTGRES (misma BD que lee dashboard_elnino.py)
# --------------------------------------------------------------------------
DB_CONFIG = {
    # OJO: host/puerto DISTINTOS a los que usa dashboard_elnino.py. Spark
    # corre DENTRO de la red docker y debe usar el nombre del contenedor
    # de Postgres y su puerto INTERNO (5432), no "127.0.0.1:5433" (esa
    # dirección solo es válida desde tu máquina Windows, vía el puerto
    # mapeado por docker-compose).
    "host": os.environ.get("SPARK_DB_HOST", "gye_postgis"),
    "dbname": os.environ.get("ELNINO_DB_NAME", "elnino_db"),
    "user": os.environ.get("ELNINO_DB_USER", "admin_elnino"),
    "password": os.environ.get("ELNINO_DB_PASSWORD", "ecuador2026"),
    "port": os.environ.get("SPARK_DB_PORT", "5432"),
}

HDFS_BASE = os.environ.get("HDFS_BASE_URI", "hdfs://namenode:9000/user/bigdata")
# OJO: variable DISTINTA a la que usa productor_clima.py. Spark corre DENTRO
# de la red docker (necesita el hostname interno "kafka:29092"), mientras
# que el productor típicamente corre en tu máquina host (necesita
# "localhost:9092"). Si compartieran el mismo nombre de variable en el
# mismo .env, uno de los dos quedaría mal configurado.
KAFKA_BOOTSTRAP = os.environ.get("SPARK_KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

# Elevación de referencia aproximada por sector (msnm). Debe coincidir con
# la usada en dashboard_elnino.py para la capa de vulnerabilidad estructural.
ELEVACIONES_REFERENCIA_MSNM = {
    "SAUCES_4": 6.0, "SAUCES_6": 6.0, "SAUCES_9": 6.0,
    "ALBORADA_IV_ETAPA": 7.0, "GUAYACANES": 7.0, "SAMANES": 9.0,
    "MUCHO_LOTE_1": 8.0, "URDESA_CENTRAL": 10.0, "KENNEDY_NORTE": 9.0,
    "MALECON_2000": 4.0, "AV_BARCELONA_SAN_EDUARDO": 3.0,
    "SUBURBIO_CISNE_II": 3.0, "GUASMO_SUR": 3.0, "ISLA_TRINITARIA": 2.0,
    "SAMBORONDON_LA_PUNTILLA": 11.0, "DAULE_LA_AURORA": 8.0,
}
ELEVACION_MAX_REFERENCIA = 12.0  # msnm a partir del cual el factor topográfico se considera ~0 riesgo


def asegurar_tablas():
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS alertas_streaming (
                id SERIAL PRIMARY KEY,
                sector VARCHAR(50),
                lluvia_mm_h REAL,
                marea_m REAL,
                sst_anomalia_c REAL,
                embalse_msnm REAL,
                elevacion_msnm REAL,
                indice_riesgo REAL,
                nivel_alerta VARCHAR(50),
                ultima_actualizacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        # Migración: si la tabla ya existía de una corrida anterior con un
        # esquema más viejo, esto agrega las columnas que falten sin
        # necesidad de borrar la tabla manualmente.
        cur.execute("ALTER TABLE alertas_streaming ADD COLUMN IF NOT EXISTS elevacion_msnm REAL;")
        cur.execute("ALTER TABLE alertas_streaming ADD COLUMN IF NOT EXISTS indice_riesgo REAL;")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS tendencia_nacional (
                id SERIAL PRIMARY KEY,
                sst_anomalia_c REAL,
                fecha TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS lluvia_acumulada_ventana (
                id SERIAL PRIMARY KEY,
                sector VARCHAR(50),
                ventana_inicio TIMESTAMP,
                ventana_fin TIMESTAMP,
                lluvia_acumulada_mm REAL,
                insertado_en TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        conn.commit()
        cur.close()
    finally:
        conn.close()


def escribir_a_postgres(df_lote, id_lote):
    """Sink de cada micro-batch hacia PostgreSQL (foreachBatch: el conector
    JDBC no soporta escritura continua en modo streaming directamente).

    dropDuplicates(["sector"]): el join por ventana de tiempo (no por un ID
    exacto) puede emparejar una misma lectura de lluvia con más de una
    lectura de marea/sst/embalse si llegan varios ciclos del productor
    dentro de los 5 minutos de watermark, duplicando filas por sector con
    valores casi idénticos. Aquí nos quedamos con una fila por sector por
    micro-batch antes de insertar."""
    filas = df_lote.dropDuplicates(["sector"]).collect()
    if not filas:
        return
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        cur = conn.cursor()
        for r in filas:
            cur.execute(
                """INSERT INTO alertas_streaming
                   (sector, lluvia_mm_h, marea_m, sst_anomalia_c, embalse_msnm,
                    elevacion_msnm, indice_riesgo, nivel_alerta)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s);""",
                (r["sector"], r["lluvia_mm_h"], r["marea_m"], r["sst_anomalia_c"],
                 r["embalse_msnm"], r["elevacion_msnm"], r["indice_riesgo"], r["nivel_alerta"]),
            )
            cur.execute(
                "INSERT INTO tendencia_nacional (sst_anomalia_c) VALUES (%s);",
                (r["sst_anomalia_c"],),
            )
        conn.commit()
        cur.close()
    except Exception as e:
        print(f"Error escribiendo el lote {id_lote} a PostgreSQL: {e}")
        conn.rollback()
    finally:
        conn.close()


def escribir_acumulado_a_postgres(df_lote, id_lote):
    """Sink del acumulado de lluvia por ventana hacia PostgreSQL."""
    filas = df_lote.collect()
    if not filas:
        return
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        cur = conn.cursor()
        for r in filas:
            cur.execute(
                """INSERT INTO lluvia_acumulada_ventana
                   (sector, ventana_inicio, ventana_fin, lluvia_acumulada_mm)
                   VALUES (%s, %s, %s, %s);""",
                (r["sector"], r["ventana_inicio"], r["ventana_fin"], r["lluvia_acumulada_mm"]),
            )
        conn.commit()
        cur.close()
    except Exception as e:
        print(f"Error escribiendo el acumulado (lote {id_lote}) a PostgreSQL: {e}")
        conn.rollback()
    finally:
        conn.close()


spark = SparkSession.builder \
    .appName("CerebroCalculadorElNino") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema_clima = StructType([
    StructField("id_sector", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("tipo_metrica", StringType(), True),
    StructField("valor", DoubleType(), True)
])

mapa_elevaciones = create_map([lit(x) for x in chain(*ELEVACIONES_REFERENCIA_MSNM.items())])


def leer_topico(nombre_topico):
    return spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", nombre_topico).load()


def escribir_raw_hdfs(df_crudo, nombre_fuente):
    """Zona RAW: guarda cada mensaje tal cual llega de Kafka, particionado
    por fuente y por fecha de procesamiento (punto 3 de los objetivos
    específicos: raw/staging/processed particionado por fecha y fuente)."""
    df_con_metadatos = df_crudo.selectExpr("CAST(value AS STRING) as json_str", "timestamp as ts_kafka") \
        .withColumn("fuente", lit(nombre_fuente)) \
        .withColumn("fecha", to_date(col("ts_kafka")))
    return df_con_metadatos.writeStream \
        .format("parquet") \
        .option("path", f"{HDFS_BASE}/raw/{nombre_fuente}") \
        .option("checkpointLocation", f"{HDFS_BASE}/checkpoints/raw_{nombre_fuente}") \
        .partitionBy("fuente", "fecha") \
        .outputMode("append") \
        .start()


# --- FLUJO 1: LLUVIAS (INAMHI / Open-Meteo) ---
df_lluvia_crudo = leer_topico("inamhi-precipitacion")
lluvias = df_lluvia_crudo.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema_clima).alias("datos")).select("datos.*") \
    .withColumn("ts_lluvia", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("link_key", lit(1)).withWatermark("ts_lluvia", "10 minutes")

# --- ACUMULADO DE LLUVIA POR VENTANA DE TIEMPO (windowing) ---
# Requisito explícito del punto 2 de arquitectura y de la sección 7.1
# ("Intensidad de precipitación: acumulado en ventana de tiempo"). Se usa
# una ventana deslizante de 1 hora que se recalcula cada 5 minutos, para
# tener un acumulado "última hora" que se actualiza con frecuencia.
acumulado_lluvia = lluvias.groupBy(
    window(col("ts_lluvia"), "1 hour", "5 minutes"),
    col("id_sector")
).agg(
    sql_sum("valor").alias("lluvia_acumulada_mm")
).select(
    col("id_sector").alias("sector"),
    col("window.start").alias("ventana_inicio"),
    col("window.end").alias("ventana_fin"),
    col("lluvia_acumulada_mm"),
)

# --- FLUJO 2: MAREAS (INOCAR / modelo armónico) ---
df_marea_crudo = leer_topico("inocar-mareas")
mareas = df_marea_crudo.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema_clima).alias("datos")).select("datos.*") \
    .withColumn("ts_marea", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumnRenamed("valor", "valor_marea").withColumn("link_key", lit(1)).withWatermark("ts_marea", "10 minutes") \
    .select("valor_marea", "ts_marea", "link_key")

# --- FLUJO 3: ANOMALÍA SST (NOAA / Open-Meteo Marine) ---
df_sst_crudo = leer_topico("sst-noaa")
ssts = df_sst_crudo.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema_clima).alias("datos")).select("datos.*") \
    .withColumn("ts_sst", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumnRenamed("valor", "anomalia_sst").withColumn("link_key", lit(1)).withWatermark("ts_sst", "10 minutes") \
    .select("anomalia_sst", "ts_sst", "link_key")

# --- FLUJO 4: EMBALSE (CELEC) ---
df_embalse_crudo = leer_topico("nivel-embalse-celec")
embalses = df_embalse_crudo.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema_clima).alias("datos")).select("datos.*") \
    .withColumn("ts_embalse", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumnRenamed("valor", "nivel_embalse").withColumn("link_key", lit(1)).withWatermark("ts_embalse", "10 minutes") \
    .select("nivel_embalse", "ts_embalse", "link_key")

# --- MULTI-STREAM JOIN (FUSIÓN TOTAL EN CADENA) ---
# marea/sst/embalse son regionales (1 mensaje/ciclo, no por sector) por eso
# el join no las filtra por sector — solo por ventana de tiempo.
join_1 = lluvias.alias("ll") \
    .join(mareas.alias("ma"), expr("ll.link_key = ma.link_key AND ll.ts_lluvia BETWEEN ma.ts_marea - interval 5 minutes AND ma.ts_marea + interval 5 minutes"))
join_2 = join_1 \
    .join(ssts.alias("ss"), expr("ll.link_key = ss.link_key AND ll.ts_lluvia BETWEEN ss.ts_sst - interval 5 minutes AND ss.ts_sst + interval 5 minutes"))
fusión_total = join_2 \
    .join(embalses.alias("em"), expr("ll.link_key = em.link_key AND ll.ts_lluvia BETWEEN em.ts_embalse - interval 5 minutes AND em.ts_embalse + interval 5 minutes"))

# --- MODELADO DE RIESGO (lluvia + marea + embalse + TOPOGRAFÍA) ---
con_elevacion = fusión_total.withColumn(
    "elevacion_msnm", mapa_elevaciones[col("ll.id_sector")]
).withColumn(
    "elevacion_msnm", when(col("elevacion_msnm").isNull(), lit(8.0)).otherwise(col("elevacion_msnm"))
).withColumn(
    # 0 en cota alta (>= ELEVACION_MAX_REFERENCIA), 1 en cota ~0 (riesgo máximo)
    "factor_topografico",
    expr(f"greatest(0.0, least(1.0, ({ELEVACION_MAX_REFERENCIA} - elevacion_msnm) / {ELEVACION_MAX_REFERENCIA}))")
)

reporte_completo = con_elevacion.withColumn(
    "indice_riesgo",
    (col("ll.valor") / 78.0 * 0.30)
    + (col("ma.valor_marea") / 5.1 * 0.25)
    + (col("em.nivel_embalse") / 85.0 * 0.20)
    + (col("factor_topografico") * 0.25)
).withColumn(
    "nivel_alerta",
    when((col("ll.valor") >= 40.0) & (col("ma.valor_marea") >= 4.0), "CRITICO - TAPON HIDRAULICO")
    .when(col("em.nivel_embalse") >= 82.0, "CRITICO - DESBORDE REPRESA")
    .when(col("indice_riesgo") >= 0.7, "ALTO")
    .when(col("indice_riesgo") >= 0.45, "MODERADO")
    .otherwise("BAJO")
).withColumn(
    "fecha", to_date(col("ll.ts_lluvia"))
).withColumn(
    "fuente", lit("fusion_riesgo_multifuente")
).select(
    col("ll.id_sector").alias("sector"),
    col("ll.valor").alias("lluvia_mm_h"),
    col("ma.valor_marea").alias("marea_m"),
    col("ss.anomalia_sst").alias("sst_anomalia_c"),
    col("em.nivel_embalse").alias("embalse_msnm"),
    col("elevacion_msnm"),
    col("indice_riesgo"),
    col("nivel_alerta"),
    col("fecha"),
    col("fuente"),
)

# SALIDAS
asegurar_tablas()

query_pantalla = reporte_completo.drop("fecha", "fuente").writeStream.outputMode("append").format("console").start()

# Zona RAW (una por fuente, particionada por fuente+fecha)
query_raw_lluvia = escribir_raw_hdfs(df_lluvia_crudo, "inamhi-precipitacion")
query_raw_marea = escribir_raw_hdfs(df_marea_crudo, "inocar-mareas")
query_raw_sst = escribir_raw_hdfs(df_sst_crudo, "sst-noaa")
query_raw_embalse = escribir_raw_hdfs(df_embalse_crudo, "nivel-embalse-celec")

# Zona PROCESSED (particionada por fecha Y fuente, igual que la zona raw)
query_hdfs = reporte_completo.writeStream.format("parquet") \
    .option("path", f"{HDFS_BASE}/processed/riesgo_guayaquil") \
    .option("checkpointLocation", f"{HDFS_BASE}/checkpoints/processed_riesgo") \
    .partitionBy("fuente", "fecha") \
    .outputMode("append").start()

# PostgreSQL (para el dashboard)
query_postgres = reporte_completo.drop("fecha", "fuente").writeStream.outputMode("append") \
    .foreachBatch(escribir_a_postgres) \
    .option("checkpointLocation", f"{HDFS_BASE}/checkpoints/postgres_riesgo") \
    .start()

# Acumulado de lluvia por ventana -> Postgres (para la capa del mapa y el
# gráfico de series de tiempo) y HDFS processed (partición fuente+fecha)
query_acumulado_postgres = acumulado_lluvia.writeStream.outputMode("append") \
    .foreachBatch(escribir_acumulado_a_postgres) \
    .option("checkpointLocation", f"{HDFS_BASE}/checkpoints/acumulado_postgres") \
    .start()

query_acumulado_hdfs = acumulado_lluvia \
    .withColumn("fecha", to_date(col("ventana_inicio"))) \
    .withColumn("fuente", lit("acumulado_lluvia_ventana")) \
    .writeStream.format("parquet") \
    .option("path", f"{HDFS_BASE}/processed/acumulado_lluvia") \
    .option("checkpointLocation", f"{HDFS_BASE}/checkpoints/acumulado_hdfs") \
    .partitionBy("fuente", "fecha") \
    .outputMode("append").start()

spark.streams.awaitAnyTermination()
