"""
lakehouse/ingestion/streaming/streaming_social_para_bronze.py
============================================================
Consome posts sociais do Kafka em micro-batches configuráveis
e deposita na Bronze Iceberg.

Trigger por defeito: processingTime="5 minutes"
  Justificação: a fonte social é naturalmente contínua e volátil. Capturar em
  micro-batches curtos reduz o risco de perder eventos e permite actualizar as
  métricas sociais com baixa latência, sem obrigar a processar cada mensagem
  isoladamente.

Checkpoint em MinIO: garante exactly-once e retoma do offset correto
após restart, sem re-processar nem perder posts.

Tabela destino: iceberg.bronze.social_posts

Opcionalmente, cada micro-batch pode refrescar Silver e Gold social. Isto é
controlado por SOCIAL_STREAM_REFRESH_GOLD=true|false. A reconstrução da fact de
tendências fica separada em SOCIAL_STREAM_REFRESH_TRENDS porque é mais pesada.
"""

import os
import sys
from datetime import datetime, timezone
from pyspark import StorageLevel
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    ArrayType, BooleanType, IntegerType,
)

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark

KAFKA_BROKER   = os.getenv("KAFKA_BROKER",   "kafka:9092")
TOPIC_SOCIAL = os.getenv("TOPIC_SOCIAL", "urbanedge.social.posts")
SOCIAL_STREAM_TRIGGER = os.getenv("SOCIAL_STREAM_TRIGGER", "5 minutes")
SOCIAL_STREAM_CHECKPOINT = os.getenv(
    "SOCIAL_STREAM_CHECKPOINT",
    "s3a://lakehouse/checkpoints/social_posts",
)
SOCIAL_STREAM_REFRESH_GOLD = os.getenv(
    "SOCIAL_STREAM_REFRESH_GOLD",
    "true",
).lower() in {"1", "true", "yes", "sim"}
SOCIAL_STREAM_REFRESH_TRENDS = os.getenv(
    "SOCIAL_STREAM_REFRESH_TRENDS",
    "false",
).lower() in {"1", "true", "yes", "sim"}

SCHEMA_SOCIAL = StructType([
    StructField("post_id",                    StringType(),            True),
    StructField("plataforma",                 StringType(),            True),
    StructField("timestamp",                  StringType(),            True),
    StructField("sku_mencionado",             StringType(),            True),
    StructField("marca_mencionada",           StringType(),            True),
    StructField("sentiment",                  StringType(),            True),
    StructField("hashtags",                   ArrayType(StringType()), True),
    # FIX: campo texto adicionado — o produtor envia texto real (não texto_snippet)
    # sem este campo, o modelo de sentimento recebia sempre strings vazias → sempre neutro
    StructField("texto",                      StringType(),            True),
    StructField("texto_snippet",              StringType(),            True),
    StructField("nome_produto_mencionado",    StringType(),            True),
    StructField("sku_ground_truth",           StringType(),            True),
    StructField("lingua",                     StringType(),            True),
    StructField("pais_utilizador",            StringType(),            True),
    StructField("likes",                      LongType(),              True),
    StructField("shares",                     LongType(),              True),
    StructField("comments",                   LongType(),              True),
    StructField("saves",                      LongType(),              True),
    StructField("views",                      LongType(),              True),
    StructField("user_followers",             LongType(),              True),
    StructField("is_influencer",              BooleanType(),           True),
    StructField("is_verified",                BooleanType(),           True),
    StructField("tem_link_produto",           BooleanType(),           True),
])

DDL_SOCIAL_POSTS = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.social_posts (
        post_id STRING, plataforma STRING, timestamp STRING,
        sku_mencionado STRING, marca_mencionada STRING,
        sentiment STRING, hashtags ARRAY<STRING>,
        texto STRING, texto_snippet STRING,
        nome_produto_mencionado STRING, sku_ground_truth STRING,
        lingua STRING, pais_utilizador STRING,
        likes BIGINT, shares BIGINT, comments BIGINT,
        saves BIGINT, views BIGINT,
        user_followers BIGINT, is_influencer BOOLEAN, is_verified BOOLEAN,
        tem_link_produto BOOLEAN,
        ingested_at TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (truncate(10, timestamp))
"""

def refresh_silver_gold(spark, batch_id: int):
    """
    Refresca Silver e Gold social após um micro-batch.

    Mantém a responsabilidade principal do stream na ingestão, mas permite uma
    cadência analítica curta quando o cenário pede dashboards quase em tempo
    real. O intervalo continua configurável via SOCIAL_STREAM_TRIGGER.
    """
    data_processo = os.getenv("DATA_PROCESSO") or datetime.now(timezone.utc).date().isoformat()
    os.environ["DATA_PROCESSO"] = data_processo
    os.environ.setdefault("SOCIAL_SENTIMENT_MODE", "api")
    os.environ["SOCIAL_FORCE_DATE_FILTER"] = "true"

    from lakehouse.processing.silver import bronze_para_silver_social as silver_social
    from lakehouse.processing.gold import silver_para_gold as gold

    silver_social.DATA_PROCESSO = data_processo
    silver_social.SOCIAL_SENTIMENT_MODE = os.getenv("SOCIAL_SENTIMENT_MODE", "api").lower()
    silver_social.SOCIAL_API_BATCH_SIZE = int(os.getenv("SOCIAL_API_BATCH_SIZE") or "512")
    silver_social.SOCIAL_FORCE_DATE_FILTER = True

    api_disponivel = False
    if silver_social.SOCIAL_SENTIMENT_MODE != "bronze":
        api_disponivel = silver_social.verificar_api_disponivel()

    print(f"[Social Streaming] Batch {batch_id}: a refrescar Silver social...")
    silver_df = silver_social.transformar(spark, api_disponivel)
    if silver_df is None:
        print(f"[Social Streaming] Batch {batch_id}: sem dados para Silver social.")
        return

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    spark.sql(silver_social.DDL_SENTIMENTO_SOCIAL)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    silver_df.writeTo(silver_social.TABELA_DESTINO).overwritePartitions()

    print(f"[Social Streaming] Batch {batch_id}: a refrescar Gold social...")
    try:
        fact_social = gold.construir_fact_social_produto_diario(spark)
        if fact_social is not None:
            gold.escrever_gold(spark, fact_social, "iceberg.gold.facto_social_produto_diario")
    except Exception as exc:
        print(f"[Social Streaming] Batch {batch_id}: Gold social saltada ({exc}).")

    if SOCIAL_STREAM_REFRESH_TRENDS:
        try:
            fact_vendas = gold.construir_fact_vendas_diarias(spark)
            gold.escrever_gold(spark, fact_vendas, "iceberg.gold.facto_vendas_diarias")
            fact_tendencias = gold.construir_fact_tendencias_produto(fact_vendas)
            gold.escrever_gold(spark, fact_tendencias, "iceberg.gold.facto_tendencias_produto")
        except Exception as exc:
            print(f"[Social Streaming] Batch {batch_id}: Gold tendencias saltada ({exc}).")

    print(f"[Social Streaming] Batch {batch_id}: Silver/Gold social atualizadas.")


def main():
    spark = build_spark("UrbanEdge-Social-Streaming-Bronze")

    # Cria a tabela ANTES do stream (DDL SQL = JVM puro, sem workers Python)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_SOCIAL_POSTS)
    print("[Social Streaming] Tabela iceberg.bronze.social_posts pronta.")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe",        TOPIC_SOCIAL)
        .option("startingOffsets",  "latest")
        .option("failOnDataLoss",   "false")
        .load()
    )

    parsed_df = (
        raw_df
        .select(from_json(col("value").cast("string"), SCHEMA_SOCIAL).alias("d"))
        .select("d.*")
        .withColumn("ingested_at", current_timestamp())
    )

    def write_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df = batch_df.dropDuplicates(["post_id"]).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            n = batch_df.count()
            batch_df.writeTo("iceberg.bronze.social_posts").append()
            print(f"[Social Streaming] Batch {batch_id}: {n} posts únicos → bronze.social_posts")
            if SOCIAL_STREAM_REFRESH_GOLD:
                refresh_silver_gold(spark, batch_id)
        finally:
            batch_df.unpersist()

    query = (
        parsed_df.writeStream
        .foreachBatch(write_batch)
        .option("checkpointLocation", SOCIAL_STREAM_CHECKPOINT)
        .trigger(processingTime=SOCIAL_STREAM_TRIGGER)
        .start()
    )

    print(
        "[Social Streaming] A correr. "
        f"Trigger: {SOCIAL_STREAM_TRIGGER}. "
        f"Refresh Silver/Gold: {SOCIAL_STREAM_REFRESH_GOLD}. "
        f"Refresh tendencias: {SOCIAL_STREAM_REFRESH_TRENDS}."
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
