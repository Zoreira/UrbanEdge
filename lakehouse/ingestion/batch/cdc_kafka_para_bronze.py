"""
lakehouse/ingestion/batch/cdc_kafka_para_bronze.py
=================================================
Lê todos os eventos CDC acumulados no Kafka desde o último batch
e deposita nas tabelas Bronze Iceberg.

FLUXO:
  Durante o dia:
    PostgreSQL OLTP (vendas, stock)
      → WAL lógico (wal_level=logical)
      → Debezium (Kafka Connect)
      → Kafka (cdc.public.vendas, cdc.public.stock)
      → ACUMULA (retenção 7 dias)

  Às 02h00 via Airflow pipeline_diario:
    Este script lê TODOS os offsets desde o último checkpoint,
    escreve um batch eficiente em Bronze Iceberg, e termina.

CHECKPOINT (exactly-once):
  O Spark guarda o último offset processado em MinIO.
  Cada execução começa exactamente onde a anterior terminou.
  Exemplo de 3 dias consecutivos:
    Dia 18 às 02:00 → offsets   0-1200, checkpoint = 1200
    Dia 19 às 02:00 → offsets 1201-2047, checkpoint = 2047
    Dia 20 às 02:00 → offsets 2048-3156, checkpoint = 3156

PORQUÊ BATCH E NÃO STREAMING CONTÍNUO:
  Streaming a cada 60s = ~1440 commits Iceberg/dia = small files problem.
  Batch às 02h00 = 2-4 ficheiros grandes = Parquet eficiente para queries.
  O ciclo analítico é diário — latência de 1 dia é aceitável para vendas.

TABELAS PRODUZIDAS:
  iceberg.bronze.vendas_cdc  ← INSERT/UPDATE/DELETE de public.vendas
  iceberg.bronze.stock_cdc   ← INSERT/UPDATE/DELETE de public.stock
                                (movimentos de inventário em bruto;
                                 agregado em silver.stock_diario às 02h00)
  iceberg.bronze.clientes_cdc ← INSERT/UPDATE/DELETE de public.clientes
                                (base para dim_cliente e Customer 360)
  iceberg.bronze.produtos_cdc ← INSERT/UPDATE/DELETE de public.produtos
                                (catalogo operacional de produtos)
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, date_add, date_format, from_json, from_unixtime,
    lit, trim, when,
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType, BooleanType
)

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark

KAFKA_BROKER   = os.getenv("KAFKA_BROKER",   "kafka:9092")
CDC_INCLUDE_SNAPSHOT = (os.getenv("CDC_INCLUDE_SNAPSHOT") or "false").lower() == "true"
CDC_STARTING_OFFSETS = os.getenv("CDC_STARTING_OFFSETS", "latest")

# ── Schemas CDC (após ExtractNewRecordState SMT do Debezium) ──────────────────
SCHEMA_CDC_VENDAS = StructType([
    StructField("transaction_id",  StringType(), True),
    StructField("data_venda",      StringType(), True),
    StructField("loja",            StringType(), True),
    StructField("produto_id",      StringType(), True),
    StructField("sku",             StringType(), True),
    StructField("cliente_id",      StringType(), True),
    StructField("quantidade",      LongType(),   True),
    StructField("preco_unitario",  DoubleType(), True),
    StructField("desconto_pct",    DoubleType(), True),
    StructField("total",           DoubleType(), True),
    StructField("metodo_pag",      StringType(), True),
    StructField("canal",           StringType(), True),
    StructField("criado_em",       StringType(), True),
    StructField("__op",            StringType(), True),
    StructField("__ts_ms",         LongType(),   True),
    StructField("__deleted",       StringType(), True),
])

SCHEMA_CDC_STOCK = StructType([
    StructField("id",             LongType(),   True),
    StructField("sku",            StringType(), True),
    StructField("loja",           StringType(), True),
    StructField("quantidade",     LongType(),   True),
    StructField("tipo_movimento", StringType(), True),
    StructField("referencia",     StringType(), True),
    StructField("timestamp_mov",  StringType(), True),
    StructField("__op",           StringType(), True),
    StructField("__ts_ms",        LongType(),   True),
    StructField("__deleted",      StringType(), True),
])

SCHEMA_CDC_CLIENTES = StructType([
    StructField("cliente_id", StringType(), True),
    StructField("nome",       StringType(), True),
    StructField("email",      StringType(), True),
    StructField("segmento",   StringType(), True),
    StructField("cidade",     StringType(), True),
    StructField("criado_em",  StringType(), True),
    StructField("__op",       StringType(), True),
    StructField("__ts_ms",    LongType(),   True),
    StructField("__deleted",  StringType(), True),
])

SCHEMA_CDC_PRODUTOS = StructType([
    StructField("produto_id",   StringType(), True),
    StructField("sku",          StringType(), True),
    StructField("nome",         StringType(), True),
    StructField("categoria",    StringType(), True),
    StructField("subcategoria", StringType(), True),
    StructField("marca",        StringType(), True),
    StructField("preco_base",   DoubleType(), True),
    StructField("stock_atual",  LongType(),   True),
    StructField("ativo",        BooleanType(), True),
    StructField("criado_em",    StringType(), True),
    StructField("atualizado_em",StringType(), True),
    StructField("__op",         StringType(), True),
    StructField("__ts_ms",      LongType(),   True),
    StructField("__deleted",    StringType(), True),
])

DDL_VENDAS_CDC = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.vendas_cdc (
        transaction_id STRING, data_venda STRING, loja STRING,
        produto_id STRING, sku STRING,
        cliente_id STRING, quantidade BIGINT, preco_unitario DOUBLE,
        desconto_pct DOUBLE, total DOUBLE, metodo_pag STRING, canal STRING,
        criado_em STRING, __op STRING, __ts_ms BIGINT, __deleted STRING,
        ingested_at TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (data_venda)
"""

DDL_STOCK_CDC = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.stock_cdc (
        id BIGINT, sku STRING, loja STRING, quantidade BIGINT,
        tipo_movimento STRING, referencia STRING, timestamp_mov STRING,
        __op STRING, __ts_ms BIGINT, __deleted STRING,
        ingested_at TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (truncate(10, timestamp_mov))
"""

DDL_CLIENTES_CDC = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.clientes_cdc (
        cliente_id STRING, nome STRING, email STRING, segmento STRING,
        cidade STRING, criado_em STRING, __op STRING, __ts_ms BIGINT,
        __deleted STRING, ingested_at TIMESTAMP
    ) USING iceberg
"""

DDL_PRODUTOS_CDC = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.produtos_cdc (
        produto_id STRING, sku STRING, nome STRING, categoria STRING,
        subcategoria STRING, marca STRING, preco_base DOUBLE,
        stock_atual BIGINT, ativo BOOLEAN, criado_em STRING, atualizado_em STRING,
        __op STRING, __ts_ms BIGINT, __deleted STRING, ingested_at TIMESTAMP
    ) USING iceberg
"""


def normalizar_debezium_date(nome_coluna: str):
    """Converte DATE Debezium: dias desde 1970 -> yyyy-MM-dd."""
    raw = trim(col(nome_coluna).cast("string"))
    return when(
        raw.rlike(r"^\d{1,6}$"),
        date_format(
            date_add(lit("1970-01-01").cast("date"), raw.cast("int")),
            "yyyy-MM-dd",
        ),
    ).otherwise(raw)


def normalizar_debezium_timestamp(nome_coluna: str):
    """Converte TIMESTAMP Debezium: epoch millis -> yyyy-MM-dd HH:mm:ss."""
    raw = trim(col(nome_coluna).cast("string"))
    return when(
        raw.rlike(r"^\d{11,}$"),
        from_unixtime((raw.cast("double") / 1000), "yyyy-MM-dd HH:mm:ss"),
    ).otherwise(raw)


def ingerir_topico(spark: SparkSession, topico: str, schema: StructType,
                   tabela_destino: str, checkpoint: str, ddl: str):
    """
    Lê um tópico Kafka com trigger(availableNow=True).

    availableNow=True:
      - Lê todos os offsets disponíveis desde o último checkpoint
      - Processa em micro-batches internamente
      - Faz commit dos offsets e TERMINA (comporta-se como batch)
      - Garante exactly-once via checkpointing no MinIO
    """
    print(f"[CDC Batch] A processar: {topico} → {tabela_destino}")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(ddl)
    if tabela_destino == "iceberg.bronze.vendas_cdc":
        try:
            spark.sql("ALTER TABLE iceberg.bronze.vendas_cdc ADD COLUMN produto_id STRING")
        except Exception:
            pass

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe",       topico)
        .option("startingOffsets", CDC_STARTING_OFFSETS)
        .option("failOnDataLoss",  "false")
        .load()
    )

    parsed_df = (
        raw_df
        .select(from_json(col("value").cast("string"), schema).alias("d"))
        .select("d.*")
        .withColumn("ingested_at", current_timestamp())
    )

    if tabela_destino == "iceberg.bronze.vendas_cdc":
        parsed_df = parsed_df.withColumn("data_venda", normalizar_debezium_date("data_venda"))
    elif tabela_destino == "iceberg.bronze.stock_cdc":
        parsed_df = parsed_df.withColumn("timestamp_mov", normalizar_debezium_timestamp("timestamp_mov"))

    if not CDC_INCLUDE_SNAPSHOT:
        parsed_df = parsed_df.filter((col("__op").isNull()) | (col("__op") != lit("r")))

    query = (
        parsed_df.writeStream
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(tabela_destino)
    )
    query.awaitTermination()
    print(f"[CDC Batch] {tabela_destino} actualizado.")


def main():
    spark = build_spark("UrbanEdge-CDC-Batch-Bronze")
    print("[CDC Batch] Ingestão CDC: Kafka → Bronze Iceberg")
    if CDC_INCLUDE_SNAPSHOT:
        print("[CDC Batch] Snapshot inicial Debezium incluído.")
    else:
        print("[CDC Batch] Snapshot inicial Debezium ignorado (__op='r') para evitar duplicação do bootstrap histórico.")
    print(f"[CDC Batch] startingOffsets={CDC_STARTING_OFFSETS}")

    ingerir_topico(
        spark,
        topico="cdc.public.vendas",
        schema=SCHEMA_CDC_VENDAS,
        tabela_destino="iceberg.bronze.vendas_cdc",
        checkpoint="s3a://lakehouse/checkpoints/cdc_vendas_batch",
        ddl=DDL_VENDAS_CDC,
    )
    ingerir_topico(
        spark,
        topico="cdc.public.stock",
        schema=SCHEMA_CDC_STOCK,
        tabela_destino="iceberg.bronze.stock_cdc",
        checkpoint="s3a://lakehouse/checkpoints/cdc_stock_batch",
        ddl=DDL_STOCK_CDC,
    )
    ingerir_topico(
        spark,
        topico="cdc.public.clientes",
        schema=SCHEMA_CDC_CLIENTES,
        tabela_destino="iceberg.bronze.clientes_cdc",
        checkpoint="s3a://lakehouse/checkpoints/cdc_clientes_batch",
        ddl=DDL_CLIENTES_CDC,
    )
    ingerir_topico(
        spark,
        topico="cdc.public.produtos",
        schema=SCHEMA_CDC_PRODUTOS,
        tabela_destino="iceberg.bronze.produtos_cdc",
        checkpoint="s3a://lakehouse/checkpoints/cdc_produtos_batch",
        ddl=DDL_PRODUTOS_CDC,
    )

    print("[CDC Batch] Concluído.")
    spark.stop()


if __name__ == "__main__":
    main()
