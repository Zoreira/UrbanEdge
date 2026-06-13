"""
lakehouse/ingestion/batch/resale_para_bronze.py
========================================================================
Simula o padrão real de ingestão de dados de APIs externas de resale
(StockX, GOAT, Grailed):

  FLUXO:
    1. gerar_snapshot()         → lista de dicts Python
    2. depositar_json_minio()   → escreve ficheiro JSON Lines no MinIO
                                  em s3://lakehouse/landing/resale/
                                  (simula o que uma API externa faria)
    3. ler_e_ingerir_bronze()   → Spark lê o JSON recém-depositado com schema,
                                  valida campos, escreve em Bronze Iceberg

  PORQUÊ JSON LINES E NÃO JSON ARRAY:
    JSON Lines (um objeto por linha) é o formato padrão de APIs de dados
    em volume — permite leitura incremental linha a linha sem carregar
    o ficheiro inteiro em memória. É o que plataformas como StockX usam
    nos seus data exports.

  PORQUÊ LANDING ZONE → BRONZE E NÃO DIRETO PARA BRONZE:
    A landing zone preserva os dados EXATAMENTE como vieram da fonte,
    sem qualquer transformação. Se houver um bug na ingestão, podes
    re-processar a partir do JSON original sem chamar a API de novo.
    É o padrão de "raw data preservation" de qualquer lakehouse sério.

  PORQUÊ SEMI-ESTRUTURADO:
    O JSON da landing zone não tem schema garantido — um campo pode
    estar ausente, ter tipo diferente, ou a API pode adicionar campos
    novos sem aviso. O Spark lê com schema explicito e o DDL Iceberg define
    o schema canonico da Bronze.

  APPEND VS MERGE:
    Bronze é raw/append-only. Evitamos MERGE nesta camada porque obriga o
    Spark a comparar contra toda a tabela histórica. A Silver deduplica por
    snapshot_id antes de agregar.
"""

import os
import sys
from datetime import datetime, timedelta, timezone

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, col
from pyspark.sql.types import (
    StructType, StructField, StringType, BooleanType,
    DoubleType, LongType, IntegerType,
)

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
sys.path.insert(0, "/app/sources/resale")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../..", "sources", "resale"))
from catalogo import PRODUTOS_RESALE
from produtor_resale import gerar_e_depositar_snapshot
from spark_config_helper import build_spark

DATA_PROCESSO = os.getenv("DATA_PROCESSO")

# Schema explícito para validação na ingestão Bronze
# Garante que campos em falta ou com tipo errado são detetados
SCHEMA_RESALE_JSON = StructType([
    StructField("snapshot_id",              StringType(),  True),
    StructField("snapshot_ts",              StringType(),  True),
    StructField("plataforma",               StringType(),  True),
    StructField("external_product_id",      StringType(),  True),
    StructField("sku",                      StringType(),  True),
    StructField("marca",                    StringType(),  True),
    StructField("categoria",                StringType(),  True),
    StructField("colorway",                 StringType(),  True),
    StructField("tamanho",                  StringType(),  True),
    StructField("condicao",                 StringType(),  True),
    StructField("pais_vendedor",            StringType(),  True),
    StructField("currency",                 StringType(),  True),
    StructField("autenticidade_verificada", BooleanType(), True),
    StructField("ask_price",                DoubleType(),  True),
    StructField("bid_price",                DoubleType(),  True),
    StructField("last_sale_price",          DoubleType(),  True),
    StructField("retail_price",             DoubleType(),  True),
    StructField("premium_pct",              DoubleType(),  True),
    StructField("num_asks",                 LongType(),    True),
    StructField("num_bids",                 LongType(),    True),
    StructField("num_vendas_30d",           LongType(),    True),
    StructField("deadline_ask_dias",        IntegerType(), True),
    StructField("volatilidade_30d",         DoubleType(),  True),
])

DDL_RESALE_PRICES = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.resale_prices (
        snapshot_id STRING, snapshot_ts STRING, plataforma STRING,
        external_product_id STRING, sku STRING, marca STRING, categoria STRING,
        colorway STRING, tamanho STRING, condicao STRING,
        pais_vendedor STRING, currency STRING, autenticidade_verificada BOOLEAN,
        ask_price DOUBLE, bid_price DOUBLE, last_sale_price DOUBLE,
        retail_price DOUBLE, premium_pct DOUBLE,
        num_asks BIGINT, num_bids BIGINT, num_vendas_30d BIGINT,
        deadline_ask_dias INT, volatilidade_30d DOUBLE,
        ingested_at TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (truncate(10, snapshot_ts))
"""


def ler_e_ingerir_bronze(spark: SparkSession, landing_path: str):
    """
    Lê o ficheiro JSON Lines recem-depositado na landing zone e ingere na Bronze.

    Schema explícito (não inferência) para:
      - Detetar campos em falta ou com tipo errado
      - Garantir consistência entre runs
      - Evitar que um campo novo da API quebre silenciosamente o pipeline

    Campos com valor NULL após o cast são registos com problema
    — ficam na Bronze para auditoria mas são filtrados na Silver.
    """
    print(f"[Resale Batch] A ler JSON Lines de: {landing_path}")

    df = (
        spark.read
        .schema(SCHEMA_RESALE_JSON)       # schema explícito — não inferência
        .option("multiLine", "false")      # JSON Lines: uma linha = um objeto
        .option("mode", "PERMISSIVE")      # linhas com erro ficam como NULL
        .json(landing_path)
        # Adiciona timestamp de ingestão
        .withColumn("ingested_at", current_timestamp())
    )

    # Cria namespace e tabela se não existirem
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_RESALE_PRICES)
    try:
        spark.sql("ALTER TABLE iceberg.bronze.resale_prices ADD COLUMN external_product_id STRING")
    except Exception:
        pass
    try:
        spark.sql("ALTER TABLE iceberg.bronze.resale_prices ADD COLUMN currency STRING")
    except Exception:
        pass

    df_novos = df
    if DATA_PROCESSO:
        data_inicio = DATA_PROCESSO
        data_fim = (datetime.strptime(DATA_PROCESSO, "%Y-%m-%d").date() + timedelta(days=1)).isoformat()
        existentes_dia = (
            spark.table("iceberg.bronze.resale_prices")
            .filter(col("snapshot_ts") >= data_inicio)
            .filter(col("snapshot_ts") < data_fim)
            .select("snapshot_id")
            .where(col("snapshot_id").isNotNull())
            .distinct()
        )
        df_novos = df.join(existentes_dia, "snapshot_id", "left_anti")

    df_novos = df_novos.persist(StorageLevel.MEMORY_AND_DISK)
    n = df_novos.count()
    print(f"[Resale Batch] {n} registos novos lidos da landing zone.")

    try:
        if n > 0:
            df_novos.writeTo("iceberg.bronze.resale_prices").append()
    finally:
        df_novos.unpersist()
    print(f"[Resale Batch] {n} linhas ingeridas em iceberg.bronze.resale_prices")


def main():
    print("[Resale Batch] Ingestão JSON landing zone → Bronze Iceberg")
    print(f"  SKUs monitorizados: {len(PRODUTOS_RESALE)}")

    # Passo 1: fonte simulada gera e deposita JSON na landing zone
    caminho = gerar_e_depositar_snapshot()

    # Passo 2: Spark lê JSON e ingere na Bronze com schema validado
    spark = build_spark("UrbanEdge-Resale-Batch-Bronze")
    ler_e_ingerir_bronze(spark, caminho)

    print("[Resale Batch] Concluído.")
    spark.stop()


if __name__ == "__main__":
    main()
