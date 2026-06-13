"""
Normaliza iceberg.bronze.produtos_cdc para iceberg.silver.produtos_normalizados.

Esta tabela representa o catalogo operacional vindo do OLTP. Mesmo que a Gold
continue a usar o catalogo estatico do projeto para enriquecer dimensoes, esta
Silver torna visivel a captura CDC da tabela de produtos.
"""

import os
import sys

from pyspark.sql.functions import col, current_timestamp, row_number, when
from pyspark.sql.window import Window

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark

TABELA_DESTINO = "iceberg.silver.produtos_normalizados"

DDL_PRODUTOS_NORM = """
    CREATE TABLE IF NOT EXISTS iceberg.silver.produtos_normalizados (
        produto_id STRING,
        sku STRING,
        nome STRING,
        categoria STRING,
        subcategoria STRING,
        marca STRING,
        preco_base DOUBLE,
        stock_atual BIGINT,
        ativo BOOLEAN,
        atualizado_em STRING,
        processado_em TIMESTAMP
    ) USING iceberg
"""


def main():
    spark = build_spark("UrbanEdge-Bronze-Silver-Produtos")
    print("[Bronze->Silver Produtos] A normalizar catalogo de produtos...")

    try:
        bronze = spark.table("iceberg.bronze.produtos_cdc")
    except Exception:
        print("[Bronze->Silver Produtos] bronze.produtos_cdc nao existe; a saltar.")
        spark.stop()
        return

    if "ingerido_em" not in bronze.columns and "ingested_at" in bronze.columns:
        bronze = bronze.withColumnRenamed("ingested_at", "ingerido_em")

    w = Window.partitionBy("sku").orderBy(col("__ts_ms").desc_nulls_last(), col("ingerido_em").desc())
    df = (
        bronze
        .filter(col("sku").isNotNull())
        .withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .filter((col("__deleted").isNull()) | (col("__deleted") != "true"))
        .select(
            col("produto_id").cast("string"),
            col("sku").cast("string"),
            col("nome").cast("string"),
            col("categoria").cast("string"),
            col("subcategoria").cast("string"),
            col("marca").cast("string"),
            col("preco_base").cast("double"),
            col("stock_atual").cast("bigint"),
            when(col("ativo").cast("string").isin("true", "t", "1"), True).otherwise(False).alias("ativo"),
            col("atualizado_em").cast("string"),
            current_timestamp().alias("processado_em"),
        )
    )

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    spark.sql(DDL_PRODUTOS_NORM)
    df.writeTo(TABELA_DESTINO).createOrReplace()
    print(f"[Bronze->Silver Produtos] {TABELA_DESTINO} criada com {df.count()} linhas.")
    spark.stop()


if __name__ == "__main__":
    main()
