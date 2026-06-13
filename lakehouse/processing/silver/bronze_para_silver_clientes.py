"""
lakehouse/processing/silver/bronze_para_silver_clientes.py
==========================================================
Transforma iceberg.bronze.clientes_cdc -> iceberg.silver.clientes_normalizados.

A Bronze guarda todos os eventos CDC. A Silver mantém a último estado conhecido
de cada cliente, com email em hash e flag active para deletes lógicos.
"""

import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lower,
    row_number,
    sha2,
    to_timestamp,
    trim,
    when,
)
from pyspark.sql.window import Window

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark

TABELA_DESTINO = "iceberg.silver.clientes_normalizados"
CHAVE_MERGE = "cliente_id"


def transformar(spark: SparkSession):
    try:
        df = spark.table("iceberg.bronze.clientes_cdc")
    except Exception:
        print("[Silver Clientes] iceberg.bronze.clientes_cdc não existe — a saltar.")
        return None

    if "ingerido_em" not in df.columns and "ingested_at" in df.columns:
        df = df.withColumnRenamed("ingested_at", "ingerido_em")

    w = Window.partitionBy("cliente_id").orderBy(
        col("__ts_ms").desc_nulls_last(),
        col("ingerido_em").desc_nulls_last(),
    )

    return (
        df
        .filter(col("cliente_id").isNotNull())
        .withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .drop("_rn")
        .withColumn("cliente_id", trim(col("cliente_id")))
        .withColumn("nome", trim(col("nome")))
        .withColumn("email_hash", sha2(lower(trim(col("email"))), 256))
        .withColumn("segmento", trim(lower(col("segmento"))))
        .withColumn("cidade", trim(col("cidade")))
        .withColumn("criado_em_ts", to_timestamp(col("criado_em")))
        .withColumn("ativo", when(col("__deleted") == "true", False).otherwise(True))
        .withColumn("cdc_operacao", col("__op"))
        .withColumn("cdc_ts_ms", col("__ts_ms"))
        .withColumn("processado_em", current_timestamp())
        .select(
            "cliente_id",
            "nome",
            "email_hash",
            "segmento",
            "cidade",
            "criado_em_ts",
            "ativo",
            "cdc_operacao",
            "cdc_ts_ms",
            "processado_em",
        )
    )


def escrever_merge(spark: SparkSession, df: DataFrame):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")

    if not spark.catalog.tableExists(TABELA_DESTINO):
        df.writeTo(TABELA_DESTINO).using("iceberg").create()
        print(f"[Silver Clientes] Tabela criada com {df.count()} linhas.")
        return

    df.createOrReplaceTempView("_clientes_novos")
    cols = df.columns
    update = ", ".join([f"t.{c} = s.{c}" for c in cols if c != CHAVE_MERGE])
    insert_cols = ", ".join(cols)
    insert_vals = ", ".join([f"s.{c}" for c in cols])

    spark.sql(f"""
        MERGE INTO {TABELA_DESTINO} t
        USING _clientes_novos s ON t.{CHAVE_MERGE} = s.{CHAVE_MERGE}
        WHEN MATCHED THEN UPDATE SET {update}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """)
    print(f"[Silver Clientes] MERGE concluído em {TABELA_DESTINO}.")


def main():
    spark = build_spark("UrbanEdge-Bronze-Silver-Clientes")
    print("[Bronze->Silver Clientes] A normalizar clientes CDC...")

    df = transformar(spark)
    if df is not None:
        escrever_merge(spark, df)

    print("[Bronze->Silver Clientes] Concluído.")
    spark.stop()


if __name__ == "__main__":
    main()
