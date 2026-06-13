"""
lakehouse/processing/silver/bronze_para_silver_resale.py
=======================================================
Transforma iceberg.bronze.resale_prices → iceberg.silver.precos_revenda_diarios

Agrega múltiplos snapshots do mesmo dia por SKU+tamanho+plataforma:
  - avg_ask, avg_bid, avg_last_sale: médias de preço
  - avg_premium_pct: premium médio sobre o retail
  - max_premium_pct, min_premium_pct: amplitude de variação no dia
  - avg_volatilidade_30d: volatilidade histórica média
  - avg_num_asks, avg_num_bids: liquidez média
  - total_vendas_30d: volume de mercado
  - n_snapshots: quantos snapshots existem para este dia (útil para QA)

ESTRATÉGIA DE ESCRITA — overwritePartitions (particionado por price_date):
  FIX: a lógica anterior usava createOrReplace() que substituía a tabela
  INTEIRA em cada run, apagando dias anteriores.

  overwritePartitions substitui APENAS as partições (dias) presentes
  no DataFrame atual, mantendo todos os outros dias intactos.
  É a estratégia correta para snapshots periódicos sem chave de upsert.

  Pré-requisito: a tabela deve ser criada com PARTITIONED BY (price_date).
"""

import os
import sys
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    broadcast, col, avg, count, sum as spark_sum,
    max as spark_max, min as spark_min,
    to_date, current_timestamp, lit, coalesce, when,
)
sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark

TABELA_DESTINO = "iceberg.silver.precos_revenda_diarios"
DATA_PROCESSO = os.getenv("DATA_PROCESSO")
DIAS_HISTORICO = int(os.getenv("DIAS_HISTORICO") or "0")
REPARTICOES_ESCRITA = int(os.getenv("RESALE_WRITE_PARTITIONS") or "16")
BATCH_DIAS = int(os.getenv("RESALE_BATCH_DIAS") or "180")

DDL_PRECOS_RESALE = """
    CREATE TABLE IF NOT EXISTS iceberg.silver.precos_revenda_diarios (
        sku STRING, marca STRING, categoria STRING,
        tamanho STRING, plataforma STRING, moeda STRING, data_preco DATE,
        preco_pedido_medio DOUBLE, preco_oferta_medio DOUBLE, preco_ultima_venda_medio DOUBLE,
        preco_pedido_medio_eur DOUBLE, preco_oferta_medio_eur DOUBLE, preco_ultima_venda_medio_eur DOUBLE,
        taxa_cambio_para_eur DOUBLE,
        premium_medio_pct DOUBLE, premium_maximo_pct DOUBLE, premium_minimo_pct DOUBLE,
        volatilidade_media_30d DOUBLE, numero_medio_pedidos DOUBLE, numero_medio_ofertas DOUBLE,
        total_vendas_30d BIGINT, numero_snapshots BIGINT,
        processado_em TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (data_preco)
"""

def transformar(
    spark: SparkSession,
    data_inicio: str | None = None,
    data_fim: str | None = None,
) -> object:
    try:
        df = spark.table("iceberg.bronze.resale_prices")
    except Exception:
        print("[Silver Resale] iceberg.bronze.resale_prices não existe — a saltar.")
        return None

    if "currency" not in df.columns:
        df = df.withColumn("currency", lit("EUR"))
    if "external_product_id" not in df.columns:
        df = df.withColumn("external_product_id", lit(None).cast("string"))

    if data_inicio and data_fim:
        # Bronze particionada por snapshot_ts truncado a yyyy-MM-dd.
        # Este filtro permite pruning antes de casts, joins e agregações.
        df = df.filter(col("snapshot_ts").substr(1, 10).between(data_inicio, data_fim))

    df = (
        df
        .withColumn("price_date", to_date(col("snapshot_ts")))
        .withColumn("currency", coalesce(col("currency"), lit("EUR")))
    )
    if "snapshot_id" in df.columns and DIAS_HISTORICO <= 1:
        df = df.dropDuplicates(["snapshot_id"])
    if data_inicio and data_fim:
        df = df.filter(col("price_date").between(lit(data_inicio), lit(data_fim)))
    elif DATA_PROCESSO and DIAS_HISTORICO <= 1 and spark.catalog.tableExists(TABELA_DESTINO):
        df = df.filter(col("price_date") == lit(DATA_PROCESSO))

    try:
        mapa = (
            spark.table("iceberg.reference.mapa_ids_produto")
            .filter(col("source_system") == lit("resale_api"))
            .filter(col("source_field") == lit("external_product_id"))
            .select(
                col("source_value").alias("_external_product_id"),
                col("sku_canonico").alias("_sku_canonico")
            )
        )
        df = (
            df.join(broadcast(mapa), df.external_product_id == mapa._external_product_id, "left")
            .drop("_external_product_id")
        )
    except Exception:
        print("[Silver Resale] reference.mapa_ids_produto não existe — fallback para sku legado se existir.")
        df = df.withColumn("_sku_canonico", col("sku") if "sku" in df.columns else lit(None))

    try:
        fx = (
            spark.table("iceberg.silver.taxas_cambio")
            .filter(col("moeda_destino") == lit("EUR"))
            .select(
                col("data_taxa").alias("fx_date"),
                col("moeda_base").alias("fx_base_currency"),
                col("taxa").alias("fx_rate")
            )
        )
        df = (
            df.join(
                broadcast(fx),
                (df.price_date == fx.fx_date) & (df.currency == fx.fx_base_currency),
                "left"
            )
            .drop("fx_date", "fx_base_currency")
        )
    except Exception:
        df = df.withColumn("fx_rate", lit(None).cast("double"))

    df = (
        df
        .withColumn(
            "taxa_cambio_para_eur",
            when(col("currency") == lit("EUR"), lit(1.0)).otherwise(col("fx_rate"))
        )
        .withColumn("ask_price_eur", col("ask_price") * col("taxa_cambio_para_eur"))
        .withColumn("bid_price_eur", col("bid_price") * col("taxa_cambio_para_eur"))
        .withColumn("last_sale_price_eur", col("last_sale_price") * col("taxa_cambio_para_eur"))
    )

    return (
        df
        .withColumn("sku", coalesce(col("_sku_canonico"), col("external_product_id")))
        .groupBy("sku", "marca", "categoria", "tamanho", "plataforma", "currency", "price_date")
        .agg(
            avg("ask_price").alias("preco_pedido_medio"),
            avg("bid_price").alias("preco_oferta_medio"),
            avg("last_sale_price").alias("preco_ultima_venda_medio"),
            avg("ask_price_eur").alias("preco_pedido_medio_eur"),
            avg("bid_price_eur").alias("preco_oferta_medio_eur"),
            avg("last_sale_price_eur").alias("preco_ultima_venda_medio_eur"),
            avg("taxa_cambio_para_eur").alias("taxa_cambio_para_eur"),
            avg("premium_pct").alias("premium_medio_pct"),
            spark_max("premium_pct").alias("premium_maximo_pct"),
            spark_min("premium_pct").alias("premium_minimo_pct"),
            avg("volatilidade_30d").alias("volatilidade_media_30d"),
            avg("num_asks").alias("numero_medio_pedidos"),
            avg("num_bids").alias("numero_medio_ofertas"),
            spark_sum("num_vendas_30d").alias("total_vendas_30d"),
            count(lit(1)).alias("numero_snapshots"),
        )
        .withColumnRenamed("currency", "moeda")
        .withColumnRenamed("price_date", "data_preco")
        .withColumn("processado_em", current_timestamp())
    )


def iter_blocos_historico():
    if not DATA_PROCESSO or DIAS_HISTORICO <= 1:
        yield None, None
        return

    data_fim = datetime.strptime(DATA_PROCESSO, "%Y-%m-%d").date()
    data_inicio = data_fim - timedelta(days=DIAS_HISTORICO - 1)
    atual = data_inicio
    while atual <= data_fim:
        bloco_fim = min(atual + timedelta(days=BATCH_DIAS - 1), data_fim)
        yield atual.isoformat(), bloco_fim.isoformat()
        atual = bloco_fim + timedelta(days=1)


def main():
    spark = build_spark("UrbanEdge-Bronze-Silver-Resale")
    print("[Bronze→Silver Resale] A agregar preços de resale...")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")

    # Cria tabela com particionamento por data_preco se não existir
    spark.sql(DDL_PRECOS_RESALE)
    for ddl in [
        "ALTER TABLE iceberg.silver.precos_revenda_diarios ADD COLUMN moeda STRING",
        "ALTER TABLE iceberg.silver.precos_revenda_diarios ADD COLUMN preco_pedido_medio_eur DOUBLE",
        "ALTER TABLE iceberg.silver.precos_revenda_diarios ADD COLUMN preco_oferta_medio_eur DOUBLE",
        "ALTER TABLE iceberg.silver.precos_revenda_diarios ADD COLUMN preco_ultima_venda_medio_eur DOUBLE",
        "ALTER TABLE iceberg.silver.precos_revenda_diarios ADD COLUMN taxa_cambio_para_eur DOUBLE",
    ]:
        try:
            spark.sql(ddl)
        except Exception:
            pass

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    for data_inicio, data_fim in iter_blocos_historico():
        if data_inicio and data_fim:
            print(f"[Bronze→Silver Resale] Bloco {data_inicio}..{data_fim}")

        df = transformar(spark, data_inicio, data_fim)
        if df is None:
            continue

        # overwritePartitions substitui apenas os dias presentes no bloco.
        # Em bootstrap histórico, escrever em blocos evita fanout/parquet buffers
        # demasiado grandes para o worker local.
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        (
            df
            .repartition(REPARTICOES_ESCRITA, col("data_preco"))
            .sortWithinPartitions("data_preco", "sku", "tamanho", "plataforma")
            .writeTo(TABELA_DESTINO)
            .overwritePartitions()
        )

    print(f"[Bronze→Silver Resale] {TABELA_DESTINO} atualizada.")

    print("[Bronze→Silver Resale] Concluído.")
    spark.stop()


if __name__ == "__main__":
    main()
