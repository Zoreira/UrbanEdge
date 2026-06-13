"""
lakehouse/processing/silver/bronze_para_silver_stock.py
======================================================
Transforma iceberg.bronze.stock_cdc → iceberg.silver.stock_diario

PORQUÊ STOCK NA SILVER:
  O stock_cdc contém movimentos em bruto (entradas, saídas, devoluções)
  — um evento por linha, positivos e negativos misturados.
  Para dashboards e ML o que interessa é o STOCK LÍQUIDO DE FECHO DO DIA
  por SKU+loja: quantas unidades ficaram em stock no final do dia.

  Com isto conseguimos:
    - Dashboards: "quais os SKUs com stock crítico (<10 unidades)?"
    - ML: cruzar stock_diario com fact_tendencias_produto para detetar
          risco de stockout (procura crescente + stock a diminuir)
    - Alertas: SKU com taxa_crescimento_7d > 20% e stock < 15 unidades

LÓGICA DE CÁLCULO:
  Para cada SKU+loja+dia:
    stock_fechamento = SUM(quantidade)   ← entradas positivas, saídas negativas
    entradas         = SUM(quantidade) WHERE tipo_movimento = 'entrada'
    saidas           = ABS(SUM(quantidade)) WHERE tipo_movimento = 'saida'
    devolucoes       = SUM(quantidade) WHERE tipo_movimento = 'devolucao'
    n_movimentos     = COUNT(*)

  Notas sobre sinais:
    - stock.quantidade é positivo para entradas e devoluções
    - stock.quantidade é negativo para saídas (gerador insere -qty)
    - O SUM direto já dá o delta correto do dia

ESTRATÉGIA DE ESCRITA:
  MERGE INTO por (sku, loja, data_stock):
    - Idempotente: re-executar o mesmo dia não duplica
    - Suporta re-processamento histórico sem apagar outros dias
    - Correto porque stock_date é uma chave natural (1 linha por SKU+loja+dia)
    - Snapshots CDC iniciais ('r') entram por completo apenas quando a Silver
      ainda nao existe; depois disso so entra o dia de processo.
"""

import os
import sys
from datetime import date, datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, sum as spark_sum, count, abs as spark_abs,
    from_unixtime, to_date, current_timestamp, lit, row_number, when,
    trim, lower, upper,
)
from pyspark.sql.window import Window
sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark

DATA_PROCESSO  = os.getenv("DATA_PROCESSO", date.today().isoformat())
DIAS_HISTORICO = int(os.getenv("DIAS_HISTORICO") or "0")
STOCK_BATCH_DIAS = int(os.getenv("STOCK_BATCH_DIAS") or "180")

TABELA_DESTINO = "iceberg.silver.stock_diario"
CHAVE_MERGE    = ["sku", "loja", "data_stock"]


def transformar(
    spark: SparkSession,
    data_inicio: str | None = None,
    data_fim: str | None = None,
    processar_snapshot_inicial: bool | None = None,
) -> object:
    try:
        df = spark.table("iceberg.bronze.stock_cdc")
    except Exception:
        print("[Silver Stock] iceberg.bronze.stock_cdc não existe — a saltar.")
        return None

    if "ingerido_em" not in df.columns and "ingested_at" in df.columns:
        df = df.withColumnRenamed("ingested_at", "ingerido_em")

    timestamp_norm = trim(col("timestamp_mov").cast("string"))
    data_stock_parseada = when(
        timestamp_norm.rlike(r"^\d{11,}$"),
        to_date(from_unixtime((timestamp_norm.cast("double") / 1000))),
    ).otherwise(to_date(timestamp_norm))

    if data_inicio and data_fim:
        # Compatível com histórico ISO e CDC Debezium (TIMESTAMP como epoch millis).
        df = df.filter(
            col("timestamp_mov").substr(1, 10).between(data_inicio, data_fim)
            | data_stock_parseada.between(lit(data_inicio).cast("date"), lit(data_fim).cast("date"))
        )

    if processar_snapshot_inicial is None:
        processar_snapshot_inicial = not spark.catalog.tableExists(TABELA_DESTINO)
    filtro_snapshot = (col("__op") == "r") & lit(processar_snapshot_inicial)
    if data_inicio and data_fim:
        filtro_processamento = (
            filtro_snapshot
            & col("data_stock").between(lit(data_inicio).cast("date"), lit(data_fim).cast("date"))
        )
    else:
        filtro_processamento = (
            (col("data_stock") == lit(DATA_PROCESSO))
            | (filtro_snapshot & col("data_stock").isNotNull())
        )

    base = (
        df
        # Exclui deletes lógicos do CDC (não são movimentos de stock reais)
        .filter((col("__deleted") != "true") | col("__deleted").isNull())
        .withColumn("data_stock", data_stock_parseada)
        # FIX: filtra datas corrompidas pelo bug Arrow (ano 20000+)
        .filter(col("data_stock").isNotNull())
        .filter(col("data_stock").between(lit("2020-01-01").cast("date"), lit("2030-12-31").cast("date")))
        # FIX: filtra apenas o dia de processo OU snapshots iniciais COM data válida.
        # A lógica anterior incluía __op=='r' sem verificar a data, causando
        # stock_date=null em registos onde timestamp_mov era inválido.
        .filter(filtro_processamento)
    )

    # No bootstrap histórico os movimentos são gerados com id único.
    # A deduplicação por row_number fica reservada ao CDC incremental, onde
    # podem existir updates/deletes do mesmo id. Isto evita um window/sort
    # grande e contorna um crash nativo observado no JVM com WholeStage codegen.
    if not processar_snapshot_inicial:
        w_latest = Window.partitionBy("id").orderBy(
            col("__ts_ms").desc_nulls_last(),
            col("ingerido_em").desc_nulls_last(),
        )
        base = (
            base
            .withColumn("_rn", row_number().over(w_latest))
            .filter(col("_rn") == 1)
            .drop("_rn")
        )

    return (
        base
        # Agrega por SKU + loja + dia
        .withColumn("loja", trim(lower(col("loja"))))
        .withColumn("sku", trim(upper(col("sku"))))
        .groupBy("sku", "loja", "data_stock")
        .agg(
            # Delta líquido do dia: entradas positivas, saídas negativas
            spark_sum("quantidade").alias("delta_stock_dia"),
            # Entradas: movimentos positivos (entradas + devoluções)
            spark_sum(
                when(col("quantidade") > 0, col("quantidade")).otherwise(0)
            ).alias("total_entradas"),
            # Saídas: valor absoluto dos movimentos negativos
            spark_sum(
                when(col("quantidade") < 0, spark_abs(col("quantidade"))).otherwise(0)
            ).alias("total_saidas"),
            # Devoluções separadas para análise de qualidade
            spark_sum(
                when(col("tipo_movimento") == "devolucao", col("quantidade")).otherwise(0)
            ).alias("total_devolucoes"),
            count(lit(1)).alias("numero_movimentos"),
        )
        .withColumn("processado_em", current_timestamp())
    )


def escrever_append_historico(spark: SparkSession, df: DataFrame):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    if not spark.catalog.tableExists(TABELA_DESTINO):
        df.writeTo(TABELA_DESTINO).using("iceberg").partitionedBy("data_stock").create()
        print("[Silver Stock] Tabela criada por blocos históricos.")
    else:
        df.writeTo(TABELA_DESTINO).append()
        print("[Silver Stock] Bloco histórico acrescentado.")


def escrever_merge(spark: SparkSession, df: DataFrame):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")

    if not spark.catalog.tableExists(TABELA_DESTINO):
        df.writeTo(TABELA_DESTINO).using("iceberg").partitionedBy("data_stock").create()
        print(f"[Silver Stock] Tabela criada com {df.count()} linhas.")
        return

    df.createOrReplaceTempView("_novos_stock")

    spark.sql(f"""
        MERGE INTO {TABELA_DESTINO} t
        USING _novos_stock s
        ON t.sku = s.sku AND t.loja = s.loja AND t.data_stock = s.data_stock
        WHEN MATCHED THEN UPDATE SET
            t.delta_stock_dia  = s.delta_stock_dia,
            t.total_entradas   = s.total_entradas,
            t.total_saidas     = s.total_saidas,
            t.total_devolucoes = s.total_devolucoes,
            t.numero_movimentos = s.numero_movimentos,
            t.processado_em     = s.processado_em
        WHEN NOT MATCHED THEN INSERT (
            sku, loja, data_stock,
            delta_stock_dia, total_entradas, total_saidas,
            total_devolucoes, numero_movimentos, processado_em
        ) VALUES (
            s.sku, s.loja, s.data_stock,
            s.delta_stock_dia, s.total_entradas, s.total_saidas,
            s.total_devolucoes, s.numero_movimentos, s.processado_em
        )
    """)
    print(f"[Silver Stock] MERGE concluído em {TABELA_DESTINO}.")


def iter_blocos_historico():
    if not DATA_PROCESSO or DIAS_HISTORICO <= 1:
        yield None, None
        return

    data_fim = datetime.strptime(DATA_PROCESSO, "%Y-%m-%d").date()
    data_inicio = data_fim - timedelta(days=DIAS_HISTORICO - 1)
    atual = data_inicio
    while atual <= data_fim:
        bloco_fim = min(atual + timedelta(days=STOCK_BATCH_DIAS - 1), data_fim)
        yield atual.isoformat(), bloco_fim.isoformat()
        atual = bloco_fim + timedelta(days=1)


def main():
    spark = build_spark("UrbanEdge-Bronze-Silver-Stock")
    print(f"[Bronze→Silver Stock] Data: {DATA_PROCESSO}")

    primeira_carga_historica = (
        DIAS_HISTORICO > 1
        and not spark.catalog.tableExists(TABELA_DESTINO)
    )

    if primeira_carga_historica:
        for data_inicio, data_fim in iter_blocos_historico():
            print(f"[Bronze→Silver Stock] Bloco {data_inicio}..{data_fim}")
            df = transformar(
                spark,
                data_inicio=data_inicio,
                data_fim=data_fim,
                processar_snapshot_inicial=True,
            )
            if df is not None:
                escrever_append_historico(spark, df)
    else:
        df = transformar(spark)
        if df is not None:
            escrever_merge(spark, df)

    print("[Bronze→Silver Stock] Concluído.")
    spark.stop()


if __name__ == "__main__":
    main()
