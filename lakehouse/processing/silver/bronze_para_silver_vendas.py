"""
lakehouse/processing/silver/bronze_para_silver_vendas.py
=======================================================
Transforma iceberg.bronze.vendas_cdc → iceberg.silver.vendas_normalizadas

Operações:
  - Filtra INSERTs, UPDATEs e snapshots iniciais (__op = 'c', 'u' ou 'r')
  - Exclui deletes (__deleted = 'true')
  - Normaliza strings (trim, lower loja, upper SKU)
  - Cast de tipos (data_venda como DATE)
  - Filtra valor_total > 0 e sku NOT NULL
  - Deduplicação por id_transacao
  - MERGE INTO para upsert idempotente (re-execução segura)

MERGE vs overwrite:
  MERGE garante que re-executar o mesmo dia não duplica dados.
  Também processa UPDATEs do CDC: se uma venda foi corrigida
  no OLTP, o MERGE atualiza a linha na Silver.

NOTA SOBRE O FILTRO DE DATA:
  Filtramos apenas pelo DATA_PROCESSO (o dia corrente do pipeline).
  O snapshot inicial ('r') e processado apenas quando a tabela Silver ainda nao
  existe. Em runs seguintes, updates/inserts diarios entram por data de venda
  ou data do evento CDC.
  O MERGE garante idempotência caso haja re-runs do mesmo dia.
"""

import os
import sys
from datetime import date, datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    broadcast, coalesce, col, current_timestamp, date_add, from_unixtime, lit, lower,
    row_number, to_date, trim, upper, when,
)
from pyspark.sql.window import Window
sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark

DATA_PROCESSO  = os.getenv("DATA_PROCESSO", date.today().isoformat())
DIAS_HISTORICO = int(os.getenv("DIAS_HISTORICO") or "0")
VENDAS_BATCH_DIAS = int(os.getenv("VENDAS_BATCH_DIAS") or "180")

TABELA_DESTINO = "iceberg.silver.vendas_normalizadas"
CHAVE_MERGE    = "id_transacao"


def transformar(
    spark: SparkSession,
    data_inicio: str | None = None,
    data_fim: str | None = None,
    processar_snapshot_inicial: bool | None = None,
) -> object:
    try:
        df = spark.table("iceberg.bronze.vendas_cdc")
    except Exception:
        print("[Silver Vendas] iceberg.bronze.vendas_cdc não existe — a saltar.")
        return None

    # Compatibilidade com execuções antigas: a Bronze OLTP passou a usar nomes
    # PT-PT, mas projetos já corridos podem ainda ter os nomes originais.
    if "id_transacao" not in df.columns and "transaction_id" in df.columns:
        df = df.withColumnRenamed("transaction_id", "id_transacao")
    if "valor_total" not in df.columns and "total" in df.columns:
        df = df.withColumnRenamed("total", "valor_total")
    if "metodo_pagamento" not in df.columns and "metodo_pag" in df.columns:
        df = df.withColumnRenamed("metodo_pag", "metodo_pagamento")
    if "ingerido_em" not in df.columns and "ingested_at" in df.columns:
        df = df.withColumnRenamed("ingested_at", "ingerido_em")

    data_venda_norm = trim(col("data_venda").cast("string"))
    data_venda_parseada = when(
        data_venda_norm.rlike(r"^\d+$"),
        date_add(lit("1970-01-01").cast("date"), data_venda_norm.cast("int")),
    ).otherwise(to_date(data_venda_norm))

    if data_inicio and data_fim:
        # Compatível com histórico ISO e CDC Debezium (DATE como dias desde 1970).
        df = df.filter(
            col("data_venda").cast("string").between(data_inicio, data_fim)
            | data_venda_parseada.between(lit(data_inicio).cast("date"), lit(data_fim).cast("date"))
        )

    try:
        mapa = (
            spark.table("iceberg.reference.mapa_ids_produto")
            .filter(col("source_system") == lit("erp_lojas"))
            .filter(col("source_field") == lit("produto_id"))
            .select(
                col("source_value").alias("_produto_id"),
                col("sku_canonico").alias("_sku_canonico")
            )
        )
    except Exception:
        print("[Silver Vendas] reference.mapa_ids_produto não existe — fallback para sku legado.")
        mapa = None

    if "produto_id" not in df.columns:
        df = df.withColumn("produto_id", lit(None).cast("string"))

    if mapa is not None:
        df = df.join(broadcast(mapa), df.produto_id == mapa._produto_id, "left").drop("_produto_id")
    else:
        df = df.withColumn("_sku_canonico", lit(None).cast("string"))

    if processar_snapshot_inicial is None:
        processar_snapshot_inicial = not spark.catalog.tableExists(TABELA_DESTINO)
    w_latest = Window.partitionBy("id_transacao").orderBy(
        col("__ts_ms").desc_nulls_last(),
        col("ingerido_em").desc_nulls_last(),
    )
    filtro_snapshot = (col("__op") == "r") & lit(processar_snapshot_inicial)
    if data_inicio and data_fim:
        filtro_processamento = (
            filtro_snapshot
            & col("data_venda").between(lit(data_inicio).cast("date"), lit(data_fim).cast("date"))
        )
    else:
        filtro_processamento = (
            (col("data_venda") == lit(DATA_PROCESSO)) |
            (col("_cdc_event_date") == lit(DATA_PROCESSO)) |
            filtro_snapshot
        )

    return (
        df
        # INSERTs e UPDATEs são eventos válidos; o MERGE aplica correções do OLTP.
        # DELETEs continuam fora da fact de vendas analítica.
        # O snapshot inicial ('r') completo so entra quando a Silver ainda nao
        # existe. Depois disso, reprocessar todos os 'r' seria caro e inutil.
        .filter(col("__op").isin("c", "u", "r"))
        .filter((col("__deleted") != "true") | col("__deleted").isNull())
        .withColumn("_data_venda_norm", data_venda_norm)
        .withColumn(
            "data_venda",
            when(
                col("_data_venda_norm").rlike(r"^\d+$"),
                date_add(lit("1970-01-01").cast("date"), col("_data_venda_norm").cast("int")),
            ).otherwise(to_date(col("_data_venda_norm")))
        )
        .withColumn("_cdc_event_date", to_date(from_unixtime((col("__ts_ms") / 1000).cast("double"))))
        # FIX: filtra datas corrompidas pelo bug Arrow (ano 20000+)
        .filter(col("data_venda").isNotNull())
        .filter(col("data_venda").between(lit("2020-01-01").cast("date"), lit("2030-12-31").cast("date")))
        # FIX: inclui __op=='r' (snapshots iniciais) mas APENAS com data válida.
        # Evita que snapshots sem data válida passem para a Silver.
        .filter(filtro_processamento)
        .withColumn("loja",     trim(lower(col("loja"))))
        .withColumn("produto_id_origem", trim(col("produto_id")))
        .withColumn("sku",      trim(upper(coalesce(col("_sku_canonico"), col("sku")))))
        .withColumn("fonte",    lit("cdc_oltp"))
        .filter(col("valor_total") > 0)
        .filter(col("sku").isNotNull())
        .withColumn("_rn", row_number().over(w_latest))
        .filter(col("_rn") == 1)
        .drop("_rn")
        .withColumn("processado_em", current_timestamp())
        .select("id_transacao","data_venda","loja","produto_id_origem","sku","quantidade",
                "preco_unitario","desconto_pct","valor_total","metodo_pagamento",
                "cliente_id","canal","fonte","processado_em")
    )


def escrever_append_historico(spark: SparkSession, df: DataFrame):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    if not spark.catalog.tableExists(TABELA_DESTINO):
        df.writeTo(TABELA_DESTINO).using("iceberg").partitionedBy("data_venda").create()
        print("[Silver Vendas] Tabela criada por blocos históricos.")
    else:
        df.writeTo(TABELA_DESTINO).append()
        print("[Silver Vendas] Bloco histórico acrescentado.")


def escrever_merge(spark: SparkSession, df: DataFrame):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")

    if not spark.catalog.tableExists(TABELA_DESTINO):
        df.writeTo(TABELA_DESTINO).using("iceberg").partitionedBy("data_venda").create()
        print(f"[Silver Vendas] Tabela criada com {df.count()} linhas.")
        return

    try:
        spark.sql(f"ALTER TABLE {TABELA_DESTINO} ADD COLUMN produto_id_origem STRING")
    except Exception:
        pass

    df.createOrReplaceTempView("_novos")
    cols   = df.columns
    update = ", ".join([f"t.{c} = s.{c}" for c in cols if c != CHAVE_MERGE])
    ins_c  = ", ".join(cols)
    ins_v  = ", ".join([f"s.{c}" for c in cols])

    spark.sql(f"""
        MERGE INTO {TABELA_DESTINO} t
        USING _novos s ON t.{CHAVE_MERGE} = s.{CHAVE_MERGE}
        WHEN MATCHED THEN UPDATE SET {update}
        WHEN NOT MATCHED THEN INSERT ({ins_c}) VALUES ({ins_v})
    """)
    print(f"[Silver Vendas] MERGE concluído em {TABELA_DESTINO}.")


def iter_blocos_historico():
    if not DATA_PROCESSO or DIAS_HISTORICO <= 1:
        yield None, None
        return

    data_fim = datetime.strptime(DATA_PROCESSO, "%Y-%m-%d").date()
    data_inicio = data_fim - timedelta(days=DIAS_HISTORICO - 1)
    atual = data_inicio
    while atual <= data_fim:
        bloco_fim = min(atual + timedelta(days=VENDAS_BATCH_DIAS - 1), data_fim)
        yield atual.isoformat(), bloco_fim.isoformat()
        atual = bloco_fim + timedelta(days=1)


def main():
    spark = build_spark("UrbanEdge-Bronze-Silver-Vendas")
    print(f"[Bronze→Silver Vendas] Data: {DATA_PROCESSO}")

    primeira_carga_historica = (
        DIAS_HISTORICO > 1
        and not spark.catalog.tableExists(TABELA_DESTINO)
    )

    if primeira_carga_historica:
        for data_inicio, data_fim in iter_blocos_historico():
            print(f"[Bronze→Silver Vendas] Bloco {data_inicio}..{data_fim}")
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

    print("[Bronze→Silver Vendas] Concluído.")
    spark.stop()


if __name__ == "__main__":
    main()
