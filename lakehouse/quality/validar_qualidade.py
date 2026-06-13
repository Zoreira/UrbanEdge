"""
lakehouse/quality/validar_qualidade.py
================================================================================
Controlos de qualidade UrbanEdge — Bronze | Silver | Gold

  T_QA_Bronze  → após ingestão, antes da Silver
  T_QA_Silver  → após toda a Silver, antes da Gold
  T_QA_Gold    → após Gold+ML, antes de notificar BI

DESIGN:
  - scope=incremental (default): filtra para o dia de processo — leve e rápido.
    Usado em execuções diárias e no bootstrap de qualquer volume.
  - scope=full: lê as tabelas completas. Usar manualmente com
    `python ops/urbanedge.py qa --scope full` depois do bootstrap,
    nunca dentro do pipeline automático de bootstrap.

  - Profiling leve: um único agg() por tabela — conta nulos e faz
    min/max nos campos temporais. Sem persist(), sem groupBy de duplicados
    em scope=full. O custo é O(1 scan) por tabela.

  - duplicate_count() só corre em scope=incremental, onde o volume
    é um dia de dados — shuffle barato e informativo.

  - Quarentena real: registos inválidos escritos em
    iceberg.quarantine.rejected_records com amostra JSON.

  - Log de auditoria: cada execução regista resultado em
    iceberg.audit.ingestion_log.

  - Profiling guardado em iceberg.audit.data_profile.

TABELAS SILVER VALIDADAS (nomes reais dos TABELA_DESTINO dos jobs):
  iceberg.silver.vendas_normalizadas    — chave: id_transacao
  iceberg.silver.clientes_normalizados  — chave: cliente_id
  iceberg.silver.produtos_normalizados  — chave: sku
  iceberg.silver.stock_diario           — chave: sku + loja + data_stock
  iceberg.silver.precos_revenda_diarios — chave: sku + tamanho + plataforma + data_preco
  iceberg.silver.sentimento_social_diario — chave: sku + data_publicacao
  iceberg.silver.taxas_cambio           — chave: data_taxa + moeda_base + moeda_destino
"""

import argparse
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg as spark_avg,
    col,
    count,
    date_add,
    from_unixtime,
    lit,
    max as spark_max,
    min as spark_min,
    sum as spark_sum,
    to_date,
    trim,
    when,
    year,
)

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "common"))
from spark_config_helper import build_spark

# ── DDLs ─────────────────────────────────────────────────────────────────────

DDL_QUARANTINE = """
    CREATE TABLE IF NOT EXISTS iceberg.quarantine.rejected_records (
        run_id        STRING,
        stage         STRING,
        data_processo DATE,
        source_table  STRING,
        motivo        STRING,
        n_registos    BIGINT,
        amostra_json  STRING,
        created_at    TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (stage, data_processo)
"""

DDL_INGESTION_LOG = """
    CREATE TABLE IF NOT EXISTS iceberg.audit.ingestion_log (
        run_id        STRING,
        stage         STRING,
        data_processo DATE,
        tabelas       STRING,
        n_erros       INT,
        n_avisos      INT,
        estado        STRING,
        detalhe       STRING,
        created_at    TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (stage, data_processo)
"""

DDL_DATA_PROFILE = """
    CREATE TABLE IF NOT EXISTS iceberg.audit.data_profile (
        run_id           STRING,
        stage            STRING,
        data_processo    DATE,
        table_name       STRING,
        scope            STRING,
        row_count        BIGINT,
        column_count     INT,
        key_columns      STRING,
        null_profile_json  STRING,
        date_range_json    STRING,
        created_at       TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (stage, data_processo)
"""

# ── Colunas de data por tabela (para filtro incremental e profiling) ──────────

DATE_FILTER_COLUMNS = {
    "bronze.vendas_cdc":                  ["data_venda"],
    "bronze.stock_cdc":                   ["timestamp_mov"],
    "bronze.social_posts":                ["timestamp"],
    "bronze.resale_prices":               ["snapshot_ts"],
    "bronze.taxas_cambio_raw":            ["rate_date"],
    "bronze.clientes_cdc":               [],
    "bronze.produtos_cdc":               [],
    "silver.vendas_normalizadas":         ["data_venda"],
    "silver.stock_diario":               ["data_stock"],
    "silver.sentimento_social_diario":   ["data_publicacao"],
    "silver.precos_revenda_diarios":     ["data_preco"],
    "silver.taxas_cambio":               ["data_taxa"],
    "silver.clientes_normalizados":      [],
    "silver.produtos_normalizados":      [],
    "gold.facto_vendas_diarias":         ["data_venda"],
    "gold.facto_tendencias_produto":     ["data_venda"],
    "gold.facto_stock_diario":           ["data_stock"],
    "gold.facto_social_produto_diario":  ["data_publicacao"],
    "gold.facto_cliente_comportamento":  ["data_snapshot"],
    "gold.facto_previsoes_procura":      ["data_execucao"],
    "gold.dimensao_tempo":               ["data"],
}


# ── Helpers gerais ────────────────────────────────────────────────────────────

def _run_id() -> str:
    return datetime.now(timezone.utc).strftime("RUN-%Y%m%d-%H%M%S")


def _esc(s) -> str:
    return str(s).replace("'", "''")


def _json(value) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def table_exists(spark: SparkSession, name: str) -> bool:
    try:
        return spark.catalog.tableExists(name)
    except Exception:
        return False


def safe_table(spark: SparkSession, name: str):
    return spark.table(name) if table_exists(spark, name) else None


def _unqualified(name: str) -> str:
    return name.removeprefix("iceberg.")


def matches_process_date(column_name: str, data_processo: str):
    """Aceita datas ISO e formatos Debezium crus em tabelas Bronze CDC."""
    raw = trim(col(column_name).cast("string"))
    return (
        raw.startswith(data_processo)
        | (
            raw.rlike(r"^\d{1,6}$")
            & (date_add(lit("1970-01-01").cast("date"), raw.cast("int")) == lit(data_processo).cast("date"))
        )
        | (
            raw.rlike(r"^\d{11,}$")
            & (to_date(from_unixtime((raw.cast("double") / 1000))) == lit(data_processo).cast("date"))
        )
    )


def filter_incremental(df: DataFrame, table_name: str, data_processo: str) -> DataFrame:
    """Filtra o DF para o dia de processo, se existir coluna temporal."""
    cols = DATE_FILTER_COLUMNS.get(_unqualified(table_name), [])
    preds = [matches_process_date(c, data_processo) for c in cols if c in df.columns]
    if not preds:
        return df
    predicate = preds[0]
    for p in preds[1:]:
        predicate = predicate | p
    return df.filter(predicate)


def scoped(spark, name: str, data_processo: str, scope: str):
    """Lê tabela e aplica filtro incremental se scope=incremental."""
    df = safe_table(spark, name)
    if df is None or scope == "full":
        return df
    return filter_incremental(df, name, data_processo)


def scope_label(table_name: str, scope: str) -> str:
    """Nome honesto do scope usado no log/profiling."""
    if scope == "incremental" and not DATE_FILTER_COLUMNS.get(_unqualified(table_name), []):
        return "snapshot"
    return scope


def duplicate_count(df: DataFrame, keys: list) -> int:
    """Conta grupos com mais de uma linha. Só chamar em scope=incremental."""
    return (
        df.groupBy(*keys)
        .agg(count(lit(1)).alias("_n"))
        .filter(col("_n") > 1)
        .count()
    )


def scd2_overlap_count(df: DataFrame, natural_key: str) -> int:
    """Conta pares de versões SCD2 com intervalos de validade sobrepostos."""
    a = df.alias("a")
    b = df.alias("b")
    return (
        a.join(
            b,
            (col(f"a.{natural_key}") == col(f"b.{natural_key}")) &
            (col("a.valido_desde") < col("b.valido_desde")) &
            (
                col("a.valido_ate").isNull() |
                (col("a.valido_ate") >= col("b.valido_desde"))
            ),
            "inner",
        )
        .count()
    )


def fail_if(condition: bool, erros: list, msg: str):
    if condition:
        erros.append(msg)


def warn_if(condition: bool, avisos: list, msg: str):
    if condition:
        avisos.append(msg)


def count_nulls(df: DataFrame, column_name: str) -> int:
    if column_name not in df.columns:
        return -1
    return int(df.filter(col(column_name).isNull()).count())


def require_table(spark, name: str, erros: list,
                  data_processo: str, scope: str, min_rows: int = 1):
    """Verifica existência e volume mínimo. Devolve o DF filtrado ou None."""
    df = safe_table(spark, name)
    if df is None:
        erros.append(f"{name} não existe.")
        return None
    df_s = filter_incremental(df, name, data_processo) if scope == "incremental" else df
    n = df_s.count()
    label = "incremental" if scope == "incremental" else "full"
    if n < min_rows:
        erros.append(f"{name} tem {n} linhas ({label}); esperado >= {min_rows}.")
    else:
        print(f"[QA] {name}: {n} linhas ({label}). OK")
    return df_s


# ── Suporte: quarentena e log ─────────────────────────────────────────────────

def _garantir_suporte(spark: SparkSession):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.quarantine")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.audit")
    spark.sql(DDL_QUARANTINE)
    spark.sql(DDL_INGESTION_LOG)
    spark.sql(DDL_DATA_PROFILE)


def registar_quarentena(spark, run_id, stage, data_processo,
                        source_table, motivo, df_rej=None, n=0):
    amostra = "n/a"
    if df_rej is not None:
        try:
            rows = df_rej.limit(5).toJSON().collect()
            amostra = " | ".join(rows)
            n = df_rej.count()
        except Exception:
            pass
    spark.sql(f"""
        INSERT INTO iceberg.quarantine.rejected_records VALUES (
            '{_esc(run_id)}', '{_esc(stage)}', DATE '{data_processo}',
            '{_esc(source_table)}', '{_esc(motivo)}',
            {n}, '{_esc(amostra[:2000])}', current_timestamp()
        )
    """)
    print(f"[Quarentena] {source_table}: {n} registos — {motivo}")


def registar_log(spark, run_id, stage, data_processo,
                 tabelas, erros, avisos, estado):
    spark.sql(f"""
        INSERT INTO iceberg.audit.ingestion_log VALUES (
            '{_esc(run_id)}', '{_esc(stage)}', DATE '{data_processo}',
            '{_esc(", ".join(tabelas))}',
            {len(erros)}, {len(avisos)}, '{_esc(estado)}',
            '{_esc("; ".join(erros + avisos)[:1000])}',
            current_timestamp()
        )
    """)
    print(f"[Log] run_id={run_id} stage={stage} estado={estado} "
          f"erros={len(erros)} avisos={len(avisos)}")


# ── Profiling leve: 1 scan por tabela ────────────────────────────────────────

def registar_perfil(spark, run_id, stage, data_processo,
                    table_name, key_cols, df_scoped, scope):
    """
    Perfil leve: row_count + nulos por coluna + min/max nas colunas de data.
    Tudo num único agg() — sem persist(), sem groupBy(), sem shuffle.
    O DF recebido já está filtrado (scope incremental ou full).
    """
    if df_scoped is None:
        return
    try:
        fields = df_scoped.schema.fields
        n_cols = len(fields)

        # Colunas de data (para min/max)
        date_cols = [
            f.name for f in fields
            if any(tok in f.name.lower() for tok in
                   ("date", "data", "timestamp", "_ts", "_at", "taxa"))
            and f.dataType.simpleString() in ("date", "timestamp", "timestamp_ntz", "string")
        ][:6]

        # Construir expressões todas de uma vez
        exprs = []
        exprs.append(count(lit(1)).alias("__total"))
        for f in fields[:20]:  # max 20 colunas de nulos
            exprs.append(
                spark_sum(when(col(f.name).isNull(), lit(1)).otherwise(lit(0)))
                .cast("long").alias(f"__null__{f.name}")
            )
        for c in date_cols:
            exprs.append(spark_min(col(c).cast("string")).alias(f"__dmin__{c}"))
            exprs.append(spark_max(col(c).cast("string")).alias(f"__dmax__{c}"))

        row = df_scoped.agg(*exprs).first().asDict()
        total = int(row.get("__total") or 0)

        null_profile = {
            f.name: {
                "nulls": int(row.get(f"__null__{f.name}") or 0),
                "null_pct": round(
                    int(row.get(f"__null__{f.name}") or 0) / max(total, 1) * 100, 2
                ),
            }
            for f in fields[:20]
        }
        date_ranges = {
            c: {"min": row.get(f"__dmin__{c}"), "max": row.get(f"__dmax__{c}")}
            for c in date_cols
        }

        spark.sql(f"""
            INSERT INTO iceberg.audit.data_profile VALUES (
                '{_esc(run_id)}', '{_esc(stage)}', DATE '{data_processo}',
                '{_esc(table_name)}', '{_esc(scope)}',
                {total}, {n_cols},
                '{_esc(", ".join(key_cols))}',
                '{_esc(_json(null_profile)[:3000])}',
                '{_esc(_json(date_ranges)[:1000])}',
                current_timestamp()
            )
        """)
        print(f"[Perfil] {table_name}: {total} linhas, {n_cols} colunas ({scope}).")
    except Exception as exc:
        print(f"[Perfil] {table_name}: erro no profiling — {exc}")


# ── PORTÃO BRONZE ─────────────────────────────────────────────────────────────

def validate_bronze(spark: SparkSession, data_processo: str,
                    run_id: str, scope: str):
    erros, avisos, validadas = [], [], []
    print(f"\n{'='*60}")
    print(f"[QA Bronze] Portão Bronze — {data_processo} ({scope})")
    print(f"{'='*60}")

    # 1. vendas_cdc ────────────────────────────────────────────────
    validadas.append("bronze.vendas_cdc")
    df_v = require_table(spark, "iceberg.bronze.vendas_cdc",
                         erros, data_processo, scope)
    if df_v is not None:
        stats = df_v.agg(
            spark_sum(when(col("transaction_id").isNull(), 1).otherwise(0)).alias("n_txn"),
            spark_sum(when(col("sku").isNull(), 1).otherwise(0)).alias("n_sku"),
            spark_sum(when(
                col("data_venda").cast("string").startswith(data_processo) |
                col("ingested_at").cast("string").startswith(data_processo),
                1).otherwise(0)).alias("n_dia"),
        ).first()
        n_txn = int(stats["n_txn"] or 0)
        n_sku = int(stats["n_sku"] or 0)
        n_dia = int(stats["n_dia"] or 0)

        if n_txn > 0:
            erros.append(f"vendas_cdc: {n_txn} registos com transaction_id nulo.")
            registar_quarentena(spark, run_id, "bronze", data_processo,
                                "bronze.vendas_cdc", "transaction_id nulo",
                                df_v.filter(col("transaction_id").isNull()), n_txn)
        if n_sku > 0:
            erros.append(f"vendas_cdc: {n_sku} registos com sku nulo.")
            registar_quarentena(spark, run_id, "bronze", data_processo,
                                "bronze.vendas_cdc", "sku nulo",
                                df_v.filter(col("sku").isNull()), n_sku)
        warn_if(n_dia == 0, avisos,
                f"vendas_cdc: sem dados para {data_processo} — possível late data.")

        if scope == "incremental":
            n_dup = duplicate_count(df_v, ["transaction_id"])
            warn_if(n_dup > 0, avisos,
                    f"vendas_cdc: {n_dup} transaction_ids duplicados (bronze).")

        registar_perfil(spark, run_id, "bronze", data_processo,
                        "bronze.vendas_cdc", ["transaction_id"], df_v, scope)

    # 2. stock_cdc ─────────────────────────────────────────────────
    validadas.append("bronze.stock_cdc")
    df_s = require_table(spark, "iceberg.bronze.stock_cdc",
                         erros, data_processo, scope)
    if df_s is not None:
        n_sku_s = int(df_s.agg(
            spark_sum(when(col("sku").isNull(), 1).otherwise(0))
        ).first()[0] or 0)
        if n_sku_s > 0:
            erros.append(f"stock_cdc: {n_sku_s} movimentos sem SKU.")
            registar_quarentena(spark, run_id, "bronze", data_processo,
                                "bronze.stock_cdc", "sku nulo",
                                df_s.filter(col("sku").isNull()), n_sku_s)
        registar_perfil(spark, run_id, "bronze", data_processo,
                        "bronze.stock_cdc", ["id"], df_s, scope)

    # 3. clientes_cdc ──────────────────────────────────────────────
    validadas.append("bronze.clientes_cdc")
    df_cli = safe_table(spark, "iceberg.bronze.clientes_cdc")
    if df_cli is None:
        avisos.append("bronze.clientes_cdc não existe — Customer 360 não será gerado.")
    else:
        label = scope_label("iceberg.bronze.clientes_cdc", scope)
        print(f"[QA] iceberg.bronze.clientes_cdc: {df_cli.count()} linhas ({label}). OK")
        registar_perfil(spark, run_id, "bronze", data_processo,
                        "bronze.clientes_cdc", ["cliente_id"], df_cli, label)

    # 4. social_posts ──────────────────────────────────────────────
    validadas.append("bronze.social_posts")
    df_soc = scoped(spark, "iceberg.bronze.social_posts", data_processo, scope)
    if df_soc is not None:
        n_soc = df_soc.count()
        print(f"[QA] iceberg.bronze.social_posts: {n_soc} linhas. OK")
        if scope == "incremental" and n_soc > 0:
            n_dup_soc = duplicate_count(df_soc, ["post_id"])
            if n_dup_soc > 0:
                avisos.append(f"social_posts: {n_dup_soc} post_ids duplicados.")
                dup_ids = (
                    df_soc.groupBy("post_id")
                    .agg(count(lit(1)).alias("_n"))
                    .filter(col("_n") > 1).select("post_id")
                )
                registar_quarentena(spark, run_id, "bronze", data_processo,
                                    "bronze.social_posts", "post_id duplicado",
                                    df_soc.join(dup_ids, "post_id"), n_dup_soc)
        registar_perfil(spark, run_id, "bronze", data_processo,
                        "bronze.social_posts", ["post_id"], df_soc, scope)

    # 5. resale_prices ─────────────────────────────────────────────
    validadas.append("bronze.resale_prices")
    df_r = require_table(spark, "iceberg.bronze.resale_prices",
                         erros, data_processo, scope)
    if df_r is not None:
        n_sem = int(df_r.agg(
            spark_sum(when(col("external_product_id").isNull(), 1).otherwise(0))
        ).first()[0] or 0)
        if n_sem > 0:
            erros.append(f"resale_prices: {n_sem} registos sem external_product_id.")
            registar_quarentena(spark, run_id, "bronze", data_processo,
                                "bronze.resale_prices", "external_product_id nulo",
                                df_r.filter(col("external_product_id").isNull()), n_sem)
        registar_perfil(spark, run_id, "bronze", data_processo,
                        "bronze.resale_prices", ["snapshot_id"], df_r, scope)

    # 6. taxas_cambio_raw ──────────────────────────────────────────
    validadas.append("bronze.taxas_cambio_raw")
    df_fx = require_table(spark, "iceberg.bronze.taxas_cambio_raw",
                          erros, data_processo, scope)
    if df_fx is not None:
        registar_perfil(spark, run_id, "bronze", data_processo,
                        "bronze.taxas_cambio_raw",
                        ["rate_date", "base_currency", "quote_currency"], df_fx, scope)

    # 7. produtos_cdc ──────────────────────────────────────────────
    validadas.append("bronze.produtos_cdc")
    df_p = safe_table(spark, "iceberg.bronze.produtos_cdc")
    if df_p is None:
        erros.append("bronze.produtos_cdc não existe — catálogo operacional em falta.")
    else:
        n_sp = int(df_p.agg(
            spark_sum(when(col("sku").isNull(), 1).otherwise(0))
        ).first()[0] or 0)
        label = scope_label("iceberg.bronze.produtos_cdc", scope)
        print(f"[QA] iceberg.bronze.produtos_cdc: {df_p.count()} linhas ({label}). OK")
        if n_sp > 0:
            erros.append(f"produtos_cdc: {n_sp} produtos sem SKU.")
        registar_perfil(spark, run_id, "bronze", data_processo,
                        "bronze.produtos_cdc", ["sku"], df_p, label)

    # ── Resultado ─────────────────────────────────────────────────
    for av in avisos:
        print(f"[QA Bronze] AVISO: {av}")
    estado = "APROVADO" if not erros else "REJEITADO"
    registar_log(spark, run_id, "bronze", data_processo,
                 validadas, erros, avisos, estado)

    if erros:
        print(f"\n[QA Bronze] PORTAO FECHADO — {len(erros)} erro(s):")
        for e in erros:
            print(f"  • {e}")
        raise ValueError("[QA Bronze] Qualidade insuficiente para avançar para Silver.")
    print("[QA Bronze] PORTAO ABERTO — Bronze aprovada para Silver.\n")


# ── PORTÃO SILVER ─────────────────────────────────────────────────────────────

def validate_silver(spark: SparkSession, data_processo: str,
                    run_id: str, scope: str):
    erros, avisos, validadas = [], [], []
    print(f"\n{'='*60}")
    print(f"[QA Silver] Portão Silver — {data_processo} ({scope})")
    print(f"{'='*60}")

    # 1. vendas_normalizadas ───────────────────────────────────────
    validadas.append("silver.vendas_normalizadas")
    df_v = require_table(spark, "iceberg.silver.vendas_normalizadas",
                         erros, data_processo, scope)
    if df_v is not None:
        stats = df_v.agg(
            spark_sum(when(col("sku").isNull(), 1).otherwise(0)).alias("sem_sku"),
            spark_sum(when(col("valor_total") < 0, 1).otherwise(0)).alias("negativos"),
        ).first()
        n_sem_sku = int(stats["sem_sku"] or 0)
        n_neg = int(stats["negativos"] or 0)

        if n_sem_sku > 0:
            erros.append(f"vendas_normalizadas: {n_sem_sku} registos sem SKU.")
            registar_quarentena(spark, run_id, "silver", data_processo,
                                "silver.vendas_normalizadas", "sku nulo",
                                df_v.filter(col("sku").isNull()), n_sem_sku)
        if n_neg > 0:
            erros.append(f"vendas_normalizadas: {n_neg} valor_total negativos.")
            registar_quarentena(spark, run_id, "silver", data_processo,
                                "silver.vendas_normalizadas", "valor_total negativo",
                                df_v.filter(col("valor_total") < 0), n_neg)

        # Duplicados só em incremental — num dia é barato
        if scope == "incremental":
            n_dup = duplicate_count(df_v, ["id_transacao"])
            fail_if(n_dup > 0, erros,
                    f"vendas_normalizadas: {n_dup} id_transacao duplicados.")
            if n_dup > 0:
                dup_ids = (
                    df_v.groupBy("id_transacao")
                    .agg(count(lit(1)).alias("_n"))
                    .filter(col("_n") > 1).select("id_transacao")
                )
                registar_quarentena(spark, run_id, "silver", data_processo,
                                    "silver.vendas_normalizadas",
                                    "id_transacao duplicado",
                                    df_v.join(dup_ids, "id_transacao"))

        # Reconciliação MDM — só se a tabela existir
        ref = safe_table(spark, "iceberg.reference.mapa_ids_produto")
        if ref is not None and "produto_id_origem" in df_v.columns:
            erp_map = (
                ref.filter(
                    (col("source_system") == "erp_lojas") &
                    (col("source_field") == "produto_id")
                ).select(col("source_value").alias("_spid"))
            )
            nao_mapeados = (
                df_v.filter(col("produto_id_origem").isNotNull())
                .join(erp_map, df_v.produto_id_origem == erp_map._spid, "left_anti")
            )
            n_nm = nao_mapeados.count()
            if n_nm > 0:
                erros.append(
                    f"vendas_normalizadas: {n_nm} vendas com produto_id sem mapeamento MDM.")
                registar_quarentena(spark, run_id, "silver", data_processo,
                                    "silver.vendas_normalizadas",
                                    "produto_id sem mapeamento MDM",
                                    nao_mapeados, n_nm)

        registar_perfil(spark, run_id, "silver", data_processo,
                        "silver.vendas_normalizadas", ["id_transacao"], df_v, scope)

    # 2. clientes_normalizados ─────────────────────────────────────
    validadas.append("silver.clientes_normalizados")
    df_cli = safe_table(spark, "iceberg.silver.clientes_normalizados")
    if df_cli is None:
        avisos.append("silver.clientes_normalizados não existe.")
    else:
        label = scope_label("iceberg.silver.clientes_normalizados", scope)
        print(f"[QA] iceberg.silver.clientes_normalizados: {df_cli.count()} linhas ({label}). OK")
        if scope == "incremental":
            n_dup_c = duplicate_count(df_cli, ["cliente_id"])
            fail_if(n_dup_c > 0, erros,
                    f"clientes_normalizados: {n_dup_c} cliente_ids duplicados.")
        registar_perfil(spark, run_id, "silver", data_processo,
                        "silver.clientes_normalizados", ["cliente_id"], df_cli, label)

    # 3. produtos_normalizados ─────────────────────────────────────
    validadas.append("silver.produtos_normalizados")
    df_prod = safe_table(spark, "iceberg.silver.produtos_normalizados")
    if df_prod is None:
        avisos.append("silver.produtos_normalizados não existe.")
    else:
        label = scope_label("iceberg.silver.produtos_normalizados", scope)
        print(f"[QA] iceberg.silver.produtos_normalizados: {df_prod.count()} linhas ({label}). OK")
        registar_perfil(spark, run_id, "silver", data_processo,
                        "silver.produtos_normalizados", ["sku"], df_prod, label)

    # 4. stock_diario ──────────────────────────────────────────────
    validadas.append("silver.stock_diario")
    df_st = scoped(spark, "iceberg.silver.stock_diario", data_processo, scope)
    if df_st is None:
        avisos.append("silver.stock_diario não existe.")
    else:
        print(f"[QA] iceberg.silver.stock_diario: {df_st.count()} linhas. OK")
        registar_perfil(spark, run_id, "silver", data_processo,
                        "silver.stock_diario", ["data_stock", "sku", "loja"],
                        df_st, scope)

    # 5. taxas_cambio ──────────────────────────────────────────────
    validadas.append("silver.taxas_cambio")
    df_fx = require_table(spark, "iceberg.silver.taxas_cambio",
                          erros, data_processo, scope)
    if df_fx is not None:
        stats_fx = df_fx.agg(
            spark_sum(when(col("taxa") <= 0, 1).otherwise(0)).alias("invalidas"),
        ).first()
        n_inv = int(stats_fx["invalidas"] or 0)
        if n_inv > 0:
            erros.append(f"taxas_cambio: {n_inv} taxas <= 0.")
            registar_quarentena(spark, run_id, "silver", data_processo,
                                "silver.taxas_cambio", "taxa <= 0",
                                df_fx.filter(col("taxa") <= 0), n_inv)

        # Verificar moedas do dia
        fx_dia = df_fx.filter(
            (col("data_taxa").cast("string") == data_processo) &
            (col("moeda_destino") == "EUR")
        )
        moedas = {r["moeda_base"] for r in
                  fx_dia.select("moeda_base").distinct().collect()}
        em_falta = {"USD", "GBP"} - moedas
        if em_falta:
            erros.append(
                f"taxas_cambio: moedas em falta para {data_processo}: {em_falta}.")
        registar_perfil(spark, run_id, "silver", data_processo,
                        "silver.taxas_cambio",
                        ["data_taxa", "moeda_base", "moeda_destino"], df_fx, scope)

    # 6. precos_revenda_diarios ────────────────────────────────────
    validadas.append("silver.precos_revenda_diarios")
    df_res = scoped(spark, "iceberg.silver.precos_revenda_diarios",
                    data_processo, scope)
    if df_res is None:
        avisos.append("silver.precos_revenda_diarios não existe — resale indisponível.")
    else:
        print(f"[QA] iceberg.silver.precos_revenda_diarios: {df_res.count()} linhas. OK")
        registar_perfil(spark, run_id, "silver", data_processo,
                        "silver.precos_revenda_diarios",
                        ["data_preco", "sku", "tamanho", "plataforma"],
                        df_res, scope)

    # 7. sentimento_social_diario ──────────────────────────────────
    validadas.append("silver.sentimento_social_diario")
    df_soc = scoped(spark, "iceberg.silver.sentimento_social_diario",
                    data_processo, scope)
    if df_soc is None:
        avisos.append("silver.sentimento_social_diario não existe.")
    else:
        print(f"[QA] iceberg.silver.sentimento_social_diario: {df_soc.count()} linhas. OK")
        registar_perfil(spark, run_id, "silver", data_processo,
                        "silver.sentimento_social_diario",
                        ["data_publicacao", "sku"], df_soc, scope)

    # ── Resultado ─────────────────────────────────────────────────
    for av in avisos:
        print(f"[QA Silver] AVISO: {av}")
    estado = "APROVADO" if not erros else "REJEITADO"
    registar_log(spark, run_id, "silver", data_processo,
                 validadas, erros, avisos, estado)

    if erros:
        print(f"\n[QA Silver] PORTAO FECHADO — {len(erros)} erro(s):")
        for e in erros:
            print(f"  • {e}")
        raise ValueError("[QA Silver] Qualidade insuficiente para avançar para Gold.")
    print("[QA Silver] PORTAO ABERTO — Silver aprovada para Gold.\n")


# ── PORTÃO GOLD ───────────────────────────────────────────────────────────────

def validate_gold(spark: SparkSession, data_processo: str,
                  run_id: str, scope: str):
    erros, avisos, validadas = [], [], []
    print(f"\n{'='*60}")
    print(f"[QA Gold] Portão Gold — {data_processo} ({scope})")
    print(f"{'='*60}")

    # 1. facto_vendas_diarias ──────────────────────────────────────
    validadas.append("gold.facto_vendas_diarias")
    df_v = require_table(spark, "iceberg.gold.facto_vendas_diarias",
                         erros, data_processo, scope)
    if df_v is not None:
        stats = df_v.agg(
            spark_sum(when(col("receita") < 0, 1).otherwise(0)).alias("neg_rev"),
            spark_sum(when(col("data_venda").cast("string") == data_processo,
                          1).otherwise(0)).alias("n_dia"),
        ).first()
        fail_if(int(stats["n_dia"] or 0) == 0, erros,
                f"facto_vendas_diarias: sem dados para {data_processo}.")
        n_neg = int(stats["neg_rev"] or 0)
        if n_neg > 0:
            erros.append(f"facto_vendas_diarias: {n_neg} linhas com receita negativa.")
            registar_quarentena(spark, run_id, "gold", data_processo,
                                "gold.facto_vendas_diarias", "receita negativa",
                                df_v.filter(col("receita") < 0), n_neg)

        if scope == "incremental":
            n_dup = duplicate_count(df_v, ["data_venda", "sku", "loja"])
            if n_dup > 0:
                erros.append(
                    f"facto_vendas_diarias: {n_dup} duplicados na chave [data_venda, sku, loja].")
                dup_k = (
                    df_v.groupBy("data_venda", "sku", "loja")
                    .agg(count(lit(1)).alias("_n"))
                    .filter(col("_n") > 1)
                    .select("data_venda", "sku", "loja")
                )
                registar_quarentena(spark, run_id, "gold", data_processo,
                                    "gold.facto_vendas_diarias", "quebra de grao",
                                    df_v.join(dup_k, ["data_venda", "sku", "loja"]))

        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.facto_vendas_diarias",
                        ["data_venda", "sku", "loja"], df_v, scope)

    # 2. facto_tendencias_produto ──────────────────────────────────
    validadas.append("gold.facto_tendencias_produto")
    df_t = require_table(spark, "iceberg.gold.facto_tendencias_produto",
                         erros, data_processo, scope)
    if df_t is not None:
        for c in ["chave_data", "chave_produto"]:
            n_null_sk = count_nulls(df_t, c)
            if n_null_sk == -1:
                erros.append(f"facto_tendencias_produto: coluna {c} em falta.")
            elif n_null_sk > 0:
                erros.append(f"facto_tendencias_produto: {n_null_sk} linhas com {c} nula.")
        n_sem = int(df_t.agg(
            spark_sum(when(col("sku").isNull(), 1).otherwise(0))
        ).first()[0] or 0)
        if n_sem > 0:
            erros.append(f"facto_tendencias_produto: {n_sem} linhas sem SKU.")
            registar_quarentena(spark, run_id, "gold", data_processo,
                                "gold.facto_tendencias_produto", "sku nulo",
                                df_t.filter(col("sku").isNull()), n_sem)

        if "stock_critico" in df_t.columns:
            n_crit = df_t.filter(
                (col("stock_critico") == True) &
                (col("data_venda").cast("string") == data_processo)
            ).count()
            warn_if(n_crit > 0, avisos,
                    f"ALERTA: {n_crit} produto(s) com stock_critico=True em {data_processo}.")

        if scope == "incremental":
            n_dup_t = duplicate_count(df_t, ["data_venda", "sku"])
            if n_dup_t > 0:
                erros.append(
                    f"facto_tendencias_produto: {n_dup_t} duplicados na chave [data_venda, sku].")
                dup_t = (
                    df_t.groupBy("data_venda", "sku")
                    .agg(count(lit(1)).alias("_n"))
                    .filter(col("_n") > 1)
                    .select("data_venda", "sku")
                )
                registar_quarentena(spark, run_id, "gold", data_processo,
                                    "gold.facto_tendencias_produto", "quebra de grao",
                                    df_t.join(dup_t, ["data_venda", "sku"]))

        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.facto_tendencias_produto",
                        ["data_venda", "sku"], df_t, scope)

    # 3. facto_stock_diario ────────────────────────────────────────
    validadas.append("gold.facto_stock_diario")
    df_st = scoped(spark, "iceberg.gold.facto_stock_diario", data_processo, scope)
    if df_st is None:
        avisos.append("gold.facto_stock_diario não existe.")
    else:
        for c in ["chave_data", "chave_produto", "chave_loja"]:
            n_null_sk = count_nulls(df_st, c)
            if n_null_sk == -1:
                erros.append(f"facto_stock_diario: coluna {c} em falta.")
            elif n_null_sk > 0:
                erros.append(f"facto_stock_diario: {n_null_sk} linhas com {c} nula.")
        print(f"[QA] iceberg.gold.facto_stock_diario: {df_st.count()} linhas. OK")
        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.facto_stock_diario",
                        ["data_stock", "sku", "loja"], df_st, scope)

    # 4. facto_social_produto_diario ───────────────────────────────
    validadas.append("gold.facto_social_produto_diario")
    df_soc = scoped(spark, "iceberg.gold.facto_social_produto_diario",
                    data_processo, scope)
    if df_soc is None:
        avisos.append("gold.facto_social_produto_diario não existe.")
    else:
        for c in ["chave_data", "chave_produto"]:
            n_null_sk = count_nulls(df_soc, c)
            if n_null_sk == -1:
                erros.append(f"facto_social_produto_diario: coluna {c} em falta.")
            elif n_null_sk > 0:
                erros.append(f"facto_social_produto_diario: {n_null_sk} linhas com {c} nula.")
        print(f"[QA] iceberg.gold.facto_social_produto_diario: {df_soc.count()} linhas. OK")
        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.facto_social_produto_diario",
                        ["data_publicacao", "sku"], df_soc, scope)

    # 5. facto_cliente_comportamento ───────────────────────────────
    validadas.append("gold.facto_cliente_comportamento")
    df_cli_comp = scoped(spark, "iceberg.gold.facto_cliente_comportamento",
                         data_processo, scope)
    if df_cli_comp is None:
        avisos.append("gold.facto_cliente_comportamento não existe.")
    else:
        for c in ["chave_data", "chave_cliente"]:
            n_null_sk = count_nulls(df_cli_comp, c)
            if n_null_sk == -1:
                erros.append(f"facto_cliente_comportamento: coluna {c} em falta.")
            elif n_null_sk > 0:
                erros.append(f"facto_cliente_comportamento: {n_null_sk} linhas com {c} nula.")
        if scope == "incremental":
            n_dup_cli = duplicate_count(df_cli_comp, ["data_snapshot", "cliente_id"])
            if n_dup_cli > 0:
                erros.append(
                    "facto_cliente_comportamento: "
                    f"{n_dup_cli} duplicados na chave [data_snapshot, cliente_id].")
        n_metricas_invalidas = int(df_cli_comp.agg(
            spark_sum(when(col("frequencia_compras") < 0, 1).otherwise(0)) +
            spark_sum(when(col("valor_total_compras") < 0, 1).otherwise(0))
        ).first()[0] or 0)
        if n_metricas_invalidas > 0:
            erros.append(
                f"facto_cliente_comportamento: {n_metricas_invalidas} linhas com métricas negativas."
            )
        print(f"[QA] iceberg.gold.facto_cliente_comportamento: {df_cli_comp.count()} linhas. OK")
        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.facto_cliente_comportamento",
                        ["data_snapshot", "cliente_id"], df_cli_comp, scope)

    # 6. facto_previsoes_procura ───────────────────────────────────
    validadas.append("gold.facto_previsoes_procura")
    df_prev = scoped(spark, "iceberg.gold.facto_previsoes_procura", data_processo, scope)
    if df_prev is None:
        avisos.append("gold.facto_previsoes_procura não existe — ML sem histórico.")
    else:
        n_prev = df_prev.count()
        warn_if(n_prev == 0, avisos,
                "gold.facto_previsoes_procura existe mas está vazia.")
        stats_prev = df_prev.agg(
            spark_sum(when(col("procura_prevista") < 0, 1).otherwise(0)).alias("negativas"),
            spark_sum(when(col("procura_prevista_min") > col("procura_prevista"), 1).otherwise(0)).alias("min_maior"),
            spark_sum(when(col("procura_prevista_max") < col("procura_prevista"), 1).otherwise(0)).alias("max_menor"),
        ).first()
        n_prev_invalidas = int(stats_prev["negativas"] or 0)
        n_min_maior = int(stats_prev["min_maior"] or 0)
        n_max_menor = int(stats_prev["max_menor"] or 0)
        if n_prev_invalidas > 0:
            erros.append(f"facto_previsoes_procura: {n_prev_invalidas} previsões negativas.")
        if n_min_maior > 0 or n_max_menor > 0:
            erros.append(
                "facto_previsoes_procura: intervalo incoerente "
                f"({n_min_maior} min>previsto, {n_max_menor} max<previsto)."
            )
        print(f"[QA] iceberg.gold.facto_previsoes_procura: {n_prev} linhas. OK")
        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.facto_previsoes_procura",
                        ["id_execucao", "sku", "data_prevista"], df_prev, scope)

    # 7. dimensao_tempo ────────────────────────────────────────────
    validadas.append("gold.dimensao_tempo")
    df_dim = scoped(spark, "iceberg.gold.dimensao_tempo", data_processo, scope)
    if df_dim is None:
        avisos.append("gold.dimensao_tempo não existe.")
    else:
        print(f"[QA] iceberg.gold.dimensao_tempo: {df_dim.count()} linhas ({scope}). OK")
        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.dimensao_tempo", ["data"], df_dim, scope)

    # 8. dimensao_cliente ──────────────────────────────────────────
    validadas.append("gold.dimensao_cliente")
    df_dim_cli = safe_table(spark, "iceberg.gold.dimensao_cliente")
    if df_dim_cli is None:
        avisos.append("gold.dimensao_cliente não existe.")
    else:
        if "registo_atual" in df_dim_cli.columns:
            atuais_cli = df_dim_cli.filter(col("registo_atual") == True)
            n_cli_atuais_duplicados = (
                atuais_cli.groupBy("cliente_id").count().filter(col("count") > 1).count()
            )
            if n_cli_atuais_duplicados > 0:
                erros.append(
                    "dimensao_cliente SCD2: existem clientes com mais de um registo atual."
                )
            n_cli_validade_invalida = (
                df_dim_cli
                .filter(col("valido_ate").isNotNull())
                .filter(col("valido_ate") < col("valido_desde"))
                .count()
            )
            if n_cli_validade_invalida > 0:
                erros.append(
                    "dimensao_cliente SCD2: existem registos com validade incoerente."
                )
            n_cli_sobreposicoes = scd2_overlap_count(df_dim_cli, "cliente_id")
            if n_cli_sobreposicoes > 0:
                erros.append(
                    "dimensao_cliente SCD2: existem versões históricas com validade sobreposta."
                )
        else:
            n_dup_cli_dim = duplicate_count(df_dim_cli, ["cliente_id"]) if scope == "incremental" else 0
            if n_dup_cli_dim > 0:
                erros.append(f"dimensao_cliente: {n_dup_cli_dim} cliente_ids duplicados.")
        print(f"[QA] iceberg.gold.dimensao_cliente: {df_dim_cli.count()} linhas. OK")
        registar_perfil(spark, run_id, "gold", data_processo,
                        "gold.dimensao_cliente", ["cliente_id"], df_dim_cli, scope)

    # 9. Integridade dimensional leve ──────────────────────────────
    dim_prod = safe_table(spark, "iceberg.gold.dimensao_produto")
    dim_loja = safe_table(spark, "iceberg.gold.dimensao_loja")
    dim_marca = safe_table(spark, "iceberg.gold.dimensao_marca")
    dim_cli = safe_table(spark, "iceberg.gold.dimensao_cliente")
    dim_tempo_full = safe_table(spark, "iceberg.gold.dimensao_tempo")
    if dim_prod is not None:
        if "registo_atual" in dim_prod.columns:
            atuais_prod = dim_prod.filter(col("registo_atual") == True)
            n_prod_atuais_duplicados = (
                atuais_prod.groupBy("sku").count().filter(col("count") > 1).count()
            )
            if n_prod_atuais_duplicados > 0:
                erros.append(
                    "dimensao_produto SCD2: existem SKUs com mais de um registo atual."
                )
            n_prod_validade_invalida = (
                dim_prod
                .filter(col("valido_ate").isNotNull())
                .filter(col("valido_ate") < col("valido_desde"))
                .count()
            )
            if n_prod_validade_invalida > 0:
                erros.append(
                    "dimensao_produto SCD2: existem registos com validade incoerente."
                )
            n_prod_sobreposicoes = scd2_overlap_count(dim_prod, "sku")
            if n_prod_sobreposicoes > 0:
                erros.append(
                    "dimensao_produto SCD2: existem versões históricas com validade sobreposta."
                )
        print(f"[QA] iceberg.gold.dimensao_produto: {dim_prod.count()} linhas. OK")
        registar_perfil(
            spark, run_id, "gold", data_processo,
            "gold.dimensao_produto",
            ["sku", "valido_desde"] if "valido_desde" in dim_prod.columns else ["sku"],
            dim_prod,
            scope_label("iceberg.gold.dimensao_produto", scope),
        )
        if dim_marca is not None and "chave_marca" in dim_prod.columns:
            marcas_dim = dim_marca.select(col("chave_marca").alias("_chave_marca_dim")).distinct()
            n_marca_sem_dim = dim_prod.join(
                marcas_dim, dim_prod.chave_marca == marcas_dim._chave_marca_dim, "left_anti"
            ).count()
            if n_marca_sem_dim > 0:
                erros.append(
                    f"dimensao_produto: {n_marca_sem_dim} versões com chave_marca sem dimensao_marca."
                )
        skus_dim = dim_prod.select(col("sku").alias("_sku_dim")).distinct()
        for nome, df_fact in [
            ("gold.facto_vendas_diarias", df_v),
            ("gold.facto_tendencias_produto", df_t),
            ("gold.facto_stock_diario", df_st),
            ("gold.facto_social_produto_diario", df_soc),
            ("gold.facto_previsoes_procura", df_prev),
        ]:
            if df_fact is not None and "sku" in df_fact.columns:
                n_sem_dim = df_fact.join(skus_dim, df_fact.sku == skus_dim._sku_dim, "left_anti").count()
                if n_sem_dim > 0:
                    erros.append(f"{nome}: {n_sem_dim} linhas com SKU sem dimensao_produto.")
    if dim_marca is not None:
        print(f"[QA] iceberg.gold.dimensao_marca: {dim_marca.count()} linhas. OK")
        registar_perfil(
            spark, run_id, "gold", data_processo,
            "gold.dimensao_marca", ["marca"], dim_marca,
            scope_label("iceberg.gold.dimensao_marca", scope),
        )
    if dim_loja is not None:
        print(f"[QA] iceberg.gold.dimensao_loja: {dim_loja.count()} linhas. OK")
        registar_perfil(
            spark, run_id, "gold", data_processo,
            "gold.dimensao_loja", ["loja"], dim_loja,
            scope_label("iceberg.gold.dimensao_loja", scope),
        )
    if dim_loja is not None and df_v is not None and "loja" in df_v.columns:
        lojas_dim = dim_loja.select(col("loja").alias("_loja_dim")).distinct()
        n_loja_sem_dim = df_v.join(lojas_dim, df_v.loja == lojas_dim._loja_dim, "left_anti").count()
        if n_loja_sem_dim > 0:
            erros.append(f"facto_vendas_diarias: {n_loja_sem_dim} linhas com loja sem dimensao_loja.")
    if dim_cli is not None and df_cli_comp is not None and "cliente_id" in df_cli_comp.columns:
        clientes_dim = dim_cli.select(col("cliente_id").alias("_cliente_id_dim")).distinct()
        n_cliente_sem_dim = df_cli_comp.join(
            clientes_dim, df_cli_comp.cliente_id == clientes_dim._cliente_id_dim, "left_anti"
        ).count()
        if n_cliente_sem_dim > 0:
            erros.append(
                f"facto_cliente_comportamento: {n_cliente_sem_dim} linhas com cliente sem dimensao_cliente."
            )
    if dim_tempo_full is not None:
        datas_dim = dim_tempo_full.select(col("data").alias("_data_dim")).distinct()
        for nome, df_fact, data_col in [
            ("gold.facto_vendas_diarias", df_v, "data_venda"),
            ("gold.facto_tendencias_produto", df_t, "data_venda"),
            ("gold.facto_stock_diario", df_st, "data_stock"),
            ("gold.facto_social_produto_diario", df_soc, "data_publicacao"),
            ("gold.facto_cliente_comportamento", df_cli_comp, "data_snapshot"),
            ("gold.facto_previsoes_procura", df_prev, "data_prevista"),
        ]:
            if df_fact is not None and data_col in df_fact.columns:
                n_data_sem_dim = df_fact.join(
                    datas_dim, df_fact[data_col] == datas_dim._data_dim, "left_anti"
                ).count()
                if n_data_sem_dim > 0:
                    erros.append(f"{nome}: {n_data_sem_dim} linhas com data sem dimensao_tempo.")

    # ── Resultado ─────────────────────────────────────────────────
    for av in avisos:
        print(f"[QA Gold] AVISO: {av}")
    estado = "APROVADO" if not erros else "REJEITADO"
    registar_log(spark, run_id, "gold", data_processo,
                 validadas, erros, avisos, estado)

    if erros:
        print(f"\n[QA Gold] PORTAO FECHADO — {len(erros)} erro(s):")
        for e in erros:
            print(f"  • {e}")
        raise ValueError("[QA Gold] Qualidade insuficiente para publicar para BI.")
    print("[QA Gold] PORTAO ABERTO — Gold certificada. Dados prontos para BI/ML.\n")


# ── MAIN ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Controlo de qualidade UrbanEdge — Bronze | Silver | Gold"
    )
    parser.add_argument("--date", required=True,
                        help="Data do pipeline YYYY-MM-DD")
    parser.add_argument("--stage", required=True,
                        choices=["bronze", "silver", "gold"],
                        help="Camada a validar")
    parser.add_argument("--scope",
                        choices=["incremental", "full"],
                        default=os.getenv("QA_SCOPE", "incremental"),
                        help="incremental=só o dia (default); full=tabela completa")
    args = parser.parse_args()

    spark = build_spark(f"UrbanEdge-QA-{args.stage.upper()}")
    run_id = _run_id()
    try:
        _garantir_suporte(spark)
        if args.stage == "bronze":
            validate_bronze(spark, args.date, run_id, args.scope)
        elif args.stage == "silver":
            validate_silver(spark, args.date, run_id, args.scope)
        elif args.stage == "gold":
            validate_gold(spark, args.date, run_id, args.scope)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
