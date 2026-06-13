"""
lakehouse/bootstrap/seed_bronze_historico.py
============================================
Carga histórica inicial do lago de dados Bronze.
Corre UMA VEZ após o seed_postgres.py ter terminado.

O QUE FAZ:
  1. Lê as vendas históricas do PostgreSQL via JDBC, sem passar pelo CDC,
     para evitar duplicar o snapshot inicial do Debezium
  2. Gera N dias de snapshots de preços de resale sintéticos → Bronze Iceberg
  3. Gera N dias de posts sociais sintéticos → Bronze Iceberg
  4. Gera N dias de movimentos de stock históricos → Bronze Iceberg
     (necessário para o silver_stock ter histórico desde o arranque)
  5. Lê clientes e produtos do PostgreSQL via JDBC → Bronze Iceberg

Porquê direto para Bronze e não via Kafka?
  O histórico já existe no PostgreSQL. O bootstrap usa JDBC para materializar
  esse estado inicial uma só vez; o CDC fica reservado para alterações
  incrementais depois desse ponto.

Uso:
  python lakehouse/bootstrap/seed_bronze_historico.py --dias 30

FIX: import argparse estava duplicado (no topo e dentro do if __name__).
     A lógica dentro do if foi removida — causava NameError.

FIX: gerar_posts_sociais e gerar_snapshot_resale usavam createDataFrame()
     que causava PYTHON_VERSION_MISMATCH. Substituído por INSERT SQL puro.
"""

import argparse
import os
import sys
import random
from datetime import datetime, date, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, date_format, lit
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "common"))
from catalogo import (
    PRODUTOS_LOJA, SKUS_LOJA, PESOS_LOJA,
    PRODUTOS_RESALE, SKUS_RESALE,
    SKUS_SOCIAL, PLATAFORMAS_RESALE, PLATAFORMAS_SOCIAL,
    tamanhos_para_sku, resale_external_id,
)
from spark_config_helper import build_spark

POSTGRES_JDBC  = os.getenv("POSTGRES_URL",   "jdbc:postgresql://postgres:5432/urbanedge_oltp")
POSTGRES_USER  = os.getenv("POSTGRES_USER",  "urbanedge")
POSTGRES_PASS  = os.getenv("POSTGRES_PASS",  "urbanedge123")
SAMPLE_ROWS_PER_TABLE = int(os.getenv("SAMPLE_ROWS_PER_TABLE") or "0")
CHUNK_DIAS_BULK = int(os.getenv("CHUNK_DIAS_BULK") or "60")
DATA_FIM = datetime.strptime(
    os.getenv("DATA_PROCESSO") or os.getenv("DATA_FIM") or date.today().isoformat(),
    "%Y-%m-%d",
).date()


def intervalo_historico(dias: int) -> tuple[date, date]:
    return DATA_FIM - timedelta(days=dias - 1), DATA_FIM


def iter_blocos_datas(dias: int):
    data_inicio, data_fim = intervalo_historico(dias)
    datas = [data_inicio + timedelta(days=i) for i in range(dias)]
    for i in range(0, len(datas), CHUNK_DIAS_BULK):
        bloco = datas[i:i + CHUNK_DIAS_BULK]
        yield bloco[0], bloco[-1], bloco


def limitar_rows(rows: list, nome: str) -> list:
    """Limita linhas sintéticas quando o pipeline corre em modo demo."""
    if SAMPLE_ROWS_PER_TABLE > 0 and len(rows) > SAMPLE_ROWS_PER_TABLE:
        print(f"[Seed Bronze] {nome}: modo demo limita {len(rows)} -> {SAMPLE_ROWS_PER_TABLE} linhas.")
        return rows[:SAMPLE_ROWS_PER_TABLE]
    return rows


# ── DDLs Bronze ───────────────────────────────────────────────────────────────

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

DDL_RESALE = """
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

DDL_SOCIAL = """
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


def esc(s: str) -> str:
    """Escapa plicas simples para literais SQL."""
    return str(s).replace("'", "''")


def tabela_existe(spark: SparkSession, tabela: str) -> bool:
    try:
        return spark.catalog.tableExists(tabela)
    except Exception:
        return False


def inserir_values_idempotente(
    spark: SparkSession,
    tabela: str,
    colunas: list[str],
    valores: list[str],
    chaves: list[str],
    lote: int = 500,
):
    """Insere VALUES evitando duplicados pelas chaves naturais indicadas."""
    if not valores:
        return

    cols = ", ".join(colunas)
    on_clause = " AND ".join([f"t.{c} = s.{c}" for c in chaves])
    for i in range(0, len(valores), lote):
        batch = valores[i:i + lote]
        spark.sql(f"""
            MERGE INTO {tabela} t
            USING (SELECT * FROM VALUES {', '.join(batch)} AS v({cols})) s
            ON {on_clause}
            WHEN NOT MATCHED THEN INSERT ({cols})
            VALUES ({', '.join([f's.{c}' for c in colunas])})
        """)


def append_rows_bulk(
    spark: SparkSession,
    tabela: str,
    rows: list[dict],
    schema: StructType,
    nome: str,
    repartition_col: str | None = None,
):
    """Escreve um bloco de linhas numa tabela Iceberg numa só operação.

    O seed final é executado após limpeza do lago, por isso append em blocos é
    muito mais adequado do que milhares de MERGE pequenos.
    """
    if not rows:
        return
    df = spark.createDataFrame(rows, schema=schema).withColumn("ingested_at", current_timestamp())
    if repartition_col:
        df = df.repartition(4, col(repartition_col))
    df.writeTo(tabela).append()
    print(f"  [bloco] {nome}: {len(rows)} linhas escritas")


SCHEMA_RESALE = StructType([
    StructField("snapshot_id", StringType(), False),
    StructField("snapshot_ts", StringType(), False),
    StructField("plataforma", StringType(), False),
    StructField("external_product_id", StringType(), True),
    StructField("sku", StringType(), True),
    StructField("marca", StringType(), True),
    StructField("categoria", StringType(), True),
    StructField("colorway", StringType(), True),
    StructField("tamanho", StringType(), True),
    StructField("condicao", StringType(), True),
    StructField("pais_vendedor", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("autenticidade_verificada", BooleanType(), True),
    StructField("ask_price", DoubleType(), True),
    StructField("bid_price", DoubleType(), True),
    StructField("last_sale_price", DoubleType(), True),
    StructField("retail_price", DoubleType(), True),
    StructField("premium_pct", DoubleType(), True),
    StructField("num_asks", LongType(), True),
    StructField("num_bids", LongType(), True),
    StructField("num_vendas_30d", LongType(), True),
    StructField("deadline_ask_dias", IntegerType(), True),
    StructField("volatilidade_30d", DoubleType(), True),
])


SCHEMA_SOCIAL = StructType([
    StructField("post_id", StringType(), False),
    StructField("plataforma", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("sku_mencionado", StringType(), True),
    StructField("marca_mencionada", StringType(), True),
    StructField("sentiment", StringType(), True),
    StructField("hashtags", ArrayType(StringType()), True),
    StructField("texto", StringType(), True),
    StructField("texto_snippet", StringType(), True),
    StructField("nome_produto_mencionado", StringType(), True),
    StructField("sku_ground_truth", StringType(), True),
    StructField("lingua", StringType(), True),
    StructField("pais_utilizador", StringType(), True),
    StructField("likes", LongType(), True),
    StructField("shares", LongType(), True),
    StructField("comments", LongType(), True),
    StructField("saves", LongType(), True),
    StructField("views", LongType(), True),
    StructField("user_followers", LongType(), True),
    StructField("is_influencer", BooleanType(), True),
    StructField("is_verified", BooleanType(), True),
    StructField("tem_link_produto", BooleanType(), True),
])


SCHEMA_STOCK = StructType([
    StructField("id", LongType(), False),
    StructField("sku", StringType(), True),
    StructField("loja", StringType(), True),
    StructField("quantidade", LongType(), True),
    StructField("tipo_movimento", StringType(), True),
    StructField("referencia", StringType(), True),
    StructField("timestamp_mov", StringType(), True),
    StructField("__op", StringType(), True),
    StructField("__ts_ms", LongType(), True),
    StructField("__deleted", StringType(), True),
])


# ── Funções de geração de dados ───────────────────────────────────────────────

def gerar_snapshot_resale(data: date) -> list:
    ts   = datetime.combine(data, datetime.min.time()).replace(
               hour=random.randint(8, 20), tzinfo=timezone.utc).isoformat()
    rows = []
    for sku, info in PRODUTOS_RESALE.items():
        tamanhos = tamanhos_para_sku(sku)
        for tamanho in tamanhos:
            for plataforma in PLATAFORMAS_RESALE:
                premium = random.uniform(info["pmin"], info["pmax"])
                ask     = round(info["retail"] * premium, 2)
                bid     = round(ask * random.uniform(0.88, 0.96), 2)
                last    = round(random.uniform(bid, ask), 2)
                rows.append({
                    "snapshot_id":              f"RSL-{data.strftime('%Y%m%d')}-{sku}-{tamanho}-{plataforma}",
                    "snapshot_ts":              ts,
                    "plataforma":               plataforma,
                    "external_product_id":      resale_external_id(sku),
                    "sku":                      None,
                    "marca":                    info["marca"],
                    "categoria":                info["categoria"],
                    "colorway":                 "N/A",
                    "tamanho":                  tamanho,
                    "condicao":                 random.choice(["new", "new", "new", "used"]),
                    "pais_vendedor":            random.choice(["US", "UK", "DE", "FR", "PT", "JP"]),
                    "currency":                 "USD" if plataforma in ("stockx", "goat") else "EUR",
                    "autenticidade_verificada": random.random() > 0.05,
                    "ask_price":                ask,
                    "bid_price":                bid,
                    "last_sale_price":          last,
                    "retail_price":             float(info["retail"]),
                    "premium_pct":              round((ask / info["retail"] - 1) * 100, 1),
                    "num_asks":                 random.randint(1, 80),
                    "num_bids":                 random.randint(1, 50),
                    "num_vendas_30d":           random.randint(0, 200),
                    "deadline_ask_dias":        random.randint(1, 30),
                    "volatilidade_30d":         round(random.uniform(2.0, 25.0), 2),
                })
    return rows


HASHTAGS_POOL = [
    "#sneakers", "#streetwear", "#hype", "#kicks", "#urbanedge",
    "#newbalance", "#jordan", "#yeezy", "#supreme", "#grailed",
    "#sneakerhead", "#kicksoftheday", "#shoegame", "#freshkicks",
    "#sneakernews", "#nicekicks", "#adidas", "#offwhite",
    "#stoneisland", "#arcteryx", "#samba", "#dunk",
    "#portugal", "#lisboa", "#streetstyle", "#hypebeast",
]


def gerar_posts_sociais(data: date, n_posts: int) -> list:
    rows = []
    for i in range(n_posts):
        hora      = random.randint(6, 23)
        ts        = datetime.combine(data, datetime.min.time()).replace(
                        hour=hora, minute=random.randint(0, 59),
                        tzinfo=timezone.utc).isoformat()
        sku       = random.choice(SKUS_SOCIAL)
        sku_field = sku if random.random() > 0.15 else None
        marca = None
        if sku_field and sku_field in PRODUTOS_RESALE:
            marca = PRODUTOS_RESALE[sku_field]["marca"]

        sentimento    = random.choices(["positivo", "neutro", "negativo"], weights=[60, 25, 15])[0]
        plataforma    = random.choices(PLATAFORMAS_SOCIAL, weights=[35, 30, 15, 12, 8])[0]
        is_influencer = random.random() < 0.08
        followers     = random.randint(50_000, 2_000_000) if is_influencer else random.randint(100, 50_000)
        likes         = int(followers * random.uniform(0.02, 0.15)) if is_influencer else random.randint(0, 3_000)
        views         = likes * random.randint(3, 20) if plataforma in ("tiktok", "youtube") else 0
        saves         = int(likes * random.uniform(0.1, 0.4)) if plataforma == "instagram" else 0
        hashtags      = random.sample(HASHTAGS_POOL, k=random.randint(2, 6))

        rows.append({
            "post_id":          f"POST-{data.strftime('%Y%m%d')}-{i:05d}-{random.randint(100,999)}",
            "plataforma":       plataforma,
            "timestamp":        ts,
            "sku_mencionado":   sku_field,
            "marca_mencionada": marca,
            "sentiment":        sentimento,
            "hashtags":         hashtags,
            "texto":            None,
            "texto_snippet":    f"[sim] {sku_field or 'hype'} | {sentimento} | {plataforma}",
            "nome_produto_mencionado": None,
            "sku_ground_truth": None,
            "lingua":           random.choices(["pt", "en", "es", "fr"], weights=[40, 35, 15, 10])[0],
            "pais_utilizador":  random.choices(["PT", "BR", "US", "UK", "ES"], weights=[35, 20, 20, 15, 10])[0],
            "likes":            likes,
            "shares":           int(likes * random.uniform(0.05, 0.20)),
            "comments":         int(likes * random.uniform(0.03, 0.12)),
            "saves":            saves,
            "views":            views,
            "user_followers":   followers,
            "is_influencer":    is_influencer,
            "is_verified":      is_influencer and random.random() > 0.3,
            "tem_link_produto": random.random() < 0.12,
        })
    return rows


def gerar_movimentos_stock(data: date) -> list:
    """Gera movimentos de stock históricos para um dia.
    Simula entradas de reabastecimento (manhã) e saídas de vendas (dia).
    """
    lojas = ["Lisboa-Chiado", "Porto-Bonfim", "Braga-Centro", "Guimaraes-Centro"]
    rows  = []
    id_base = int(data.strftime("%Y%m%d")) * 100000

    for i, sku in enumerate(SKUS_LOJA):
        for loja_idx, loja in enumerate(lojas):
            id_prefix = id_base + i * 100 + loja_idx * 20
            # Entrada de reabastecimento (nem sempre acontece)
            if random.random() < 0.15:
                qty = random.randint(10, 50)
                rows.append({
                    "id":             id_prefix + 1,
                    "sku":            sku,
                    "loja":           loja,
                    "quantidade":     qty,
                    "tipo_movimento": "entrada",
                    "referencia":     None,
                    "timestamp_mov":  datetime.combine(data, datetime.min.time()).replace(
                                          hour=8, minute=random.randint(0, 59),
                                          tzinfo=timezone.utc).isoformat(),
                    "__op":           "r",
                    "__ts_ms":        0,
                    "__deleted":      "false",
                })
            # Saídas de vendas (baseadas no peso do SKU)
            info = PRODUTOS_LOJA[sku]
            n_vendas = random.randint(0, max(1, info["peso"] // 2))
            for j in range(n_vendas):
                qty = random.randint(1, 3)
                txn = f"SEED-{data.strftime('%Y%m%d')}-{sku}-{loja[:3]}-{j:03d}"
                rows.append({
                    "id":             id_prefix + 2 + j,
                    "sku":            sku,
                    "loja":           loja,
                    "quantidade":     -qty,
                    "tipo_movimento": "saida",
                    "referencia":     txn,
                    "timestamp_mov":  datetime.combine(data, datetime.min.time()).replace(
                                          hour=random.randint(10, 21),
                                          minute=random.randint(0, 59),
                                          tzinfo=timezone.utc).isoformat(),
                    "__op":           "r",
                    "__ts_ms":        0,
                    "__deleted":      "false",
                })
    return rows


# ── Funções de escrita Bronze ─────────────────────────────────────────────────

def carregar_vendas_historicas(spark: SparkSession, dias: int):
    """Lê vendas do PostgreSQL via JDBC e escreve em iceberg.bronze.vendas_cdc."""
    data_inicio, data_fim = intervalo_historico(dias)
    print(f"[Seed Bronze] A ler vendas do PostgreSQL via JDBC ({data_inicio}..{data_fim})...")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    tabela_ja_existia = tabela_existe(spark, "iceberg.bronze.vendas_cdc")
    spark.sql(DDL_VENDAS_CDC)
    try:
        spark.sql("ALTER TABLE iceberg.bronze.vendas_cdc ADD COLUMN produto_id STRING")
    except Exception:
        pass

    total = 0
    for bloco_inicio, bloco_fim, _ in iter_blocos_datas(dias):
        query = (
            f"SELECT *, 'r' AS __op, 0 AS __ts_ms, 'false' AS __deleted "
            f"FROM vendas WHERE data_venda BETWEEN '{bloco_inicio}' AND '{bloco_fim}'"
        )
        if SAMPLE_ROWS_PER_TABLE > 0:
            query = f"{query} ORDER BY data_venda, transaction_id LIMIT {SAMPLE_ROWS_PER_TABLE}"

        df = (
            spark.read.format("jdbc")
            .option("url",      POSTGRES_JDBC)
            .option("user",     POSTGRES_USER)
            .option("password", POSTGRES_PASS)
            .option("dbtable",  f"({query}) AS v")
            .option("driver",   "org.postgresql.Driver")
            .load()
            .withColumn("data_venda", date_format(col("data_venda"), "yyyy-MM-dd"))
            .withColumn("produto_id", col("produto_id").cast("string"))
            .withColumn("criado_em", col("criado_em").cast("string"))
            .withColumn("ingested_at", current_timestamp())
            .select(
                "transaction_id", "data_venda", "loja", "produto_id", "sku",
                "cliente_id", "quantidade", "preco_unitario", "desconto_pct",
                "total", "metodo_pag", "canal", "criado_em", "__op", "__ts_ms",
                "__deleted", "ingested_at",
            )
        )

        if tabela_ja_existia:
            existentes = (
                spark.table("iceberg.bronze.vendas_cdc")
                .filter(col("data_venda").between(lit(bloco_inicio), lit(bloco_fim)))
                .select("transaction_id")
                .distinct()
            )
            df = df.join(existentes, "transaction_id", "left_anti")

        n = df.count()
        if n == 0:
            continue

        (
            df
            .repartition(4, col("data_venda"))
            .writeTo("iceberg.bronze.vendas_cdc")
            .append()
        )
        total += n
        print(f"  [bloco] vendas_cdc {bloco_inicio}..{bloco_fim}: {n} linhas escritas")

    print(f"[Seed Bronze] vendas_cdc: {total} linhas escritas.")


def carregar_clientes_historicos(spark: SparkSession):
    """Lê clientes do PostgreSQL via JDBC e escreve em iceberg.bronze.clientes_cdc."""
    print("[Seed Bronze] A ler clientes do PostgreSQL via JDBC...")

    query = "SELECT *, 'r' AS __op, 0 AS __ts_ms, 'false' AS __deleted FROM clientes"
    if SAMPLE_ROWS_PER_TABLE > 0:
        query = f"{query} ORDER BY cliente_id LIMIT {SAMPLE_ROWS_PER_TABLE}"

    df = (
        spark.read.format("jdbc")
        .option("url",      POSTGRES_JDBC)
        .option("user",     POSTGRES_USER)
        .option("password", POSTGRES_PASS)
        .option("dbtable",  f"({query}) AS c")
        .option("driver",   "org.postgresql.Driver")
        .load()
        .withColumn("criado_em", col("criado_em").cast("string"))
        .withColumn("ingested_at", current_timestamp())
        .select(
            "cliente_id", "nome", "email", "segmento", "cidade",
            "criado_em", "__op", "__ts_ms", "__deleted", "ingested_at",
        )
    )

    if tabela_existe(spark, "iceberg.bronze.clientes_cdc"):
        existentes = spark.table("iceberg.bronze.clientes_cdc").select("cliente_id").distinct()
        df = df.join(existentes, "cliente_id", "left_anti")

    n = df.count()
    print(f"[Seed Bronze] {n} clientes lidos. A escrever em iceberg.bronze.clientes_cdc...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_CLIENTES_CDC)
    df.writeTo("iceberg.bronze.clientes_cdc").append()
    print(f"[Seed Bronze] clientes_cdc: {n} linhas escritas.")


def carregar_produtos_historicos(spark: SparkSession):
    """Lê o catálogo operacional do PostgreSQL para a Bronze."""
    print("[Seed Bronze] A ler produtos do PostgreSQL via JDBC...")

    query = (
        "SELECT *, 'r' AS __op, 0 AS __ts_ms, 'false' AS __deleted "
        "FROM produtos"
    )
    if SAMPLE_ROWS_PER_TABLE > 0:
        query = f"{query} ORDER BY sku LIMIT {SAMPLE_ROWS_PER_TABLE}"

    df = (
        spark.read.format("jdbc")
        .option("url",      POSTGRES_JDBC)
        .option("user",     POSTGRES_USER)
        .option("password", POSTGRES_PASS)
        .option("dbtable",  f"({query}) AS p")
        .option("driver",   "org.postgresql.Driver")
        .load()
        .withColumn("produto_id", col("produto_id").cast("string"))
        .withColumn("criado_em", col("criado_em").cast("string"))
        .withColumn("atualizado_em", col("atualizado_em").cast("string"))
        .withColumn("ingested_at", current_timestamp())
        .select(
            "produto_id", "sku", "nome", "categoria", "subcategoria", "marca",
            "preco_base", "stock_atual", "ativo", "criado_em", "atualizado_em",
            "__op", "__ts_ms", "__deleted", "ingested_at",
        )
    )

    if tabela_existe(spark, "iceberg.bronze.produtos_cdc"):
        existentes = spark.table("iceberg.bronze.produtos_cdc").select("sku").distinct()
        df = df.join(existentes, "sku", "left_anti")

    n = df.count()
    print(f"[Seed Bronze] {n} produtos lidos. A escrever em iceberg.bronze.produtos_cdc...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_PRODUTOS_CDC)
    df.writeTo("iceberg.bronze.produtos_cdc").append()
    print(f"[Seed Bronze] produtos_cdc: {n} linhas escritas.")


def carregar_resale_historico(spark: SparkSession, dias: int):
    """Gera snapshots de resale em blocos e escreve por append.

    Em cargas finais, fazer MERGE por dia cria milhares de commits Iceberg.
    Como o seed histórico é corrido após limpeza do lago, append por blocos é
    mais simples e muito mais rápido.
    """
    print(f"[Seed Bronze] A gerar {dias} dias de snapshots de resale...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_RESALE)
    for ddl in [
        "ALTER TABLE iceberg.bronze.resale_prices ADD COLUMN external_product_id STRING",
        "ALTER TABLE iceberg.bronze.resale_prices ADD COLUMN currency STRING",
    ]:
        try:
            spark.sql(ddl)
        except Exception:
            pass

    total = 0
    for data_de, data_ate, bloco_datas in iter_blocos_datas(dias):
        rows_bloco = []
        for data in bloco_datas:
            rows_bloco.extend(limitar_rows(gerar_snapshot_resale(data), "resale_prices"))

        append_rows_bulk(
            spark,
            "iceberg.bronze.resale_prices",
            rows_bloco,
            SCHEMA_RESALE,
            f"resale_prices {data_de}..{data_ate}",
            repartition_col="snapshot_ts",
        )
        total += len(rows_bloco)

    print(f"[Seed Bronze] resale_prices: {total} linhas totais escritas.")


def carregar_social_historico(spark: SparkSession, dias: int):
    """Gera posts sociais em blocos e escreve por append."""
    print(f"[Seed Bronze] A gerar {dias} dias de posts sociais...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_SOCIAL)

    total = 0
    for data_de, data_ate, bloco_datas in iter_blocos_datas(dias):
        rows_bloco = []
        for data in bloco_datas:
            random.seed(f"social-{data.isoformat()}")
            dia_sem = data.weekday()
            n_posts = random.randint(800, 1400) if dia_sem >= 5 else random.randint(400, 800)
            if SAMPLE_ROWS_PER_TABLE > 0:
                n_posts = SAMPLE_ROWS_PER_TABLE
            rows_bloco.extend(gerar_posts_sociais(data, n_posts))

        append_rows_bulk(
            spark,
            "iceberg.bronze.social_posts",
            rows_bloco,
            SCHEMA_SOCIAL,
            f"social_posts {data_de}..{data_ate}",
            repartition_col="timestamp",
        )
        total += len(rows_bloco)

    print(f"[Seed Bronze] social_posts: {total} linhas totais escritas.")


def carregar_stock_historico(spark: SparkSession, dias: int):
    """Gera movimentos de stock históricos em blocos.

    Necessário para que o silver_stock tenha histórico desde o arranque
    — sem este seed, a Silver de stock estaria vazia nos primeiros dias.
    """
    print(f"[Seed Bronze] A gerar {dias} dias de movimentos de stock...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_STOCK_CDC)

    total = 0
    for data_de, data_ate, bloco_datas in iter_blocos_datas(dias):
        rows_bloco = []
        for data in bloco_datas:
            rows_bloco.extend(limitar_rows(gerar_movimentos_stock(data), "stock_cdc"))

        append_rows_bulk(
            spark,
            "iceberg.bronze.stock_cdc",
            rows_bloco,
            SCHEMA_STOCK,
            f"stock_cdc {data_de}..{data_ate}",
            repartition_col="timestamp_mov",
        )
        total += len(rows_bloco)

    print(f"[Seed Bronze] stock_cdc: {total} linhas totais escritas.")


def main(dias: int = 30):
    spark = build_spark("UrbanEdge-Seed-Bronze-Historico")
    print(f"\n{'='*60}")
    print(f"  SEED BRONZE HISTÓRICO — {dias} dias até {DATA_FIM}")
    print(f"{'='*60}\n")

    carregar_vendas_historicas(spark, dias)
    carregar_clientes_historicos(spark)
    carregar_produtos_historicos(spark)
    carregar_resale_historico(spark, dias)
    carregar_social_historico(spark, dias)
    carregar_stock_historico(spark, dias)

    print(f"\n[Seed Bronze] Concluído. {dias} dias de histórico no lago de dados.")
    spark.stop()


if __name__ == "__main__":
    # FIX: import argparse removido daqui — já está no topo do ficheiro
    parser = argparse.ArgumentParser()
    parser.add_argument("--dias", type=int, default=30)
    args = parser.parse_args()
    main(dias=args.dias)
