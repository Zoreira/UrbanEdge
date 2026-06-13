"""
lakehouse/processing/gold/silver_para_gold.py
==================================================================================
  Modelo dimensional expandido:
    FACTS:
      facto_vendas_diarias         — enriquecida com margem estimada, ticket médio
      facto_tendencias_produto     — sinais de hype/procura por produto/dia
      facto_previsoes_procura      — mantida se ja existir; criada pelo job ML
      facto_stock_diario           — snapshot diário de stock por SKU+loja
      facto_social_produto_diario  — métricas sociais por SKU+dia (desnormalizada para BI)

    DIMENSÕES:
      dimensao_produto — expandida: marca, categoria, subcategoria,
                       combinacao_cores, preco_retalho, faixa_preco,
                       tipo_produto, nivel_hype
      dimensao_loja   — expandida: cidade, regiao, tipo_canal, area_m2,
                       longitude, latitude aproximadas
      dimensao_tempo  — expandida: trimestre, estacao, feriado, semana_mes,
                       nome_dia, nome_mes
      dimensao_cliente — atributos descritivos do cliente
      dimensao_marca — marca, origem, nivel_marca e segmento_marca

  Correções:
    - stock_acumulado calculado corretamente com seed inicial de 100 unidades
    - facto_previsoes_procura lida de forma segura (tabela pode não existir)
    - dimensao_tempo passa a ser conformada por todas as datas dos factos Gold
    - Todos os campos de data com Arrow desativado
"""

import argparse, os, sys
from pyspark.sql import SparkSession, DataFrame
from pyspark import StorageLevel
from pyspark.sql.functions import (
    broadcast, col, avg, sum as spark_sum, count, countDistinct, lit,
    current_timestamp, current_date, year, month, dayofweek, quarter,
    weekofyear, lag, when, round as spark_round, coalesce,
    dayofmonth, date_format, max as spark_max, min as spark_min,
    expr, dense_rank, datediff,
)
from pyspark.sql.window import Window

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from catalogo import PRODUTOS_LOJA, PRODUTOS_RESALE, SKUS_SOCIAL
from spark_config_helper import build_spark


def escrever_gold(spark: SparkSession, df: DataFrame, tabela: str):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.gold")
    df_cached = df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        n = df_cached.count()
        if n < 10_000:
            df_out = df_cached.coalesce(1)
        else:
            particoes = max(1, int(os.getenv("GOLD_WRITE_PARTITIONS", "4")))
            df_out = df_cached.coalesce(particoes)
        # FIX: mergeSchema=true acumulava colunas de schemas antigos do schema,
        # causando colunas duplicadas/obsoletas nas tabelas Gold.
        # createOrReplace() sem mergeSchema substitui o schema limpo em cada run.
        df_out.writeTo(tabela).createOrReplace()
    finally:
        df_cached.unpersist()
    print(f"[Gold] {tabela} — {n} linhas.")


def preparar_escrita_gold_particionada(
    df: DataFrame,
    particao_data: str | None,
    chaves: list[str],
) -> DataFrame:
    """Agrupa a escrita por particao para evitar demasiados writers Parquet abertos."""
    if not particao_data or particao_data not in df.columns:
        return df

    particoes = max(1, int(os.getenv("GOLD_WRITE_PARTITIONS", "32")))
    ordenacao = [particao_data] + [
        c for c in chaves
        if c != particao_data and c in df.columns
    ]
    return (
        df
        .repartition(particoes, col(particao_data))
        .sortWithinPartitions(*ordenacao)
    )


def escrever_merge_gold(
    spark: SparkSession,
    df: DataFrame,
    tabela: str,
    chaves: list[str],
    particao_data: str | None = None,
):
    """Escrita idempotente para facts acumulativas por snapshot/evento."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.gold")
    df_cached = df.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        n = df_cached.count()
        if not tabela_existe(spark, tabela):
            df_write = preparar_escrita_gold_particionada(df_cached, particao_data, chaves)
            writer = (
                df_write.writeTo(tabela)
                .using("iceberg")
                .option("fanout-enabled", "false")
                .tableProperty("write.spark.fanout.enabled", "false")
                .tableProperty("write.distribution-mode", "hash")
                .tableProperty("write.target-file-size-bytes", "134217728")
            )
            if particao_data and particao_data in df_cached.columns:
                writer = writer.partitionedBy(particao_data)
            writer.create()
            print(f"[Gold] {tabela} — {n} linhas criadas.")
            return

        view_name = "_gold_merge_" + tabela.split(".")[-1]
        df_cached.createOrReplaceTempView(view_name)
        cols = df_cached.columns
        cond = " AND ".join([f"t.{c} <=> s.{c}" for c in chaves])
        update = ", ".join([f"t.{c} = s.{c}" for c in cols if c not in chaves])
        insert_cols = ", ".join(cols)
        insert_vals = ", ".join([f"s.{c}" for c in cols])
        spark.sql(f"""
            MERGE INTO {tabela} t
            USING {view_name} s
               ON {cond}
            WHEN MATCHED THEN UPDATE SET {update}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """)
    finally:
        df_cached.unpersist()
    print(f"[Gold] {tabela} — {n} linhas em merge acumulativo.")


def adicionar_sk_sequencial(df: DataFrame, nome_chave: str, ordenacao: list[str]) -> DataFrame:
    """Surrogate key sequencial e determinística, gerada por ordenação da dimensão."""
    w = Window.orderBy(*[col(c).asc_nulls_last() for c in ordenacao])
    return df.withColumn(nome_chave, dense_rank().over(w).cast("bigint"))


def tabela_existe(spark: SparkSession, tabela: str) -> bool:
    try:
        spark.table(tabela).limit(1).count()
        return True
    except Exception:
        return False


def sql_string(valor) -> str:
    return "'" + str(valor).replace("'", "''") + "'"


def limpar_skus_fora_dim_produto(spark: SparkSession, tabela: str, coluna_data: str):
    """Remove resíduos de execuções falhadas com SKUs fora da dimensão de produto."""
    data_ref = os.getenv("DATA_PROCESSO")
    if not data_ref or not tabela_existe(spark, tabela):
        return

    try:
        dim_skus = (
            spark.table("iceberg.gold.dimensao_produto")
            .filter(col("registo_atual") == lit(True))
            .select("sku")
            .distinct()
        )
        invalidos = [
            row["sku"]
            for row in (
                spark.table(tabela)
                .filter(col(coluna_data).cast("date") == lit(data_ref).cast("date"))
                .select("sku")
                .filter(col("sku").isNotNull())
                .distinct()
                .join(broadcast(dim_skus), "sku", "left_anti")
                .collect()
            )
        ]
        if not invalidos:
            return

        valores = ", ".join(sql_string(sku) for sku in invalidos)
        spark.sql(f"""
            DELETE FROM {tabela}
            WHERE CAST({coluna_data} AS DATE) = DATE '{data_ref}'
              AND sku IN ({valores})
        """)
        print(
            f"[Gold] {tabela}: removidos {len(invalidos)} SKU(s) sem dimensao_produto "
            f"em {data_ref}."
        )
    except Exception as e:
        print(f"[Gold] Aviso: não foi possível limpar SKUs sem dimensão em {tabela}: {e}")


def chave_data(data_col):
    """SK sequencial para datas, 1..N conforme o calendário materializado."""
    return dense_rank().over(Window.orderBy(data_col.cast("date").asc_nulls_last())).cast("bigint")


def construir_base_lojas(spark: SparkSession) -> DataFrame:
    lojas = [
        ("lisboa-chiado",    "Lisboa",    "Lisboa",  "PT", "fisica",  250,  -9.1398, 38.7109),
        ("porto-bonfim",     "Porto",     "Porto",   "PT", "fisica",  180,  -8.6159, 41.1425),
        ("braga-centro",     "Braga",     "Braga",   "PT", "fisica",  150,  -8.4265, 41.5454),
        ("guimaraes-centro", "Guimarães", "Braga",   "PT", "fisica",  120,  -8.2927, 41.4426),
        ("online",           "Online",    "Nacional","PT", "online",  0,     0.0,     0.0),
    ]
    vals = ", ".join([
        f"('{s}','{c}','{r}','{p}','{t}',{a},{lng},{lat})"
        for s,c,r,p,t,a,lng,lat in lojas
    ])
    return spark.sql(f"""
        SELECT col1 as loja, col2 as cidade, col3 as regiao, col4 as pais,
               col5 as tipo_canal, col6 as area_m2, col7 as longitude, col8 as latitude
        FROM VALUES {vals}
    """)


def inferir_marca_sku(sku: str) -> str:
    prefixos = [
        ("LV-", "Louis Vuitton"),
        ("GUCCI-", "Gucci"),
        ("DIOR-", "Dior"),
        ("PRADA-", "Prada"),
        ("BALENCIAGA-", "Balenciaga"),
        ("NB-", "New Balance"),
        ("NEW-BALANCE-", "New Balance"),
        ("NIKE-", "Nike"),
        ("DUNK-", "Nike"),
        ("AF1-", "Nike"),
        ("AJ", "Jordan"),
        ("YZY-", "Adidas"),
        ("ADIDAS-", "Adidas"),
        ("ASICS-", "ASICS"),
        ("HOKA-", "Hoka"),
        ("ONCLOUD-", "On"),
        ("PALACE-", "Palace"),
        ("BAPE-", "BAPE"),
        ("STUSSY-", "Stussy"),
        ("CDG-", "CDG Play"),
        ("RHUDE-", "Rhude"),
        ("VANS-", "Vans"),
        ("CONVERSE-", "Converse"),
        ("SUP-", "Supreme"),
    ]
    for prefixo, marca in prefixos:
        if sku.startswith(prefixo):
            return marca
    return "Desconhecida"


def inferir_categoria_sku(sku: str) -> tuple[str, str, str]:
    if any(token in sku for token in ("BAG", "CAP", "BEA", "SCK")):
        return "acessorios", "acessorio", "accessory"
    if any(token in sku for token in ("TEE", "HDE", "SHRT", "TRI", "8BL", "HEART", "GAP")):
        return "apparel", "streetwear", "apparel_top"
    if any(token in sku for token in ("NORTH", "GTX", "JKT")):
        return "outerwear", "casaco", "outerwear"
    return "sneakers", "monitorizado_externo", "footwear"


# ─────────────────────────────────────────────────────────────────────────────
#  DIMENSÕES
# ─────────────────────────────────────────────────────────────────────────────

def construir_dim_produto(spark: SparkSession) -> DataFrame:
    """dimensao_produto conformada para produtos vendidos e monitorizados."""

    # Tier de hype baseado no preco e marca
    def hype_tier(marca, preco):
        preco = preco or 0
        hype_brands = {"Jordan", "Supreme", "Off-White", "Yeezy", "Adidas"}
        if marca in hype_brands and preco >= 150:
            return "ultra_hype"
        elif marca in hype_brands or preco >= 200:
            return "hype"
        elif preco >= 100:
            return "premium"
        else:
            return "standard"

    def faixa_preco(preco):
        if preco is None:
            return "desconhecido"
        if preco < 60:   return "budget"
        elif preco < 100: return "entry"
        elif preco < 150: return "mid"
        elif preco < 250: return "premium"
        else:             return "luxury"

    rows = []
    universo_skus = sorted(set(PRODUTOS_LOJA) | set(PRODUTOS_RESALE) | set(SKUS_SOCIAL))
    for sku in universo_skus:
        if sku in PRODUTOS_LOJA:
            info = PRODUTOS_LOJA[sku]
            marca = info["marca"]
            cat = info["categoria"]
            sub = info["subcategoria"]
            colw = info.get("colorway", "N/D")
            preco = float(info.get("preco")) if info.get("preco") is not None else None
            ano = int(info.get("ano")) if info.get("ano") is not None else None
        elif sku in PRODUTOS_RESALE:
            info = PRODUTOS_RESALE[sku]
            marca = info["marca"]
            cat = info["categoria"]
            sub = "mercado_secundario"
            colw = "N/D"
            preco = float(info.get("retail")) if info.get("retail") is not None else None
            ano = None
        else:
            marca = inferir_marca_sku(sku)
            cat, sub, _tipo = inferir_categoria_sku(sku)
            colw = "N/D"
            preco = None
            ano = None

        if sub in ("basketball", "lifestyle", "skate", "running", "trail", "mercado_secundario", "monitorizado_externo"):
            tipo = "footwear" if cat == "sneakers" else "produto_monitorizado"
        elif sub in ("tshirt", "hoodie", "sweatshirt", "shorts", "polo", "streetwear"):
            tipo = "apparel_top"
        elif sub in ("jacket", "hardshell", "insulated", "parka", "casaco"):
            tipo = "outerwear"
        else:
            tipo = "accessory"

        rows.append((
            sku, marca, cat, sub, colw, ano, preco,
            hype_tier(marca, preco), faixa_preco(preco), tipo,
        ))

    base = spark.createDataFrame(
        rows,
        "sku string, marca string, categoria string, subcategoria string, "
        "combinacao_cores string, ano_lancamento int, preco_retalho double, "
        "nivel_hype string, faixa_preco string, tipo_produto string",
    )

    try:
        produtos = (
            spark.table("iceberg.silver.produtos_normalizados")
            .filter(col("ativo") == True)
            .select(
                col("sku").alias("_p_sku"),
                col("marca").alias("_p_marca"),
                col("categoria").alias("_p_categoria"),
                col("subcategoria").alias("_p_subcategoria"),
                col("preco_base").alias("_p_preco_retalho"),
            )
        )
        base = (
            base.join(broadcast(produtos), base.sku == produtos._p_sku, "left")
            .withColumn("marca", coalesce(col("_p_marca"), col("marca")))
            .withColumn("categoria", coalesce(col("_p_categoria"), col("categoria")))
            .withColumn("subcategoria", coalesce(col("_p_subcategoria"), col("subcategoria")))
            .withColumn("preco_retalho", coalesce(col("_p_preco_retalho"), col("preco_retalho")))
            .drop("_p_sku", "_p_marca", "_p_categoria", "_p_subcategoria", "_p_preco_retalho")
        )
    except Exception:
        print("[Gold] silver.produtos_normalizados indisponivel; dim_produto usa catalogo estatico.")

    marca_lookup = construir_dim_marca(spark).select("marca", "chave_marca")

    return (
        base
        .join(broadcast(marca_lookup), "marca", "left")
        .transform(lambda df: adicionar_sk_sequencial(df, "chave_produto", ["sku"]))
        .select("chave_produto", "chave_marca", "sku", "marca", "categoria", "subcategoria",
                "combinacao_cores", "ano_lancamento", "preco_retalho",
                "nivel_hype", "faixa_preco", "tipo_produto")
        .withColumn("processado_em", current_timestamp())
    )


def aplicar_scd2_produto(spark: SparkSession) -> DataFrame:
    """Mantém dimensao_produto como SCD Tipo 2.

    A versão inicial fica válida desde 1900-01-01 para conseguir ligar todo o
    histórico simulado. Em runs futuras, alterações nos atributos descritivos
    fecham a versão atual e abrem uma nova versão com nova chave_produto.
    """
    tabela = "iceberg.gold.dimensao_produto"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.gold")

    atributos = [
        "chave_marca", "marca", "categoria", "subcategoria", "combinacao_cores",
        "ano_lancamento", "preco_retalho", "nivel_hype",
        "faixa_preco", "tipo_produto",
    ]
    colunas = ["chave_produto", "sku", *atributos,
               "valido_desde", "valido_ate", "registo_atual", "processado_em"]

    atual = construir_dim_produto(spark).select("sku", *atributos)
    atual.createOrReplaceTempView("_dim_produto_atual")

    existente_cols = spark.table(tabela).columns if tabela_existe(spark, tabela) else []
    reconstruir_por_integridade = False
    if existente_cols and "chave_marca" in existente_cols:
        reconstruir_por_integridade = (
            spark.table(tabela)
            .filter(col("chave_marca").isNull())
            .limit(1)
            .count() > 0
        )

    if (
        not existente_cols
        or "registo_atual" not in existente_cols
        or any(c not in existente_cols for c in colunas)
        or reconstruir_por_integridade
    ):
        if reconstruir_por_integridade:
            print(f"[Gold] {tabela}: reconstrução por integridade de chave_marca.")
        inicial = (
            atual
            .transform(lambda df: adicionar_sk_sequencial(df, "chave_produto", ["sku"]))
            .select("chave_produto", "sku", *atributos)
            .withColumn("valido_desde", lit("1900-01-01").cast("date"))
            .withColumn("valido_ate", lit(None).cast("date"))
            .withColumn("registo_atual", lit(True))
            .withColumn("processado_em", current_timestamp())
        )
        inicial.select(*colunas).writeTo(tabela).createOrReplace()
        n = inicial.count()
        print(f"[Gold] {tabela} — {n} linhas atuais (SCD2 inicial).")
        return inicial

    data_ref = os.getenv("DATA_PROCESSO")
    data_ref_sql = f"DATE '{data_ref}'" if data_ref else "current_date()"
    comparacoes = " AND ".join([f"a.{c} <=> d.{c}" for c in atributos])

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW _dim_produto_alterados AS
        SELECT a.*
        FROM _dim_produto_atual a
        JOIN {tabela} d
          ON a.sku = d.sku
         AND d.registo_atual = true
        WHERE NOT ({comparacoes})
    """)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW _dim_produto_novos AS
        SELECT a.*
        FROM _dim_produto_atual a
        LEFT JOIN {tabela} d
          ON a.sku = d.sku
         AND d.registo_atual = true
        WHERE d.sku IS NULL
        UNION
        SELECT * FROM _dim_produto_alterados
    """)

    alterados = spark.table("_dim_produto_alterados").count()
    novos = spark.table("_dim_produto_novos").count()

    if alterados:
        spark.sql(f"""
            MERGE INTO {tabela} t
            USING _dim_produto_alterados s
               ON t.sku = s.sku
              AND t.registo_atual = true
            WHEN MATCHED THEN UPDATE SET
                valido_ate = date_sub({data_ref_sql}, 1),
                registo_atual = false,
                processado_em = current_timestamp()
        """)

    if novos:
        spark.sql(f"""
            INSERT INTO {tabela} ({", ".join(colunas)})
            WITH max_key AS (
                SELECT coalesce(max(chave_produto), 0) AS max_sk FROM {tabela}
            ),
            staged AS (
                SELECT
                    row_number() OVER (ORDER BY sku) AS rn,
                    sku, {", ".join(atributos)}
                FROM _dim_produto_novos
            )
            SELECT
                max_key.max_sk + staged.rn AS chave_produto,
                staged.sku,
                {", ".join([f"staged.{c}" for c in atributos])},
                {data_ref_sql} AS valido_desde,
                CAST(NULL AS DATE) AS valido_ate,
                true AS registo_atual,
                current_timestamp() AS processado_em
            FROM staged
            CROSS JOIN max_key
        """)

    dim_atual = spark.table(tabela).filter(col("registo_atual") == True)
    print(
        f"[Gold] {tabela} — {dim_atual.count()} linhas atuais "
        f"(SCD2: {novos} novas versões, {alterados} fechadas)."
    )
    return dim_atual


def obter_dim_produto_atual(spark: SparkSession) -> DataFrame:
    tabela = "iceberg.gold.dimensao_produto"
    if tabela_existe(spark, tabela):
        dim = spark.table(tabela)
        if "registo_atual" in dim.columns:
            return dim.filter(col("registo_atual") == True)
        return dim
    return construir_dim_produto(spark)


def juntar_dim_produto_scd2(df: DataFrame, data_col: str) -> DataFrame:
    spark = df.sparkSession
    tabela = "iceberg.gold.dimensao_produto"
    dim = spark.table(tabela) if tabela_existe(spark, tabela) else construir_dim_produto(spark)
    if "valido_desde" not in dim.columns:
        return df.join(broadcast(dim.select("sku", "chave_produto")), "sku", "left")

    dim_lookup = dim.select(
        col("sku").alias("_p_sku"),
        col("chave_produto"),
        col("valido_desde"),
        col("valido_ate"),
    )
    return (
        df.join(
            broadcast(dim_lookup),
            (df.sku == dim_lookup["_p_sku"]) &
            (df[data_col].cast("date") >= dim_lookup["valido_desde"]) &
            (
                dim_lookup["valido_ate"].isNull() |
                (df[data_col].cast("date") <= dim_lookup["valido_ate"])
            ),
            "left",
        )
        .drop("_p_sku", "valido_desde", "valido_ate")
    )


def construir_dim_marca(spark: SparkSession) -> DataFrame:
    """dimensao_marca com origem e segmento de cada marca."""
    detalhes = {
        "New Balance": ("USA", "premium", "sneakers"),
        "Jordan": ("USA", "ultra_hype", "sneakers"),
        "Nike": ("USA", "premium", "sneakers"),
        "Adidas": ("Germany", "premium", "sneakers"),
        "Supreme": ("USA", "ultra_hype", "streetwear"),
        "Off-White": ("Italy", "luxury", "streetwear"),
        "Stone Island": ("Italy", "luxury", "apparel"),
        "Arc'teryx": ("Canada", "premium", "outerwear"),
        "Carhartt": ("USA", "standard", "workwear"),
        "Kith": ("USA", "hype", "streetwear"),
        "Palm Angels": ("Italy", "luxury", "streetwear"),
        "AMI Paris": ("France", "premium", "fashion"),
        "Issey Miyake": ("Japan", "luxury", "fashion"),
        "ASICS": ("Japan", "premium", "running"),
        "On": ("Switzerland", "premium", "running"),
        "Hoka": ("France", "premium", "running"),
        "Salomon": ("France", "premium", "trail"),
        "The North Face": ("USA", "premium", "outerwear"),
        "Marmot": ("USA", "premium", "outerwear"),
        "Palace": ("UK", "hype", "streetwear"),
        "BAPE": ("Japan", "hype", "streetwear"),
        "Stussy": ("USA", "hype", "streetwear"),
        "CDG Play": ("Japan", "premium", "fashion"),
        "Rhude": ("USA", "luxury", "streetwear"),
        "Vans": ("USA", "standard", "sneakers"),
        "Converse": ("USA", "standard", "sneakers"),
        "Louis Vuitton": ("France", "luxury", "fashion"),
        "Gucci": ("Italy", "luxury", "fashion"),
        "Dior": ("France", "luxury", "fashion"),
        "Prada": ("Italy", "luxury", "fashion"),
        "Balenciaga": ("France", "luxury", "fashion"),
        "Desconhecida": ("N/D", "monitorizada", "externo"),
    }
    marcas_catalogo = (
        {info["marca"] for info in PRODUTOS_LOJA.values()}
        | {info["marca"] for info in PRODUTOS_RESALE.values()}
        | {
            inferir_marca_sku(sku)
            for sku in SKUS_SOCIAL
            if sku not in PRODUTOS_LOJA and sku not in PRODUTOS_RESALE
        }
    )
    marcas = [
        (marca, *detalhes.get(marca, ("N/D", "monitorizada", "externo")))
        for marca in sorted(marcas_catalogo)
    ]
    return (
        spark.createDataFrame(
            marcas,
            "marca string, pais_origem string, nivel_marca string, segmento_marca string",
        )
        .transform(lambda df: adicionar_sk_sequencial(df, "chave_marca", ["marca"]))
        .select("chave_marca", "marca", "pais_origem", "nivel_marca", "segmento_marca")
        .withColumn("processado_em", current_timestamp())
    )


def construir_dim_loja(fact: DataFrame) -> DataFrame:
    """dimensao_loja com coordenadas aproximadas e atributos de canal."""
    spark = fact.sparkSession
    return (
        construir_base_lojas(spark)
        .transform(lambda df: adicionar_sk_sequencial(df, "chave_loja", ["loja"]))
        .select("chave_loja", "loja", "cidade", "regiao", "pais",
                "tipo_canal", "area_m2", "longitude", "latitude")
        .withColumn("processado_em", current_timestamp())
    )


def construir_dim_tempo(date_sources: list[tuple[DataFrame, str]]) -> DataFrame:
    """dimensao_tempo conformada a partir de todas as datas presentes nos factos Gold."""
    date_sources = [
        (df, date_col)
        for df, date_col in date_sources
        if df is not None and date_col in df.columns
    ]
    if not date_sources:
        raise ValueError("dimensao_tempo requer pelo menos uma fonte de datas.")

    spark = date_sources[0][0].sparkSession
    meses = {1:"Janeiro",2:"Fevereiro",3:"Março",4:"Abril",5:"Maio",6:"Junho",
             7:"Julho",8:"Agosto",9:"Setembro",10:"Outubro",11:"Novembro",12:"Dezembro"}
    dias  = {1:"Domingo",2:"Segunda",3:"Terça",4:"Quarta",5:"Quinta",6:"Sexta",7:"Sábado"}

    datas = None
    for source_df, date_col in date_sources:
        source_dates = source_df.select(col(date_col).cast("date").alias("date"))
        datas = source_dates if datas is None else datas.unionByName(source_dates)

    df = (
        datas.distinct()
        # FIX: filtra datas corrompidas pelo bug Arrow (ano 20000+)
        .filter(col("date").isNotNull())
        .filter(year(col("date")).between(2020, 2030))
        .withColumn("ano",          year(col("date")))
        .withColumn("trimestre",    quarter(col("date")))
        .withColumn("mes",          month(col("date")))
        .withColumn("semana",       weekofyear(col("date")))
        .withColumn("dia_mes",      dayofmonth(col("date")))
        .withColumn("dia_semana",   dayofweek(col("date")))
        .withColumn("fim_de_semana", col("dia_semana").isin([1, 7]))
        .withColumn("semana_mes",
            ((dayofmonth(col("date")) - 1) / 7).cast("int") + 1)
        .withColumn("estacao",
            when(col("mes").isin([12, 1, 2]), "Inverno")
            .when(col("mes").isin([3, 4, 5]),  "Primavera")
            .when(col("mes").isin([6, 7, 8]),  "Verão")
            .otherwise("Outono"))
        # Feriados PT simplificados
        .withColumn("feriado",
            when(
                (month(col("date")) == 1)  & (dayofmonth(col("date")) == 1),  True)
            .when(
                (month(col("date")) == 4)  & (dayofmonth(col("date")) == 25), True)
            .when(
                (month(col("date")) == 6)  & (dayofmonth(col("date")) == 10), True)
            .when(
                (month(col("date")) == 12) & (dayofmonth(col("date")) == 25), True)
            .otherwise(False))
    )

    # Adiciona nomes via expressão (evita UDFs Python)
    case_mes = " ".join([f"WHEN mes = {m} THEN '{n}'" for m,n in meses.items()])
    case_dia = " ".join([f"WHEN dia_semana = {d} THEN '{n}'" for d,n in dias.items()])
    df.createOrReplaceTempView("_dim_tempo_base")
    tempo = spark.sql(f"""
        SELECT date AS data, *, 
               CASE {case_mes} END as nome_mes,
               CASE {case_dia} END as nome_dia
        FROM _dim_tempo_base
    """).drop("date")
    return (
        tempo
        .withColumn("chave_data", chave_data(col("data")))
        .select("chave_data", "data", "ano", "trimestre", "mes", "semana",
                "dia_mes", "dia_semana", "fim_de_semana", "semana_mes",
                "estacao", "feriado", "nome_mes", "nome_dia")
        .withColumn("processado_em", current_timestamp())
    )


def construir_dim_cliente(spark: SparkSession) -> DataFrame:
    """dimensao_cliente com atributos descritivos, sem métricas calculadas."""
    try:
        clientes = spark.table("iceberg.silver.clientes_normalizados")
    except Exception:
        return None

    return (
        clientes
        .filter(col("cliente_id").isNotNull())
        .transform(lambda df: adicionar_sk_sequencial(df, "chave_cliente", ["cliente_id"]))
        .select(
            "chave_cliente",
            "cliente_id",
            col("segmento").alias("segmento_cliente"),
            "cidade",
            "email_hash",
            col("criado_em_ts").alias("data_criacao_cliente"),
            "ativo",
        )
        .withColumn("processado_em", current_timestamp())
    )


def aplicar_scd2_cliente(spark: SparkSession) -> DataFrame:
    """Mantém dimensao_cliente como SCD Tipo 2 para atributos descritivos."""
    tabela = "iceberg.gold.dimensao_cliente"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.gold")

    atual_base = construir_dim_cliente(spark)
    if atual_base is None:
        return None

    atributos = [
        "segmento_cliente", "cidade", "email_hash",
        "data_criacao_cliente", "ativo",
    ]
    colunas = ["chave_cliente", "cliente_id", *atributos,
               "valido_desde", "valido_ate", "registo_atual", "processado_em"]

    atual = atual_base.select("cliente_id", *atributos)
    atual.createOrReplaceTempView("_dim_cliente_atual")

    existente_cols = spark.table(tabela).columns if tabela_existe(spark, tabela) else []
    if not existente_cols or "registo_atual" not in existente_cols or any(c not in existente_cols for c in colunas):
        inicial = (
            atual
            .transform(lambda df: adicionar_sk_sequencial(df, "chave_cliente", ["cliente_id"]))
            .select("chave_cliente", "cliente_id", *atributos)
            .withColumn("valido_desde", lit("1900-01-01").cast("date"))
            .withColumn("valido_ate", lit(None).cast("date"))
            .withColumn("registo_atual", lit(True))
            .withColumn("processado_em", current_timestamp())
        )
        inicial.select(*colunas).writeTo(tabela).createOrReplace()
        n = inicial.count()
        print(f"[Gold] {tabela} — {n} linhas atuais (SCD2 inicial).")
        return inicial

    data_ref = os.getenv("DATA_PROCESSO")
    data_ref_sql = f"DATE '{data_ref}'" if data_ref else "current_date()"
    comparacoes = " AND ".join([f"a.{c} <=> d.{c}" for c in atributos])

    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW _dim_cliente_alterados AS
        SELECT a.*
        FROM _dim_cliente_atual a
        JOIN {tabela} d
          ON a.cliente_id = d.cliente_id
         AND d.registo_atual = true
        WHERE NOT ({comparacoes})
    """)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW _dim_cliente_novos AS
        SELECT a.*
        FROM _dim_cliente_atual a
        LEFT JOIN {tabela} d
          ON a.cliente_id = d.cliente_id
         AND d.registo_atual = true
        WHERE d.cliente_id IS NULL
        UNION
        SELECT * FROM _dim_cliente_alterados
    """)

    alterados = spark.table("_dim_cliente_alterados").count()
    novos = spark.table("_dim_cliente_novos").count()

    if alterados:
        spark.sql(f"""
            MERGE INTO {tabela} t
            USING _dim_cliente_alterados s
               ON t.cliente_id = s.cliente_id
              AND t.registo_atual = true
            WHEN MATCHED THEN UPDATE SET
                valido_ate = date_sub({data_ref_sql}, 1),
                registo_atual = false,
                processado_em = current_timestamp()
        """)

    if novos:
        spark.sql(f"""
            INSERT INTO {tabela} ({", ".join(colunas)})
            WITH max_key AS (
                SELECT coalesce(max(chave_cliente), 0) AS max_sk FROM {tabela}
            ),
            staged AS (
                SELECT
                    row_number() OVER (ORDER BY cliente_id) AS rn,
                    cliente_id, {", ".join(atributos)}
                FROM _dim_cliente_novos
            )
            SELECT
                max_key.max_sk + staged.rn AS chave_cliente,
                staged.cliente_id,
                {", ".join([f"staged.{c}" for c in atributos])},
                {data_ref_sql} AS valido_desde,
                CAST(NULL AS DATE) AS valido_ate,
                true AS registo_atual,
                current_timestamp() AS processado_em
            FROM staged
            CROSS JOIN max_key
        """)

    dim_atual = spark.table(tabela).filter(col("registo_atual") == True)
    print(
        f"[Gold] {tabela} — {dim_atual.count()} linhas atuais "
        f"(SCD2: {novos} novas versões, {alterados} fechadas)."
    )
    return dim_atual


def obter_dim_cliente_atual(spark: SparkSession) -> DataFrame:
    tabela = "iceberg.gold.dimensao_cliente"
    if tabela_existe(spark, tabela):
        dim = spark.table(tabela)
        if "registo_atual" in dim.columns:
            return dim.filter(col("registo_atual") == True)
        return dim
    return construir_dim_cliente(spark)


def juntar_dim_cliente_scd2(df: DataFrame, data_col: str) -> DataFrame:
    spark = df.sparkSession
    tabela = "iceberg.gold.dimensao_cliente"
    dim = spark.table(tabela) if tabela_existe(spark, tabela) else construir_dim_cliente(spark)
    if dim is None:
        return df.withColumn("chave_cliente", lit(None).cast("bigint"))
    if "valido_desde" not in dim.columns:
        return df.join(broadcast(dim.select("cliente_id", "chave_cliente")), "cliente_id", "left")

    dim_lookup = dim.select(
        col("cliente_id").alias("_c_cliente_id"),
        col("chave_cliente"),
        col("valido_desde"),
        col("valido_ate"),
    )
    return (
        df.join(
            broadcast(dim_lookup),
            (df.cliente_id == dim_lookup["_c_cliente_id"]) &
            (df[data_col].cast("date") >= dim_lookup["valido_desde"]) &
            (
                dim_lookup["valido_ate"].isNull() |
                (df[data_col].cast("date") <= dim_lookup["valido_ate"])
            ),
            "left",
        )
        .drop("_c_cliente_id", "valido_desde", "valido_ate")
    )


def construir_fact_cliente_comportamento(spark: SparkSession, dim_tempo: DataFrame) -> DataFrame:
    """Snapshot comportamental de cliente: métricas calculadas fora da dimensão."""
    try:
        vendas = spark.table("iceberg.silver.vendas_normalizadas")
    except Exception:
        return None

    data_ref = os.getenv("DATA_PROCESSO")
    data_snapshot = lit(data_ref).cast("date") if data_ref else current_date()

    comportamento = (
        vendas
        .filter(col("cliente_id").isNotNull())
        .filter(year(col("data_venda")).between(2020, 2030))
        .filter(col("data_venda") <= data_snapshot)
        .groupBy("cliente_id")
        .agg(
            spark_max("data_venda").alias("ultima_compra"),
            count("id_transacao").alias("frequencia_compras"),
            spark_sum("valor_total").alias("valor_total_compras"),
            countDistinct("data_venda").alias("dias_com_compras"),
        )
        .withColumn("data_snapshot", data_snapshot)
        .withColumn(
            "recencia_dias",
            coalesce(datediff(col("data_snapshot"), col("ultima_compra")), lit(999))
        )
        .withColumn(
            "segmento_comportamental",
            when((col("frequencia_compras") >= 10) & (col("valor_total_compras") >= 1000), "vip")
            .when((col("frequencia_compras") >= 5) | (col("valor_total_compras") >= 500), "regular_ativo")
            .when(col("recencia_dias") > 60, "inativo")
            .otherwise("regular")
        )
        .withColumn(
            "ticket_medio_cliente",
            spark_round(col("valor_total_compras") / col("frequencia_compras"), 2)
        )
        .transform(lambda df: juntar_dim_cliente_scd2(df, "data_snapshot"))
        .transform(lambda df: juntar_dim_tempo(df, dim_tempo, "data_snapshot"))
        .select(
            "chave_data", "chave_cliente", "cliente_id", "data_snapshot",
            "ultima_compra", "frequencia_compras", "valor_total_compras",
            "dias_com_compras", "recencia_dias", "segmento_comportamental",
            "ticket_medio_cliente",
        )
        .withColumn("processado_em", current_timestamp())
    )
    return comportamento


# ─────────────────────────────────────────────────────────────────────────────
#  FACTS
# ─────────────────────────────────────────────────────────────────────────────

def juntar_dim_tempo(df: DataFrame, dim_tempo: DataFrame, data_col: str, chave_col: str = "chave_data") -> DataFrame:
    lookup = dim_tempo.select(
        col("data").alias("_data_dim"),
        col("chave_data").alias(chave_col),
    )
    return df.join(broadcast(lookup), df[data_col] == lookup["_data_dim"], "left").drop("_data_dim")


def construir_fact_vendas_diarias(spark: SparkSession, dim_tempo: DataFrame) -> DataFrame:
    """facto_vendas_diarias com margem estimada e ticket médio."""
    fact = spark.table("iceberg.silver.vendas_normalizadas")

    # FIX: filtra datas corrompidas pelo bug Arrow antes de agregar
    fact = fact.filter(year(col("data_venda")).between(2020, 2030))

    # Custo estimado (60-70% do preco de venda — margem típica streetwear)
    fact = (
        fact.groupBy("data_venda", "sku", "loja")
        .agg(
            spark_sum("valor_total").alias("receita"),
            spark_sum("quantidade").alias("unidades_vendidas"),
            count("id_transacao").alias("numero_transacoes"),
            avg("desconto_pct").alias("desconto_medio"),
            avg("preco_unitario").alias("preco_unitario_medio"),
            spark_sum(col("valor_total") * 0.35).alias("margem_bruta_estimada"),
        )
        .withColumn("ticket_medio",
            spark_round(col("receita") / col("numero_transacoes"), 2))
        .withColumn("margem_pct_estimada",
            spark_round(col("margem_bruta_estimada") / col("receita") * 100, 1))
    )

    dim_loja = construir_dim_loja(fact).select("loja", "chave_loja")

    return (
        fact
        .transform(lambda df: juntar_dim_produto_scd2(df, "data_venda"))
        .join(broadcast(dim_loja), "loja", "left")
        .transform(lambda df: juntar_dim_tempo(df, dim_tempo, "data_venda"))
        .withColumn("processado_em", current_timestamp())
    )


def construir_fact_tendencias_produto(spark: SparkSession, fact_vendas_diarias: DataFrame, dim_tempo: DataFrame) -> DataFrame:
    """facto_tendencias_produto ao grao produto/dia.

    As métricas sociais e de revenda existem naturalmente ao nível produto/dia.
    Agregar antes de calcular tendências evita repetir menções, alcance e premium
    por cada loja que vendeu o produto nesse dia.
    """
    vendas = (
        fact_vendas_diarias
        .groupBy("data_venda", "sku")
        .agg(
            spark_sum("unidades_vendidas").alias("procura_observada"),
            spark_sum("numero_transacoes").alias("numero_transacoes"),
            countDistinct("loja").alias("numero_lojas_ativas"),
        )
    )

    fontes_chave = [vendas.select("data_venda", "sku")]

    social = None
    try:
        social = (
            spark.table("iceberg.silver.sentimento_social_diario")
            .select(
                col("data_publicacao").alias("data_venda"),
                "sku",
                "pontuacao_media_sentimento",
                "total_mencoes",
                "envolvimento_medio",
                "publicacoes_influenciadores",
                "alcance_influenciadores",
                "total_visualizacoes",
                "publicacoes_com_ligacao_produto",
                "muito_positivo_pct",
                "positivo_pct",
                "neutro_pct",
                "negativo_pct",
                "muito_negativo_pct",
            )
        )
        fontes_chave.append(social.select("data_venda", "sku"))
    except Exception:
        pass

    resale = None
    try:
        resale = (
            spark.table("iceberg.silver.precos_revenda_diarios")
            .groupBy(col("data_preco").alias("data_venda"), "sku")
            .agg(
                avg("preco_ultima_venda_medio_eur").alias("preco_medio_revenda_eur"),
                avg("premium_medio_pct").alias("premium_revenda_pct_origem"),
                spark_max("premium_maximo_pct").alias("premium_maximo_revenda"),
                avg("volatilidade_media_30d").alias("volatilidade_revenda"),
            )
        )
        fontes_chave.append(resale.select("data_venda", "sku"))
    except Exception:
        pass

    stock = None
    try:
        stock = (
            spark.table("iceberg.silver.stock_diario")
            .groupBy(col("data_stock").alias("data_venda"), "sku")
            .agg(
                spark_sum("delta_stock_dia").alias("delta_stock_dia"),
                spark_sum("total_saidas").alias("total_saidas"),
                spark_sum("total_entradas").alias("total_entradas"),
            )
        )
        fontes_chave.append(stock.select("data_venda", "sku"))
    except Exception:
        pass

    keys = fontes_chave[0]
    for df_keys in fontes_chave[1:]:
        keys = keys.unionByName(df_keys)
    keys = keys.distinct()

    base = (
        keys
        .join(vendas, ["data_venda", "sku"], "left")
        .transform(lambda df: juntar_dim_produto_scd2(df, "data_venda"))
        .filter(col("chave_produto").isNotNull())
        .transform(lambda df: juntar_dim_tempo(df, dim_tempo, "data_venda"))
    )
    if social is not None:
        base = base.join(social, ["data_venda", "sku"], "left")
    else:
        for c, t in [("pontuacao_media_sentimento","double"),("total_mencoes","long"),
                     ("envolvimento_medio","double"),("publicacoes_influenciadores","long"),
                     ("alcance_influenciadores","long"),("total_visualizacoes","long"),
                     ("publicacoes_com_ligacao_produto","long"),("muito_positivo_pct","double"),
                     ("positivo_pct","double"),("neutro_pct","double"),("negativo_pct","double"),
                     ("muito_negativo_pct","double")]:
            base = base.withColumn(c, lit(None).cast(t))
    if resale is not None:
        base = base.join(resale, ["data_venda", "sku"], "left")
    else:
        for c, t in [("preco_medio_revenda_eur","double"),("premium_revenda_pct_origem","double"),
                     ("premium_maximo_revenda","double"),("volatilidade_revenda","double")]:
            base = base.withColumn(c, lit(None).cast(t))
    if stock is not None:
        base = base.join(stock, ["data_venda", "sku"], "left")
    else:
        for c, t in [("delta_stock_dia","long"),("total_saidas","long"),("total_entradas","long")]:
            base = base.withColumn(c, lit(None).cast(t))

    base = (
        base
        .withColumn("procura_observada", coalesce(col("procura_observada"), lit(0)))
        .withColumn("numero_transacoes", coalesce(col("numero_transacoes"), lit(0)))
        .withColumn("numero_lojas_ativas", coalesce(col("numero_lojas_ativas"), lit(0)))
        .withColumn("total_mencoes", coalesce(col("total_mencoes"), lit(0)))
        .withColumn("total_visualizacoes", coalesce(col("total_visualizacoes"), lit(0)))
        .withColumn("publicacoes_influenciadores", coalesce(col("publicacoes_influenciadores"), lit(0)))
        .withColumn("alcance_influenciadores", coalesce(col("alcance_influenciadores"), lit(0)))
        .withColumn("publicacoes_com_ligacao_produto", coalesce(col("publicacoes_com_ligacao_produto"), lit(0)))
        .withColumn("delta_stock_dia", coalesce(col("delta_stock_dia"), lit(0)))
        .withColumn("total_saidas", coalesce(col("total_saidas"), lit(0)))
        .withColumn("total_entradas", coalesce(col("total_entradas"), lit(0)))
        .withColumn("classe_sentimento",
            when(col("pontuacao_media_sentimento") >= lit(0.75), lit("muito_positivo"))
            .when(col("pontuacao_media_sentimento") >= lit(0.25), lit("positivo"))
            .when(col("pontuacao_media_sentimento") <= lit(-0.75), lit("muito_negativo"))
            .when(col("pontuacao_media_sentimento") <= lit(-0.25), lit("negativo"))
            .otherwise(lit("neutro")))
    )

    w = Window.partitionBy("sku").orderBy("data_venda")
    w_stock = Window.partitionBy("sku").orderBy("data_venda").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    # Stock inicial estimado = 100 unidades por SKU em cada uma das 5 lojas/canais.
    STOCK_INICIAL_PRODUTO = 500

    return (
        base
        .withColumn("procura_7d_atras", lag("procura_observada", 7).over(w))
        .withColumn("taxa_crescimento_procura_7d",
            when(col("procura_7d_atras") > 0,
                 spark_round((col("procura_observada") - col("procura_7d_atras"))
                             / col("procura_7d_atras") * 100, 2)
            ).otherwise(lit(None)))
        .withColumn("_crescimento_anterior", lag("taxa_crescimento_procura_7d", 1).over(w))
        .withColumn("aceleracao_procura",
            spark_round(col("taxa_crescimento_procura_7d") - col("_crescimento_anterior"), 2))
        .withColumn("premium_revenda_pct", col("premium_revenda_pct_origem"))
        # Buzz score: usa score contínuo + peso extra para influencers + resale
        .withColumn("indice_interesse_social",
            spark_round(
                coalesce(col("pontuacao_media_sentimento"), lit(0)) * 60
                + coalesce(col("total_mencoes"), lit(0)) * 0.4
                + coalesce(col("premium_revenda_pct"), lit(0)) * 0.3
                + coalesce(col("alcance_influenciadores"), lit(0)) / 100000.0 * 2.0,
                1))
        # Stock acumulado agregado ao nível produto.
        .withColumn("stock_acumulado",
            STOCK_INICIAL_PRODUTO + spark_sum(coalesce(col("delta_stock_dia"), lit(0))).over(w_stock))
        .withColumn("stock_critico",
            when(
                (col("stock_acumulado") < 50) &
                (col("taxa_crescimento_procura_7d") > 10),
                True
            ).otherwise(False))
        .withColumn("velocidade_esgotamento",
            when(col("stock_acumulado") > 0,
                 spark_round(col("procura_observada") / col("stock_acumulado") * 100, 1)
            ).otherwise(lit(None)))
        .withColumn("processado_em", current_timestamp())
        .select("chave_data","chave_produto","data_venda","sku",
                "procura_observada","numero_transacoes","numero_lojas_ativas",
                "pontuacao_media_sentimento","classe_sentimento","total_mencoes","envolvimento_medio",
                "publicacoes_influenciadores","alcance_influenciadores","total_visualizacoes",
                "publicacoes_com_ligacao_produto",
                "muito_positivo_pct","positivo_pct","neutro_pct","negativo_pct","muito_negativo_pct",
                "preco_medio_revenda_eur","premium_revenda_pct","premium_maximo_revenda","volatilidade_revenda",
                "indice_interesse_social","taxa_crescimento_procura_7d","aceleracao_procura",
                "stock_acumulado","stock_critico","velocidade_esgotamento",
                "processado_em")
    )


def construir_fact_stock_diario(spark: SparkSession, dim_tempo: DataFrame) -> DataFrame:
    """
    facto_stock_diario
    Stock estimado por SKU+loja+dia para análise de inventário.
    Calcula stock acumulado desde o seed inicial (100 unidades).
    """
    try:
        stock = spark.table("iceberg.silver.stock_diario")
    except Exception:
        return None

    STOCK_INICIAL = 100
    w = Window.partitionBy("sku", "loja").orderBy("data_stock").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    base_lojas = construir_base_lojas(spark)
    dim_loja = (
        adicionar_sk_sequencial(base_lojas, "chave_loja", ["loja"])
        .select("loja", "chave_loja")
    )

    return (
        stock
        .transform(lambda df: juntar_dim_produto_scd2(df, "data_stock"))
        .join(broadcast(dim_loja), "loja", "left")
        .transform(lambda df: juntar_dim_tempo(df, dim_tempo, "data_stock"))
        .withColumn("stock_estimado",
            STOCK_INICIAL + spark_sum(coalesce(col("delta_stock_dia"), lit(0))).over(w))
        .withColumn("cobertura_dias",
            when(col("total_saidas") > 0,
                 spark_round(col("stock_estimado") / col("total_saidas"), 1))
            .otherwise(lit(None)))
        .withColumn("taxa_rotacao",
            when(col("stock_estimado") > 0,
                 spark_round(col("total_saidas") / col("stock_estimado") * 100, 2))
            .otherwise(lit(None)))
        .withColumn("alerta_reabastecimento",
            when(col("stock_estimado") < 10, "CRITICO")
            .when(col("stock_estimado") < 25, "BAIXO")
            .when(col("stock_estimado") < 50, "MODERADO")
            .otherwise("OK"))
        .withColumn("processado_em", current_timestamp())
    )


def construir_fact_social_produto_diario(spark: SparkSession, dim_tempo: DataFrame) -> DataFrame:
    """
    facto_social_produto_diario, desnormalizada para Power BI
    Métricas sociais por SKU+dia prontas para dashboard direto.
    """
    try:
        social = spark.table("iceberg.silver.sentimento_social_diario")
        produto = (
            spark.table("iceberg.gold.dimensao_produto")
            if tabela_existe(spark, "iceberg.gold.dimensao_produto")
            else obter_dim_produto_atual(spark)
        )
    except Exception:
        return None

    if "valido_desde" in produto.columns:
        produto_lookup = produto.select(
            col("sku").alias("_p_sku"), "chave_produto", "marca", "categoria",
            "nivel_hype", "faixa_preco", "valido_desde", "valido_ate",
        )
        social = (
            social.join(
                broadcast(produto_lookup),
                (social.sku == produto_lookup["_p_sku"]) &
                (social.data_publicacao.cast("date") >= produto_lookup["valido_desde"]) &
                (
                    produto_lookup["valido_ate"].isNull() |
                    (social.data_publicacao.cast("date") <= produto_lookup["valido_ate"])
                ),
                "left",
            )
            .drop("_p_sku", "valido_desde", "valido_ate")
        )
    else:
        social = social.join(
            broadcast(produto.select("sku","chave_produto","marca","categoria","nivel_hype","faixa_preco")),
            "sku", "left"
        )

    return (
        social
        .filter(col("chave_produto").isNotNull())
        .transform(lambda df: juntar_dim_tempo(df, dim_tempo, "data_publicacao"))
        .withColumn("indice_hype",
            spark_round(
                coalesce(col("pontuacao_media_sentimento"), lit(0)) * 40
                + coalesce(col("total_mencoes"), lit(0)) * 0.3
                + coalesce(col("alcance_influenciadores"), lit(0)) / 50000.0,
                1))
        .withColumn("indice_viralidade",
            spark_round(
                coalesce(col("publicacoes_influenciadores"), lit(0)) * 5.0
                + coalesce(col("publicacoes_com_ligacao_produto"), lit(0)) * 3.0
                + coalesce(col("total_visualizacoes"), lit(0)) / 10000.0,
                1))
        .withColumn("processado_em", current_timestamp())
    )


def atualizar_resale_metrics(spark: SparkSession):
    try:
        fact   = spark.table("iceberg.gold.facto_tendencias_produto")
        resale = spark.table("iceberg.silver.precos_revenda_diarios")
    except Exception as e:
        print(f"[Gold] Tabelas não existem: {e}")
        return
    resale_agg = (
        resale.groupBy("sku","data_preco")
        .agg(avg("preco_ultima_venda_medio_eur").alias("preco_medio_revenda_novo"),
             avg("premium_medio_pct").alias("premium_novo"))
        .select(
            col("sku").alias("_r_sku"),
            col("data_preco").alias("_r_data_preco"),
            "preco_medio_revenda_novo",
            "premium_novo",
        )
    )
    fact_updated = (
        fact.join(resale_agg,
                  (fact.sku == resale_agg._r_sku) & (fact.data_venda == resale_agg._r_data_preco), "left")
        .withColumn("preco_medio_revenda_eur",
            coalesce(col("preco_medio_revenda_novo"), col("preco_medio_revenda_eur")))
        .withColumn("premium_revenda_pct",
            coalesce(col("premium_novo"), col("premium_revenda_pct")))
        .drop("_r_sku", "_r_data_preco")
        .drop("preco_medio_revenda_novo").drop("premium_novo")
        .withColumn("processado_em", current_timestamp())
    )
    escrever_merge_gold(
        spark,
        fact_updated,
        "iceberg.gold.facto_tendencias_produto",
        ["data_venda", "sku"],
        particao_data="data_venda",
    )
    print("[Gold] premium_revenda_pct atualizado.")


def main(only_resale_metrics: bool = False):
    """
    Entry point do pipeline Silver → Gold.

    Implementação simplificada: remove e-commerce silo, IoT e clickstream.
    Mantém o valor analítico central: vendas, tendências, stock, social, previsões.
    """
    spark = build_spark("UrbanEdge-Silver-Gold")

    if only_resale_metrics:
        atualizar_resale_metrics(spark)
        spark.stop()
        return

    print("[Silver→Gold] A construir modelo dimensional...")

    # A dimensao_tempo é construída antes das facts para fornecer SKs sequenciais
    # consistentes desde 1 em todas as tabelas Gold.
    fontes_tempo_silver = []
    try:
        fontes_tempo_silver.append((spark.table("iceberg.silver.vendas_normalizadas"), "data_venda"))
    except Exception:
        pass
    try:
        fontes_tempo_silver.append((spark.table("iceberg.silver.stock_diario"), "data_stock"))
    except Exception:
        pass
    try:
        fontes_tempo_silver.append((spark.table("iceberg.silver.sentimento_social_diario"), "data_publicacao"))
    except Exception:
        pass
    try:
        fontes_tempo_silver.append((spark.table("iceberg.gold.facto_previsoes_procura"), "data_prevista"))
    except Exception:
        pass
    data_ref = os.getenv("DATA_PROCESSO")
    if data_ref:
        fontes_tempo_silver.append((spark.sql(f"SELECT DATE '{data_ref}' AS data_snapshot"), "data_snapshot"))
    dim_tempo = construir_dim_tempo(fontes_tempo_silver)

    # SCD Tipo 2: a dimensão de produto tem de existir antes dos factos,
    # porque os factos guardam a chave_produto válida para a data analisada.
    dim_produto = aplicar_scd2_produto(spark)
    dim_cliente = aplicar_scd2_cliente(spark)

    # ── Facts principais ───────────────────────────────────────────────────────
    fact_v = construir_fact_vendas_diarias(spark, dim_tempo)
    escrever_merge_gold(
        spark,
        fact_v,
        "iceberg.gold.facto_vendas_diarias",
        ["data_venda", "sku", "loja"],
        particao_data="data_venda",
    )

    fact_t = construir_fact_tendencias_produto(spark, fact_v, dim_tempo)
    escrever_merge_gold(
        spark,
        fact_t,
        "iceberg.gold.facto_tendencias_produto",
        ["data_venda", "sku"],
        particao_data="data_venda",
    )
    limpar_skus_fora_dim_produto(spark, "iceberg.gold.facto_tendencias_produto", "data_venda")

    # ── Facts opcionais (só se a tabela Silver existir) ───────────────────────
    fact_stock = construir_fact_stock_diario(spark, dim_tempo)
    if fact_stock is not None:
        escrever_merge_gold(
            spark,
            fact_stock,
            "iceberg.gold.facto_stock_diario",
            ["data_stock", "sku", "loja"],
            particao_data="data_stock",
        )
    else:
        print("[Silver→Gold] facto_stock_diario: silver.stock_diario não existe — saltado")

    fact_soc = construir_fact_social_produto_diario(spark, dim_tempo)
    if fact_soc is not None:
        escrever_merge_gold(
            spark,
            fact_soc,
            "iceberg.gold.facto_social_produto_diario",
            ["data_publicacao", "sku"],
            particao_data="data_publicacao",
        )
        limpar_skus_fora_dim_produto(spark, "iceberg.gold.facto_social_produto_diario", "data_publicacao")
    else:
        print("[Silver→Gold] facto_social_produto_diario: silver.sentimento_social_diario não existe — saltado")

    fact_cli = construir_fact_cliente_comportamento(spark, dim_tempo)
    if fact_cli is not None:
        escrever_merge_gold(
            spark,
            fact_cli,
            "iceberg.gold.facto_cliente_comportamento",
            ["data_snapshot", "cliente_id"],
            particao_data="data_snapshot",
        )
    else:
        print("[Silver→Gold] facto_cliente_comportamento: clientes/vendas Silver indisponíveis — saltado")

    # facto_previsoes_procura é gerada pelo trend_forecast.py — não tocar aqui
    try:
        fp = spark.table("iceberg.gold.facto_previsoes_procura")
        print(f"[Silver→Gold] facto_previsoes_procura já existe ({fp.count()} linhas) — mantida.")
    except Exception:
        print("[Silver→Gold] facto_previsoes_procura não existe ainda — será criada pelo trend_forecast.")

    # ── Dimensões ──────────────────────────────────────────────────────────────
    escrever_gold(spark, dim_tempo, "iceberg.gold.dimensao_tempo")

    escrever_gold(spark, construir_dim_marca(spark),   "iceberg.gold.dimensao_marca")

    try:
        escrever_gold(spark, construir_dim_loja(fact_v), "iceberg.gold.dimensao_loja")
    except Exception as e:
        print(f"[Silver→Gold] dimensao_loja: {e}")

    print()
    print("[Silver→Gold] Modelo dimensional concluído.")
    print("  FACTOS (6): facto_vendas_diarias, facto_tendencias_produto, facto_stock_diario,")
    print("              facto_social_produto_diario, facto_cliente_comportamento, facto_previsoes_procura")
    print("  DIMENSOES (5): dimensao_produto, dimensao_marca, dimensao_loja, dimensao_tempo, dimensao_cliente")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--only-resale-metrics", action="store_true")
    args = parser.parse_args()
    main(only_resale_metrics=args.only_resale_metrics)
