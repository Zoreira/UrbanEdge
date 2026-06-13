"""
lakehouse/processing/silver/bronze_para_silver_social.py
======================================================================================
  Substituição do carregamento direto do modelo HuggingFace por chamadas
  HTTP ao serviço enrichment-api (container FastAPI dedicado).

PORQUÊ SERVIÇO EXTERNO:
    - O modelo RoBERTa (~500MB) não precisa de estar no Spark Dockerfile
    - O container enrichment-api carrega o modelo uma vez e fica
      em memória — sem overhead de carregamento por cada run do pipeline
    - O Spark faz HTTP calls simples, sem dependência de torch/transformers
    - Fallback automático para keywords se o serviço não estiver disponível

  FLUXO:
    bronze.social_posts
        ↓
    modo pequeno: Pandas/API para demonstrar enriquecimento textual
    modo grande: agregação Spark usando sentimento já presente na Bronze
        ↓
    agregação por SKU+dia
        ↓
    silver.sentimento_social_diario
"""

import os
import re
import sys
import requests
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    broadcast, col, avg, count, sum as spark_sum, when,
    to_date, current_timestamp, lit, coalesce, lower,
    row_number,
)
from pyspark.sql.window import Window
sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from catalogo import SKUS_SOCIAL
from spark_config_helper import build_spark

ENRICHMENT_API = os.getenv("ENRICHMENT_API_URL", "http://enrichment-api:8090")
SENTIMENT_API = os.getenv("SENTIMENT_API_URL", ENRICHMENT_API)
DATA_PROCESSO = os.getenv("DATA_PROCESSO")
DIAS_HISTORICO = int(os.getenv("DIAS_HISTORICO") or "0")
MAX_PANDAS_SOCIAL_ROWS = int(os.getenv("MAX_PANDAS_SOCIAL_ROWS") or "50000")
SOCIAL_SENTIMENT_MODE = os.getenv("SOCIAL_SENTIMENT_MODE", "auto").lower()
SOCIAL_API_BATCH_SIZE = int(os.getenv("SOCIAL_API_BATCH_SIZE") or "512")
SOCIAL_API_MAX_ROWS = int(os.getenv("SOCIAL_API_MAX_ROWS") or "5000")
SOCIAL_BATCH_DIAS = int(os.getenv("SOCIAL_BATCH_DIAS") or "180")
SOCIAL_WRITE_PARTITIONS = int(os.getenv("SOCIAL_WRITE_PARTITIONS") or "16")
SOCIAL_API_UNLOAD_AFTER = os.getenv(
    "SOCIAL_API_UNLOAD_AFTER",
    "true",
).lower() in {"1", "true", "yes", "sim"}
SOCIAL_FORCE_DATE_FILTER = os.getenv(
    "SOCIAL_FORCE_DATE_FILTER",
    "false",
).lower() in {"1", "true", "yes", "sim"}

# ── Dicionário de aliases SKU → keywords (lowercase) ─────────────────────────
SKU_KEYWORDS = {
    "NB550-WHT":   ["new balance 550 white", "nb 550 white", "550 white"],
    "NB550-GRY":   ["new balance 550 grey", "nb 550 grey", "550 grey", "550 beige"],
    "NB550-NAV":   ["new balance 550 navy", "nb 550 navy", "550 navy"],
    "NB550":       ["new balance 550", "nb 550", "550"],
    "NB574-NVY":   ["new balance 574 navy", "nb 574 navy"],
    "NB574-GRN":   ["new balance 574 green", "nb 574 green"],
    "NB574":       ["new balance 574", "nb 574"],
    "NB327-MSH":   ["new balance 327 mushroom", "327 mushroom"],
    "NB327-BLK":   ["new balance 327 black", "327 black"],
    "NB327":       ["new balance 327", "nb 327"],
    "NB2002-BG":   ["2002r beige", "new balance 2002r beige", "nb 2002 beige"],
    "NB2002-GRN":  ["2002r green", "2002r rain", "rain cloud"],
    "NB2002-WHT":  ["2002r white", "2002r silver"],
    "NB2002":      ["new balance 2002", "nb 2002", "2002r"],
    "NB1906-SLV":  ["1906r silver", "1906r metallic"],
    "NB1906-GRY":  ["1906r grey", "new balance 1906"],
    "NB9060-BLK":  ["9060 black", "9060 gum"],
    "NB9060-SLT":  ["9060 slate", "9060 blue"],
    "NB9060":      ["new balance 9060", "nb 9060", "9060"],
    "AJ1-CHI":     ["jordan 1 chicago", "air jordan 1 chicago", "chicago 1s", "aj1 chicago"],
    "AJ1-BRD":     ["jordan 1 bred", "air jordan 1 bred", "bred 1s", "aj1 bred"],
    "AJ1-UNC":     ["jordan 1 unc", "unc 1s", "aj1 unc"],
    "AJ1-MOC":     ["jordan 1 mocha", "aj1 mocha"],
    "AJ1-LGHT":    ["jordan 1 light smoke", "light smoke grey"],
    "AJ1":         ["air jordan 1", "jordan 1", "aj1"],
    "AJ4-WHT":     ["jordan 4 white cement", "white cement 4", "aj4 white cement"],
    "AJ4-BLK":     ["jordan 4 black cat", "black cat 4", "aj4 black cat"],
    "AJ4-PINE":    ["jordan 4 pine green", "pine green 4", "aj4 pine"],
    "AJ4":         ["air jordan 4", "jordan 4", "aj4"],
    "AJ11-CLG":    ["jordan 11 concord", "concord 11s"],
    "AJ3-FIRE":    ["jordan 3 fire red", "fire red 3"],
    "YZY-350-ZBR": ["yeezy 350 zebra", "yeezy zebra", "350 zebra"],
    "YZY-350-CRM": ["yeezy 350 cream", "triple white yeezy", "350 cream"],
    "YZY-350-BLK": ["yeezy 350 carbon", "yeezy 350 black", "carbon yeezy"],
    "YZY-350":     ["yeezy 350", "adidas yeezy 350"],
    "YZY-700-MG":  ["yeezy 700 mauve"],
    "YZY-700-WV3": ["yeezy 700 v3", "yeezy 700 azael"],
    "YZY-700":     ["yeezy 700"],
    "YZY-500-BLB": ["yeezy 500 blush"],
    "YZY-500-UTL": ["yeezy 500 utility", "yeezy 500 black"],
    "YZY-500":     ["yeezy 500"],
    "YZY-FOAM-MX": ["yeezy foam runner", "foam runner", "yeezy foam"],
    "YZY-SLIDE":   ["yeezy slide", "adidas yeezy slide"],
    "SB-DUNK-PGN": ["sb dunk pigeon", "pigeon dunk", "dunk pigeon"],
    "SB-DUNK-JAD": ["sb dunk jade", "dunk jade"],
    "SB-DUNK-PRO": ["sb dunk pro", "sb dunk classic"],
    "DUNK-PND-PR": ["dunk panda", "panda dunk", "dunk low panda", "nike dunk panda"],
    "DUNK-UNC":    ["dunk unc", "dunk low unc"],
    "DUNK-TRF-GN": ["dunk trefoil", "dunk green"],
    "AF1-WHT":     ["air force 1 white", "af1 white", "force 1 white"],
    "AF1-BLK":     ["air force 1 black", "af1 black"],
    "AF1":         ["air force 1", "af1", "airforce1"],
    "AM90-GRY":    ["air max 90 smoke", "air max 90 grey", "am90 grey"],
    "SAMBA-WHT":   ["samba white", "samba og white", "adidas samba white"],
    "SAMBA-BLK":   ["samba black", "samba og black", "adidas samba black"],
    "SAMBA-GUM":   ["samba gum", "gum sole samba"],
    "SAMBA":       ["adidas samba", "samba og", "samba"],
    "GAZELLE-GRN": ["gazelle green", "gazelle indoor green"],
    "GAZELLE-BLU": ["gazelle blue", "gazelle indoor blue"],
    "GAZELLE":     ["adidas gazelle", "gazelle indoor", "gazelle"],
    "CAMPUS-WHT":  ["campus white", "campus 00s white"],
    "CAMPUS-BLK":  ["campus black", "campus 00s black"],
    "CAMPUS":      ["adidas campus", "campus 00s"],
    "ASICS-GEL9":  ["asics gel nimbus", "gel-nimbus", "asics grey cream"],
    "ASICS-NIMB":  ["asics nimbus midnight"],
    "ASICS":       ["asics gel", "asics running"],
    "ONCLOUD-7":   ["on cloud 7", "on running cloud"],
    "HOKA-CLF3":   ["hoka clifton"],
    "HOKA-BNB3":   ["hoka bondi"],
    "SALOMON-XT6": ["salomon xt-6", "salomon xt6"],
    "SALOMON-XT4": ["salomon xt-4", "salomon xt4", "salomon vanilla"],
    "SALOMON":     ["salomon trail", "salomon"],
    "SUP-BOX-M":   ["supreme box logo", "supreme box tee m", "supreme box logo m"],
    "SUP-BOX-L":   ["supreme box logo l", "supreme tee l"],
    "SUP-BOX-S":   ["supreme box tee s", "supreme tee s"],
    "SUP-HDE-BLK": ["supreme hoodie black", "supreme black hoodie"],
    "SUP-HDE-RED": ["supreme hoodie red", "supreme red hoodie"],
    "SUP-CAP-RED": ["supreme cap red", "supreme 5-panel red"],
    "SUP-CAP-BLK": ["supreme cap black", "supreme 5-panel"],
    "SUPREME":     ["supreme box logo", "supreme hoodie", "supreme tee", "supreme cap"],
    "STN-HDE-M":   ["stone island hoodie", "stone island garment"],
    "STN-JKT-M":   ["stone island jacket", "stone island nylon"],
    "STONE":       ["stone island"],
    "OW-TEE-M":    ["off-white tee", "off white diagonal tee"],
    "OW-HDE-M":    ["off-white hoodie", "off white quote"],
    "OW":          ["off-white", "off white virgil"],
    "CARH-BEA-M":  ["carhartt beanie black", "carhartt watch hat"],
    "CARH-BEA-L":  ["carhartt beanie brown"],
    "CARH-JKT-M":  ["carhartt jacket", "carhartt active"],
    "KITH-CRW-M":  ["kith williams", "kith crewneck", "kith crew"],
    "PALM-SHRT-M": ["palm angels shorts", "palm angels racing"],
    "AMI-PLY-M":   ["ami paris polo", "ami de coeur"],
    "ARC-GTX-M":   ["arcteryx beta gtx", "arc'teryx beta", "arcteryx hardshell"],
    "ARC-ATM-M":   ["arcteryx atom lt", "arc'teryx atom"],
    "ARC":         ["arcteryx", "arc'teryx"],
    "NF-MCM-M":    ["north face mcmurdo", "north face parka"],
    "NF":          ["north face", "the north face"],
    "MARM-THN-M":  ["marmot thindown", "marmot insulated"],
}

WORDS_POS = {"fire", "incredible", "amazing", "love", "perfect", "obsessed",
             "insane", "best", "copped", "excellent", "beautiful", "top", "🔥", "😍", "💯", "🙌"}
WORDS_NEG = {"disappointing", "overrated", "overhyped", "ugly", "bad", "hate",
             "returning", "disappointed", "dying", "lost", "just okay"}


# ── Funções de inferência ─────────────────────────────────────────────────────

def infer_sku(text: str) -> tuple:
    """Infere o SKU a partir do texto por keyword matching."""
    if not text:
        return None, "none"
    text_lower = text.lower()
    best_sku = None
    best_len = 0
    for sku, keywords in SKU_KEYWORDS.items():
        if sku not in SKUS_SOCIAL:
            continue
        for kw in keywords:
            if kw in text_lower and len(kw) > best_len:
                best_sku = sku
                best_len = len(kw)
    if best_sku:
        conf = "exact" if best_len > 10 else "partial"
        return best_sku, conf
    return None, "none"


def classify_sentiment_fallback(text: str) -> tuple:
    """Fallback: classificação por keywords — usado se a API não responder."""
    if not text:
        return "neutro", 0.5
    text_lower = text.lower()
    words  = set(text_lower.split())
    emojis = set(text)
    pos_score = len(words & WORDS_POS) + len(emojis & {"🔥", "😍", "💯", "🙌", "❤️"})
    neg_score = len(words & WORDS_NEG) + len(emojis & {"😤", "😒", "👎"})
    if pos_score > neg_score + 1:
        return ("muito_positivo" if pos_score >= 3 else "positivo"), min(0.5 + pos_score * 0.15, 0.95)
    elif neg_score > pos_score:
        return ("muito_negativo" if neg_score >= 2 else "negativo"), min(0.5 + neg_score * 0.15, 0.95)
    return "neutro", 0.5


def verificar_api_disponivel() -> bool:
    """Verifica se o serviço de sentimento está disponível antes de processar."""
    try:
        resp = requests.get(f"{SENTIMENT_API}/health", timeout=10)
        if resp.status_code == 200:
            info = resp.json()
            device = info.get("device", "?")
            if device == "not_loaded":
                print("[Silver Social] enrichment-api disponível — modelo será carregado no primeiro batch.")
            else:
                print(f"[Silver Social] enrichment-api disponível — device: {device}")
            return True
    except Exception as e:
        print(f"[Silver Social] enrichment-api indisponível ({e}). A usar fallback.")
    return False


def descarregar_modelo_api() -> None:
    """Pede ao serviço de enriquecimento para libertar o modelo de sentimento."""
    if not SOCIAL_API_UNLOAD_AFTER:
        return

    try:
        resp = requests.post(f"{SENTIMENT_API}/sentiment/unload", timeout=20)
        if resp.status_code == 200:
            info = resp.json()
            if info.get("unloaded"):
                print("[Silver Social] Modelo de sentimento descarregado da enrichment-api.")
            else:
                print("[Silver Social] Modelo de sentimento já não estava carregado na enrichment-api.")
        else:
            print(f"[Silver Social] Não foi possível descarregar modelo (HTTP {resp.status_code}).")
    except Exception as e:
        print(f"[Silver Social] Não foi possível descarregar modelo da enrichment-api ({e}).")


def classify_via_api(textos: list) -> list:
    """
    Chama o serviço externo de sentimento em batch.
    Fallback automático por keywords se a API falhar.
    """
    try:
        resp = requests.post(
            f"{SENTIMENT_API}/predict",
            json={"texts": textos},
            timeout=120,   # 120s para batches grandes
        )
        resp.raise_for_status()
        data = resp.json()
        return [(r["label"], r["score"]) for r in data["results"]]
    except Exception as e:
        print(f"[Silver Social] Erro na API ({e}). A usar fallback para este batch.")
        return [classify_sentiment_fallback(t) for t in textos]


def classificar_sentimento(pdf, texto_col: str, api_disponivel: bool) -> list:
    """
    Classifica sentimento de todos os textos.
    Usa a API se disponível, fallback por keywords caso contrário.
    Processa em batches configuraveis. O default 512 reduz overhead HTTP sem
    exagerar no payload enviado ao modelo CPU da enrichment-api.
    """
    textos = pdf[texto_col].fillna("").tolist()
    resultados = []
    BATCH_SIZE = max(1, SOCIAL_API_BATCH_SIZE)

    if api_disponivel:
        print(f"[Silver Social] A classificar {len(textos)} posts via API (batches de {BATCH_SIZE})...")
        for i in range(0, len(textos), BATCH_SIZE):
            batch = textos[i:i + BATCH_SIZE]
            resultados.extend(classify_via_api(batch))
            if (i // BATCH_SIZE) % 5 == 0:
                print(f"  Progresso: {min(i + BATCH_SIZE, len(textos))}/{len(textos)}")
    else:
        print(f"[Silver Social] A classificar {len(textos)} posts por keywords (fallback)...")
        resultados = [classify_sentiment_fallback(t) for t in textos]

    return resultados


DDL_SENTIMENTO_SOCIAL = """
    CREATE TABLE IF NOT EXISTS iceberg.silver.sentimento_social_diario (
        sku STRING, data_publicacao DATE,
        total_mencoes BIGINT,
        pontuacao_media_sentimento DOUBLE,
        classe_sentimento STRING,
        envolvimento_medio DOUBLE,
        taxa_envolvimento_media DOUBLE,
        total_gostos BIGINT,
        total_visualizacoes BIGINT,
        publicacoes_influenciadores BIGINT,
        alcance_influenciadores BIGINT,
        publicacoes_verificadas BIGINT,
        publicacoes_com_ligacao_produto BIGINT,
        muito_positivo_pct DOUBLE,
        positivo_pct DOUBLE,
        neutro_pct DOUBLE,
        negativo_pct DOUBLE,
        muito_negativo_pct DOUBLE,
        processado_em TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (data_publicacao)
"""

TABELA_DESTINO = "iceberg.silver.sentimento_social_diario"


def garantir_coluna(df: DataFrame, nome: str, valor_default):
    if nome in df.columns:
        return df
    return df.withColumn(nome, valor_default)


def transformar_spark_agregado(spark: SparkSession, df: DataFrame):
    """Agregação distribuída para cargas grandes.

    Evita toPandas() no histórico completo. O seed social já inclui uma coluna
    de sentimento sintético, suficiente para dashboards e para cruzamento com
    vendas/resale no cenário final.
    """
    deduplicar_posts = not (SOCIAL_SENTIMENT_MODE == "bronze" and DIAS_HISTORICO > 1)
    if "post_id" in df.columns and deduplicar_posts:
        ordem = []
        if "ingested_at" in df.columns:
            ordem.append(col("ingested_at").desc_nulls_last())
        if "timestamp" in df.columns:
            ordem.append(col("timestamp").desc_nulls_last())
        if not ordem:
            ordem.append(col("post_id"))
        w_post = Window.partitionBy("post_id").orderBy(*ordem)
        df = (
            df
            .withColumn("_rn_post", row_number().over(w_post))
            .filter(col("_rn_post") == lit(1))
            .drop("_rn_post")
        )

    for nome, default in [
        ("sku_mencionado", lit(None).cast("string")),
        ("sku_ground_truth", lit(None).cast("string")),
        ("sentiment", lit("neutro")),
        ("likes", lit(0).cast("long")),
        ("shares", lit(0).cast("long")),
        ("comments", lit(0).cast("long")),
        ("saves", lit(0).cast("long")),
        ("views", lit(0).cast("long")),
        ("user_followers", lit(0).cast("long")),
        ("is_influencer", lit(False)),
        ("is_verified", lit(False)),
        ("tem_link_produto", lit(False)),
    ]:
        df = garantir_coluna(df, nome, default)

    try:
        mapa = (
            spark.table("iceberg.reference.mapa_ids_produto")
            .filter(col("source_system") == lit("social_listening"))
            .select(
                col("source_value").alias("_source_value"),
                col("sku_canonico").alias("_sku_canonico"),
            )
        )
        mapa_gt = mapa.select(
            col("_source_value").alias("_gt_source_value"),
            col("_sku_canonico").alias("_gt_sku_canonico"),
        )
        mapa_mencionado = mapa.select(
            col("_source_value").alias("_mencionado_source_value"),
            col("_sku_canonico").alias("_mencionado_sku_canonico"),
        )
        df = (
            df
            .join(broadcast(mapa_gt), df.sku_ground_truth == mapa_gt._gt_source_value, "left")
            .join(broadcast(mapa_mencionado), df.sku_mencionado == mapa_mencionado._mencionado_source_value, "left")
        )
    except Exception:
        df = (
            df
            .withColumn("_gt_sku_canonico", lit(None).cast("string"))
            .withColumn("_mencionado_sku_canonico", lit(None).cast("string"))
        )

    try:
        skus_validos = (
            spark.table("iceberg.silver.produtos_normalizados")
            .filter(col("ativo") == lit(True))
            .select(col("sku").alias("_sku_valido"))
            .distinct()
        )
    except Exception:
        skus_validos = spark.createDataFrame(
            [(sku,) for sku in SKUS_SOCIAL],
            "_sku_valido string",
        )

    df = (
        df
        .withColumn("sku", coalesce(col("_gt_sku_canonico"), col("_mencionado_sku_canonico"), col("sku_mencionado")))
        .withColumn("post_date", to_date(col("timestamp")))
        .withColumn("_sentiment_raw", lower(coalesce(col("sentiment"), lit("neutro"))))
        .withColumn(
            "sentiment_label_base",
            when(col("_sentiment_raw").isin("muito_positivo", "very_positive"), lit("muito_positivo"))
            .when(col("_sentiment_raw").isin("positivo", "positive"), lit("positivo"))
            .when(col("_sentiment_raw").isin("negativo", "negative"), lit("negativo"))
            .when(col("_sentiment_raw").isin("muito_negativo", "very_negative"), lit("muito_negativo"))
            .otherwise(lit("neutro"))
        )
        .withColumn(
            "sentiment_num",
            when(col("sentiment_label_base") == lit("muito_positivo"), lit(1.0))
            .when(col("sentiment_label_base") == lit("positivo"), lit(0.5))
            .when(col("sentiment_label_base") == lit("negativo"), lit(-0.5))
            .when(col("sentiment_label_base") == lit("muito_negativo"), lit(-1.0))
            .otherwise(lit(0.0))
        )
        .withColumn("engagement", col("likes") + col("shares") + col("comments") + col("saves"))
        .withColumn("engagement_rate", col("likes") / (col("user_followers") + lit(1)))
        .filter(col("sku").isNotNull())
        .filter(col("post_date").isNotNull())
        .join(broadcast(skus_validos), col("sku") == col("_sku_valido"), "inner")
        .drop("_sku_valido")
    )

    total = count(lit(1))
    return (
        df
        .groupBy("sku", "post_date")
        .agg(
            total.alias("total_mencoes"),
            avg("sentiment_num").alias("pontuacao_media_sentimento"),
            avg("engagement").alias("envolvimento_medio"),
            avg("engagement_rate").alias("taxa_envolvimento_media"),
            spark_sum("likes").alias("total_gostos"),
            spark_sum("views").alias("total_visualizacoes"),
            spark_sum(when(col("is_influencer") == lit(True), lit(1)).otherwise(lit(0))).alias("publicacoes_influenciadores"),
            spark_sum(when(col("is_influencer") == lit(True), col("user_followers")).otherwise(lit(0))).alias("alcance_influenciadores"),
            spark_sum(when(col("is_verified") == lit(True), lit(1)).otherwise(lit(0))).alias("publicacoes_verificadas"),
            spark_sum(when(col("tem_link_produto") == lit(True), lit(1)).otherwise(lit(0))).alias("publicacoes_com_ligacao_produto"),
            (spark_sum(when(col("sentiment_label_base") == lit("muito_positivo"), lit(1)).otherwise(lit(0))) / total * 100).alias("muito_positivo_pct"),
            (spark_sum(when(col("sentiment_label_base") == lit("positivo"), lit(1)).otherwise(lit(0))) / total * 100).alias("positivo_pct"),
            (spark_sum(when(col("sentiment_label_base") == lit("neutro"), lit(1)).otherwise(lit(0))) / total * 100).alias("neutro_pct"),
            (spark_sum(when(col("sentiment_label_base") == lit("negativo"), lit(1)).otherwise(lit(0))) / total * 100).alias("negativo_pct"),
            (spark_sum(when(col("sentiment_label_base") == lit("muito_negativo"), lit(1)).otherwise(lit(0))) / total * 100).alias("muito_negativo_pct"),
        )
        .withColumn(
            "classe_sentimento",
            when(col("pontuacao_media_sentimento") >= lit(0.75), lit("muito_positivo"))
            .when(col("pontuacao_media_sentimento") >= lit(0.25), lit("positivo"))
            .when(col("pontuacao_media_sentimento") <= lit(-0.75), lit("muito_negativo"))
            .when(col("pontuacao_media_sentimento") <= lit(-0.25), lit("negativo"))
            .otherwise(lit("neutro"))
        )
        .select(
            col("sku"), col("post_date").alias("data_publicacao"),
            "total_mencoes", "pontuacao_media_sentimento",
            "classe_sentimento", "envolvimento_medio", "taxa_envolvimento_media",
            "total_gostos", "total_visualizacoes", "publicacoes_influenciadores", "alcance_influenciadores",
            "publicacoes_verificadas", "publicacoes_com_ligacao_produto", "muito_positivo_pct",
            "positivo_pct", "neutro_pct", "negativo_pct", "muito_negativo_pct",
        )
        .withColumn("processado_em", current_timestamp())
    )


def transformar(
    spark: SparkSession,
    api_disponivel: bool,
    data_inicio: str | None = None,
    data_fim: str | None = None,
):
    try:
        df = spark.table("iceberg.bronze.social_posts")
    except Exception:
        print("[Silver Social] iceberg.bronze.social_posts não existe — a saltar.")
        return None

    if data_inicio and data_fim:
        df = (
            df
            .filter(col("timestamp").substr(1, 10).between(data_inicio, data_fim))
            .withColumn("_post_date_filter", to_date(col("timestamp")))
            .filter(col("_post_date_filter").between(lit(data_inicio), lit(data_fim)))
            .drop("_post_date_filter")
        )
    elif DATA_PROCESSO and (SOCIAL_FORCE_DATE_FILTER or DIAS_HISTORICO <= 1):
        df = (
            df
            .withColumn("_post_date_filter", to_date(col("timestamp")))
            .filter(col("_post_date_filter") == lit(DATA_PROCESSO))
            .drop("_post_date_filter")
        )

    # FIX: df.count() fazia um full scan para decidir o caminho Pandas vs Spark,
    # o que com histórico de 30 dias (milhões de linhas) era muito caro.
    # Substituído por limit(threshold+1).count() — para em cuanto confirma
    # que o volume excede o limite, sem escanear toda a tabela.
    n_estimado = df.limit(MAX_PANDAS_SOCIAL_ROWS + 1).count()
    if n_estimado == 0:
        return None
    if SOCIAL_SENTIMENT_MODE == "bronze":
        return transformar_spark_agregado(spark, df)

    if (data_inicio and data_fim) or n_estimado > MAX_PANDAS_SOCIAL_ROWS or n_estimado > SOCIAL_API_MAX_ROWS:
        return transformar_spark_agregado(spark, df)

    print("[Silver Social] A converter para Pandas para inferência...")
    pdf = df.toPandas()
    if pdf.empty:
        return None

    print(f"[Silver Social] {len(pdf)} posts a processar...")

    try:
        social_map_rows = (
            spark.table("iceberg.reference.mapa_ids_produto")
            .filter(col("source_system") == lit("social_listening"))
            .select("source_value", "sku_canonico")
            .collect()
        )
        social_map = {
            row["source_value"]: row["sku_canonico"]
            for row in social_map_rows
        }
    except Exception:
        social_map = {}

    try:
        skus_validos = {
            row["sku"]
            for row in (
                spark.table("iceberg.silver.produtos_normalizados")
                .filter(col("ativo") == lit(True))
                .select("sku")
                .distinct()
                .collect()
            )
        }
    except Exception:
        skus_validos = set(SKUS_SOCIAL)

    # ── 1. Inferir SKU ────────────────────────────────────────────────────────
    if "texto" in pdf.columns:
        pdf["sku_inferred"]   = pdf["texto"].apply(lambda t: infer_sku(str(t) if t else "")[0])
        pdf["sku_confidence"] = pdf["texto"].apply(lambda t: infer_sku(str(t) if t else "")[1])

        if "sku_ground_truth" in pdf.columns:
            validacao = pdf[pdf["sku_ground_truth"].notna() & pdf["sku_inferred"].notna()]
            if len(validacao) > 0:
                accuracy = (validacao["sku_ground_truth"] == validacao["sku_inferred"]).mean() * 100
                print(f"[Silver Social] Acuracia inferencia SKU vs ground_truth: {accuracy:.1f}%")

        if "sku_mencionado" in pdf.columns:
            declarado = pdf["sku_mencionado"].map(social_map).fillna(pdf["sku_mencionado"])
            if "sku_ground_truth" in pdf.columns:
                ground_truth = pdf["sku_ground_truth"].map(social_map).fillna(pdf["sku_ground_truth"])
                pdf["sku"] = ground_truth.fillna(declarado).fillna(pdf["sku_inferred"])
            else:
                pdf["sku"] = declarado.fillna(pdf["sku_inferred"])
        else:
            if "sku_ground_truth" in pdf.columns:
                ground_truth = pdf["sku_ground_truth"].map(social_map).fillna(pdf["sku_ground_truth"])
                pdf["sku"] = ground_truth.fillna(pdf["sku_inferred"])
            else:
                pdf["sku"] = pdf["sku_inferred"]
    elif "sku_mencionado" in pdf.columns:
        pdf["sku"] = pdf["sku_mencionado"].map(social_map).fillna(pdf["sku_mencionado"])
    elif "sku_ground_truth" in pdf.columns:
        pdf["sku"] = pdf["sku_ground_truth"].map(social_map).fillna(pdf["sku_ground_truth"])
    else:
        pdf["sku"] = None

    pdf = pdf[pdf["sku"].notna()]
    pdf["sku"] = pdf["sku"].astype(str).str.strip().str.upper()
    pdf = pdf[pdf["sku"].isin(skus_validos)]
    if pdf.empty:
        print("[Silver Social] Nenhum post com SKU identificado.")
        return None

    # ── 2. Classificar sentimento via API (ou fallback) ───────────────────────
    texto_col = "texto" if "texto" in pdf.columns else "texto_snippet"
    if SOCIAL_SENTIMENT_MODE == "auto" and "sentiment" in pdf.columns:
        # Em bootstrap histórico os posts já trazem sentimento sintético.
        # Usá-lo evita inferência cara sem perder sinal analítico para BI.
        preenchidos = pdf["sentiment"].notna().mean()
        if preenchidos >= 0.95 and "sku_ground_truth" in pdf.columns and pdf["sku_ground_truth"].isna().mean() >= 0.95:
            print("[Silver Social] Modo auto: sentimento sintético da Bronze detetado; sem chamada à API.")
            resultados = [
                (str(v) if v else "neutro", 0.5)
                for v in pdf["sentiment"].fillna("neutro").tolist()
            ]
        else:
            resultados = classificar_sentimento(pdf, texto_col, api_disponivel)
    else:
        resultados = classificar_sentimento(pdf, texto_col, api_disponivel)

    pdf["sentiment_label"] = [r[0] for r in resultados]
    pdf["sentiment_score"]  = [r[1] for r in resultados]

    SCORE_MAP = {"muito_positivo": 1.0, "positivo": 0.5, "neutro": 0.0,
                 "negativo": -0.5, "muito_negativo": -1.0}
    pdf["sentiment_num"] = pdf["sentiment_label"].map(SCORE_MAP).fillna(0.0)

    # ── 3. Engagement rate ────────────────────────────────────────────────────
    followers_col = "user_followers" if "user_followers" in pdf.columns else None
    if followers_col:
        pdf["engagement_rate"] = pdf["likes"] / (pdf[followers_col] + 1)
    else:
        pdf["engagement_rate"] = 0.0

    if "saves" not in pdf.columns:
        pdf["saves"] = 0
    pdf["engagement"] = pdf["likes"] + pdf["shares"] + pdf["comments"] + pdf["saves"]

    # ── 4. Data ───────────────────────────────────────────────────────────────
    import pandas as pd
    ts_col = "timestamp" if "timestamp" in pdf.columns else "post_date"
    pdf["post_date"] = pd.to_datetime(pdf[ts_col], errors="coerce", utc=True).dt.date

    # ── 5. Agregação por SKU + dia ────────────────────────────────────────────
    def pct(group, label):
        return (group["sentiment_label"] == label).sum() / len(group) * 100

    agg_rows = []
    for (sku, post_date), group in pdf.groupby(["sku", "post_date"]):
        n = len(group)
        inf_mask = group.get("is_influencer", pd.Series([False]*n)).fillna(False)
        ver_mask = group.get("is_verified",   pd.Series([False]*n)).fillna(False)
        lnk_mask = group.get("tem_link_produto", pd.Series([False]*n)).fillna(False)
        label_counts  = group["sentiment_label"].value_counts()
        dominant_label = label_counts.idxmax() if len(label_counts) > 0 else "neutro"

        agg_rows.append({
            "sku":                  sku,
            "data_publicacao":      post_date,
            "total_mencoes":        n,
            "pontuacao_media_sentimento": round(group["sentiment_num"].mean(), 4),
            "classe_sentimento":    dominant_label,
            "envolvimento_medio":   round(group["engagement"].mean(), 2),
            "taxa_envolvimento_media": round(group["engagement_rate"].mean(), 6),
            "total_gostos":         int(group["likes"].sum()),
            "total_visualizacoes":  int(group.get("views", pd.Series([0]*n)).fillna(0).sum()),
            "publicacoes_influenciadores": int(inf_mask.sum()),
            "alcance_influenciadores": int(group.loc[inf_mask, followers_col].sum() if followers_col else 0),
            "publicacoes_verificadas": int(ver_mask.sum()),
            "publicacoes_com_ligacao_produto": int(lnk_mask.sum()),
            "muito_positivo_pct":   round(pct(group, "muito_positivo"), 2),
            "positivo_pct":         round(pct(group, "positivo"), 2),
            "neutro_pct":           round(pct(group, "neutro"), 2),
            "negativo_pct":         round(pct(group, "negativo"), 2),
            "muito_negativo_pct":   round(pct(group, "muito_negativo"), 2),
        })

    result_pdf = pd.DataFrame(agg_rows)
    print(f"[Silver Social] {len(result_pdf)} linhas agregadas "
          f"({result_pdf['sku'].nunique()} SKUs, {result_pdf['data_publicacao'].nunique()} dias).")

    from pyspark.sql import Row
    from datetime import date
    rows = [
        Row(
            sku=str(r["sku"]),
            data_publicacao=r["data_publicacao"] if isinstance(r["data_publicacao"], date) else None,
            total_mencoes=int(r["total_mencoes"]),
            pontuacao_media_sentimento=float(r["pontuacao_media_sentimento"]),
            classe_sentimento=str(r["classe_sentimento"]),
            envolvimento_medio=float(r["envolvimento_medio"]),
            taxa_envolvimento_media=float(r["taxa_envolvimento_media"]),
            total_gostos=int(r["total_gostos"]),
            total_visualizacoes=int(r["total_visualizacoes"]),
            publicacoes_influenciadores=int(r["publicacoes_influenciadores"]),
            alcance_influenciadores=int(r["alcance_influenciadores"]),
            publicacoes_verificadas=int(r["publicacoes_verificadas"]),
            publicacoes_com_ligacao_produto=int(r["publicacoes_com_ligacao_produto"]),
            muito_positivo_pct=float(r["muito_positivo_pct"]),
            positivo_pct=float(r["positivo_pct"]),
            neutro_pct=float(r["neutro_pct"]),
            negativo_pct=float(r["negativo_pct"]),
            muito_negativo_pct=float(r["muito_negativo_pct"]),
        )
        for _, r in result_pdf.iterrows()
        if r["data_publicacao"] is not None and r["sku"] is not None
    ]
    if not rows:
        return None

    return spark.createDataFrame(rows).withColumn("processado_em", current_timestamp())


def iter_blocos_historico():
    if not DATA_PROCESSO or DIAS_HISTORICO <= 1:
        yield None, None
        return

    data_fim = datetime.strptime(DATA_PROCESSO, "%Y-%m-%d").date()
    data_inicio = data_fim - timedelta(days=DIAS_HISTORICO - 1)
    atual = data_inicio
    while atual <= data_fim:
        bloco_fim = min(atual + timedelta(days=SOCIAL_BATCH_DIAS - 1), data_fim)
        yield atual.isoformat(), bloco_fim.isoformat()
        atual = bloco_fim + timedelta(days=1)


def main():
    spark = build_spark("UrbanEdge-Bronze-Silver-Social")

    # No bootstrap, o histórico sintético já traz sentimento na Bronze.
    # Evita healthcheck/chamadas ao modelo quando SOCIAL_SENTIMENT_MODE=bronze.
    api_disponivel = False
    if SOCIAL_SENTIMENT_MODE != "bronze":
        api_disponivel = verificar_api_disponivel()

    print("[Bronze→Silver Social] A processar posts...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    spark.sql(DDL_SENTIMENTO_SOCIAL)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    try:
        for data_inicio, data_fim in iter_blocos_historico():
            if data_inicio and data_fim:
                print(f"[Bronze→Silver Social] Bloco {data_inicio}..{data_fim}")

            df = transformar(spark, api_disponivel, data_inicio, data_fim)
            if df is None:
                continue

            (
                df
                .repartition(SOCIAL_WRITE_PARTITIONS, col("data_publicacao"))
                .sortWithinPartitions("data_publicacao", "sku")
                .writeTo(TABELA_DESTINO)
                .overwritePartitions()
            )

        print(f"[Bronze→Silver Social] {TABELA_DESTINO} atualizada.")

        print("[Bronze→Silver Social] Concluído.")
    finally:
        if api_disponivel and SOCIAL_SENTIMENT_MODE != "bronze":
            descarregar_modelo_api()
        spark.stop()


if __name__ == "__main__":
    main()
