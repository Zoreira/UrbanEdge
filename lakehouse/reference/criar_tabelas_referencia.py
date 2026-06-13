"""
lakehouse/reference/criar_tabelas_referencia.py
===============================================
Cria tabelas de referencia/dicionario usadas pelo lakehouse.

Estas tabelas representam MDM leve para o projeto:
  - reference.mapa_ids_produto: traduz IDs de produto de cada fonte para SKU canonico

As taxas de cambio ficam em bronze.taxas_cambio_raw e silver.taxas_cambio
porque variam por data e precisam de rastreabilidade.
"""

import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType, TimestampType,
)

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "common"))
from catalogo import (
    PRODUTOS_LOJA, PRODUTOS_RESALE, SKUS_MESTRE,
    erp_product_id, ecommerce_sku, barcode_sku, resale_external_id,
)
from spark_config_helper import build_spark

TABELA_PRODUCT_ID_MAP = "iceberg.reference.mapa_ids_produto"


def linhas_mapa_ids_produto() -> list[dict]:
    rows = []
    now = datetime.utcnow()
    for sku in SKUS_MESTRE:
        info = PRODUTOS_LOJA.get(sku) or PRODUTOS_RESALE[sku]
        brand = info["marca"]
        category = info["categoria"]
        product_key = sku

        def add(source_system: str, source_field: str, source_value: str, rule: str):
            rows.append({
                "product_key": product_key,
                "sku_canonico": sku,
                "source_system": source_system,
                "source_field": source_field,
                "source_value": source_value,
                "brand": brand,
                "category": category,
                "match_rule": rule,
                "match_confidence": 1.0,
                "active": True,
                "updated_at": now,
            })

        if sku in PRODUTOS_LOJA:
            add("erp_lojas", "produto_id", erp_product_id(sku), "catalogo_mestre_deterministico")
            add("ecommerce", "ecommerce_sku", ecommerce_sku(sku), "prefixo_web_sku_canonico")
            add("gs1_barcode", "barcode", barcode_sku(sku), "barcode_sintetico_catalogo")

        if sku in PRODUTOS_RESALE:
            add("resale_api", "external_product_id", resale_external_id(sku), "prefixo_resale_sku_canonico")

        add("social_listening", "sku_ground_truth_or_alias", sku, "alias_textual_para_sku")

    return rows


def escrever_mapa_ids_produto(spark: SparkSession):
    schema = StructType([
        StructField("product_key", StringType(), False),
        StructField("sku_canonico", StringType(), False),
        StructField("source_system", StringType(), False),
        StructField("source_field", StringType(), False),
        StructField("source_value", StringType(), False),
        StructField("brand", StringType(), True),
        StructField("category", StringType(), True),
        StructField("match_rule", StringType(), True),
        StructField("match_confidence", DoubleType(), True),
        StructField("active", BooleanType(), True),
        StructField("updated_at", TimestampType(), True),
    ])
    df = spark.createDataFrame(linhas_mapa_ids_produto(), schema)
    df.writeTo(TABELA_PRODUCT_ID_MAP).using("iceberg").createOrReplace()
    print(f"[Reference] {TABELA_PRODUCT_ID_MAP} criada com {df.count()} linhas.")


def main():
    spark = build_spark("UrbanEdge-Reference-Tables")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.reference")
    escrever_mapa_ids_produto(spark)
    spark.stop()


if __name__ == "__main__":
    main()
