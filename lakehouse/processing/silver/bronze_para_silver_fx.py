"""
lakehouse/processing/silver/bronze_para_silver_fx.py
===================================================
Transforma iceberg.bronze.taxas_cambio_raw -> iceberg.silver.taxas_cambio.

A Bronze preserva a fotografia recebida da fonte FX. A Silver fica com a
versao validada e normalizada para joins analiticos, principalmente na
conversao de precos de revenda para EUR.
"""

import os
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "common"))
from spark_config_helper import build_spark


TABELA_DESTINO = "iceberg.silver.taxas_cambio"

DDL_TAXAS_CAMBIO = """
    CREATE TABLE IF NOT EXISTS iceberg.silver.taxas_cambio (
        data_taxa DATE,
        moeda_base STRING,
        moeda_destino STRING,
        taxa DOUBLE,
        fornecedor_taxa STRING,
        ingerido_em TIMESTAMP
    ) USING iceberg
"""


def intervalo_processo() -> tuple[date, date]:
    data_fim = datetime.strptime(
        os.getenv("DATA_PROCESSO", str(date.today())), "%Y-%m-%d"
    ).date()
    dias_historico = int(os.getenv("DIAS_HISTORICO", os.getenv("FX_DIAS_HISTORICO", "0")))
    data_inicio = data_fim - timedelta(days=dias_historico - 1) if dias_historico > 0 else data_fim
    return data_inicio, data_fim


def main():
    spark = build_spark("UrbanEdge-Bronze-Silver-FX")
    data_inicio, data_fim = intervalo_processo()

    print("[Bronze→Silver FX] A normalizar taxas de cambio...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    spark.sql(DDL_TAXAS_CAMBIO)

    spark.sql(f"""
        MERGE INTO {TABELA_DESTINO} t
        USING (
            SELECT
                CAST(rate_date AS DATE) AS data_taxa,
                upper(trim(base_currency)) AS moeda_base,
                upper(trim(quote_currency)) AS moeda_destino,
                CAST(rate AS DOUBLE) AS taxa,
                provider AS fornecedor_taxa,
                ingested_at AS ingerido_em
            FROM iceberg.bronze.taxas_cambio_raw
            WHERE rate_date BETWEEN DATE '{data_inicio}' AND DATE '{data_fim}'
              AND rate_date IS NOT NULL
              AND base_currency IS NOT NULL
              AND quote_currency IS NOT NULL
              AND rate IS NOT NULL
              AND rate > 0
        ) s
        ON t.data_taxa = s.data_taxa
           AND t.moeda_base = s.moeda_base
           AND t.moeda_destino = s.moeda_destino
           AND t.fornecedor_taxa = s.fornecedor_taxa
        WHEN MATCHED THEN UPDATE SET
            t.taxa = s.taxa,
            t.ingerido_em = s.ingerido_em
        WHEN NOT MATCHED THEN INSERT *
    """)

    print(
        f"[Bronze→Silver FX] {TABELA_DESTINO} atualizada "
        f"({data_inicio}..{data_fim})."
    )
    spark.stop()


if __name__ == "__main__":
    main()
