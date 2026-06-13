"""
sources/fx/fx_enriquecimento.py
==================================
Ingere taxas de cambio para Bronze.

As taxas sao obtidas na UrbanEdge Enrichment API (`/fx/rates`). Num ambiente
real esse servico poderia encapsular ECB, OpenExchangeRates ou uma API bancaria.
Aqui o endpoint e deterministico: reprocessar o mesmo dia gera a mesma taxa e o
MERGE evita duplicados. Se a API estiver indisponivel, o job usa o mesmo calculo
local como fallback operacional.

Este job representa a fonte externa FX. A sua responsabilidade termina na
Bronze: preservar a fotografia recebida da API, ou do fallback deterministico,
em `iceberg.bronze.taxas_cambio_raw`. A curadoria para Silver é feita no
pipeline de processamento Silver, tal como acontece com vendas, stock, social e
resale.
"""

import hashlib
import json
import math
import os
import sys
from datetime import date, datetime, timedelta
from urllib.error import URLError
from urllib.request import Request, urlopen

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "lakehouse", "common"))
from spark_config_helper import build_spark

DDL = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.taxas_cambio_raw (
        rate_date DATE,
        base_currency STRING,
        quote_currency STRING,
        rate DOUBLE,
        provider STRING,
        ingested_at TIMESTAMP
    ) USING iceberg
"""

FX_API_URL = os.getenv(
    "FX_API_URL",
    f"{os.getenv('ENRICHMENT_API_URL', 'http://enrichment-api:8090')}/fx/rates",
)
MOEDAS_BASE = ["USD", "GBP", "EUR"]
QUOTE_CURRENCY = "EUR"
PROVIDER = "urbanedge_enrichment_api"


def taxa_deterministica(data_ref: date, base_currency: str, quote_currency: str = QUOTE_CURRENCY) -> float:
    base_currency = base_currency.upper()
    quote_currency = quote_currency.upper()
    if base_currency == quote_currency:
        return 1.0

    base = {
        "USD": 0.92,
        "GBP": 1.17,
    }[base_currency]

    digest = hashlib.sha256(f"{base_currency}:{quote_currency}:{data_ref.isoformat()}".encode("utf-8")).hexdigest()
    ruido = ((int(digest[:8], 16) % 1000) / 1000.0 - 0.5) * 0.01
    sazonalidade = math.sin(data_ref.toordinal() / 19.0 + len(base_currency)) * 0.015
    return round(base + sazonalidade + ruido, 4)


def obter_taxas_da_api(data_inicio: date, data_fim: date) -> list[dict]:
    payload = {
        "start_date": data_inicio.isoformat(),
        "end_date": data_fim.isoformat(),
        "base_currencies": MOEDAS_BASE,
        "quote_currency": QUOTE_CURRENCY,
    }
    request = Request(
        FX_API_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(request, timeout=30) as response:
        data = json.loads(response.read().decode("utf-8"))
    return data["rates"]


def gerar_taxas_fallback(data_inicio: date, data_fim: date) -> list[dict]:
    taxas = []
    data_atual = data_inicio
    while data_atual <= data_fim:
        for moeda in MOEDAS_BASE:
            taxas.append({
                "rate_date": data_atual.isoformat(),
                "base_currency": moeda,
                "quote_currency": QUOTE_CURRENCY,
                "rate": taxa_deterministica(data_atual, moeda),
                "provider": PROVIDER,
            })
        data_atual += timedelta(days=1)
    return taxas


def carregar_taxas_bronze(spark, valores: list[str]) -> str:
    tabela_destino = "iceberg.bronze.taxas_cambio_raw"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL)

    for i in range(0, len(valores), 300):
        spark.sql(f"""
            MERGE INTO {tabela_destino} t
            USING (
                SELECT
                    col1 AS rate_date,
                    col2 AS base_currency,
                    col3 AS quote_currency,
                    col4 AS rate,
                    col5 AS provider,
                    col6 AS ingested_at
                FROM VALUES {', '.join(valores[i:i+300])}
            ) s
            ON t.rate_date = s.rate_date
               AND t.base_currency = s.base_currency
               AND t.quote_currency = s.quote_currency
               AND t.provider = s.provider
            WHEN MATCHED THEN UPDATE SET
                t.rate = s.rate,
                t.ingested_at = s.ingested_at
            WHEN NOT MATCHED THEN INSERT *
        """)
    return tabela_destino


def main():
    app_name = "UrbanEdge-Taxas-Cambio"
    print("[Taxas Cambio] A ingerir fonte FX para Bronze")
    spark = build_spark(app_name)

    data_fim = datetime.strptime(
        os.getenv("DATA_PROCESSO", str(date.today())), "%Y-%m-%d"
    ).date()
    dias_historico = int(os.getenv("DIAS_HISTORICO", os.getenv("FX_DIAS_HISTORICO", "0")))
    data_inicio = data_fim - timedelta(days=dias_historico - 1) if dias_historico > 0 else data_fim

    try:
        taxas = obter_taxas_da_api(data_inicio, data_fim)
        print(f"[Taxas Cambio] Taxas recebidas da API: {FX_API_URL}")
    except (URLError, TimeoutError, KeyError, json.JSONDecodeError, OSError) as exc:
        print(f"[Taxas Cambio] API indisponivel ({exc}). A usar fallback deterministico local.")
        taxas = gerar_taxas_fallback(data_inicio, data_fim)

    valores = [
        (
            f"(DATE '{row['rate_date']}', '{row['base_currency']}', "
            f"'{row['quote_currency']}', {float(row['rate'])}, "
            f"'{str(row.get('provider', PROVIDER)).replace(chr(39), chr(39) + chr(39))}', current_timestamp())"
        )
        for row in taxas
    ]
    if not valores:
        raise ValueError("[Taxas Cambio] Nenhuma taxa recebida da API/fallback.")

    destino_bronze = carregar_taxas_bronze(spark, valores)

    print(
        f"[Taxas Cambio] Taxas carregadas de {data_inicio} a {data_fim} → {destino_bronze}."
    )
    spark.stop()


if __name__ == "__main__":
    main()
