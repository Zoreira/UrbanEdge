"""
Fonte simulada de mercado secundario.

Gera um snapshot JSON Lines semelhante a um export de API externa e deposita-o
na landing zone do MinIO. O job de ingestao em lakehouse/ingestion le este
ficheiro e materializa a Bronze.
"""

import json
import os
import random
from datetime import date, datetime, time, timezone

import boto3

from catalogo import PRODUTOS_RESALE, PLATAFORMAS_RESALE, tamanhos_para_sku, resale_external_id

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS = os.getenv("MINIO_ACCESS", "urbanedge")
MINIO_SECRET = os.getenv("MINIO_SECRET", "urbanedge123")
SAMPLE_ROWS_PER_TABLE = int(os.getenv("SAMPLE_ROWS_PER_TABLE") or "0")
DATA_PROCESSO = os.getenv("DATA_PROCESSO") or date.today().isoformat()

LANDING_BUCKET = "lakehouse"
LANDING_PREFIX = "landing/resale"


def gerar_snapshot() -> list[dict]:
    """Gera dados sinteticos que simulam a resposta de uma API de resale."""
    random.seed(f"resale-{DATA_PROCESSO}")
    data_ref = datetime.strptime(DATA_PROCESSO, "%Y-%m-%d").date()
    ts = datetime.combine(data_ref, time(hour=12), tzinfo=timezone.utc).isoformat()
    rows = []
    for sku, info in PRODUTOS_RESALE.items():
        for tamanho in tamanhos_para_sku(sku):
            for plataforma in PLATAFORMAS_RESALE:
                premium = random.uniform(info["pmin"], info["pmax"])
                currency = "USD" if plataforma in ("stockx", "goat") else "EUR"
                ask = round(info["retail"] * premium, 2)
                bid = round(ask * random.uniform(0.88, 0.96), 2)
                last = round(random.uniform(bid, ask), 2)
                rows.append({
                    "snapshot_id": f"RSL-{data_ref.strftime('%Y%m%d')}-{sku}-{tamanho}-{plataforma}",
                    "snapshot_ts": ts,
                    "plataforma": plataforma,
                    "external_product_id": resale_external_id(sku),
                    "sku": None,
                    "marca": info["marca"],
                    "categoria": info["categoria"],
                    "colorway": "N/A",
                    "tamanho": tamanho,
                    "condicao": random.choice(["new", "new", "new", "used"]),
                    "pais_vendedor": random.choice(["US", "UK", "DE", "FR", "PT", "JP"]),
                    "currency": currency,
                    "autenticidade_verificada": random.random() > 0.05,
                    "ask_price": ask,
                    "bid_price": bid,
                    "last_sale_price": last,
                    "retail_price": float(info["retail"]),
                    "premium_pct": round((ask / info["retail"] - 1) * 100, 1),
                    "num_asks": random.randint(1, 80),
                    "num_bids": random.randint(1, 50),
                    "num_vendas_30d": random.randint(0, 200),
                    "deadline_ask_dias": random.randint(1, 30),
                    "volatilidade_30d": round(random.uniform(2.0, 25.0), 2),
                })

    if SAMPLE_ROWS_PER_TABLE > 0 and len(rows) > SAMPLE_ROWS_PER_TABLE:
        print(f"[Fonte Resale] modo demo limita snapshot {len(rows)} -> {SAMPLE_ROWS_PER_TABLE} linhas.")
        return rows[:SAMPLE_ROWS_PER_TABLE]
    return rows


def depositar_json_minio(rows: list[dict]) -> str:
    """Escreve o snapshot em JSON Lines na landing zone do MinIO."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
    )

    ts = DATA_PROCESSO.replace("-", "")
    key = f"{LANDING_PREFIX}/{ts}.jsonl"
    body = "\n".join(json.dumps(r, ensure_ascii=False, default=str) for r in rows)

    s3.put_object(
        Bucket=LANDING_BUCKET,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )

    caminho = f"s3a://{LANDING_BUCKET}/{key}"
    print(f"[Fonte Resale] JSON depositado: {caminho}")
    print(f"[Fonte Resale] {len(rows)} registos | {len(body.encode()) / 1024:.1f} KB")
    return caminho


def gerar_e_depositar_snapshot() -> str:
    rows = gerar_snapshot()
    print(f"[Fonte Resale] Snapshot gerado: {len(rows)} registos")
    return depositar_json_minio(rows)


if __name__ == "__main__":
    gerar_e_depositar_snapshot()
