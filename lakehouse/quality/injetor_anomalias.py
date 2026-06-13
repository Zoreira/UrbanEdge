"""
lakehouse/quality/injetor_anomalias.py
=======================================
Injetor controlado de anomalias para demonstração académica
dos portões de qualidade (T_QA_Bronze / T_QA_Silver do BPMN).

PROPÓSITO ACADÉMICO:
  Provar que o sistema de qualidade de dados captura anomalias reais,
  as isola na tabela iceberg.quarantine.rejected_records e regista
  evidência auditável em iceberg.audit.ingestion_log.

  Sem este script, a quarentena ficaria sempre vazia em demo —
  o que tornaria impossível mostrar o fluxo Sub_Audit → Gw_Reproc
  do BPMN.

MODOS DE ANOMALIA (--tipo):
  nulls_chave     → transaction_id / sku a NULL (viola completude)
  duplicados      → mesmo transaction_id repetido N vezes
  totais_negativo → total < 0 (viola aditividade da facto_vendas_diarias)
  sku_desconhecido→ SKUs sem mapeamento no MDM (viola referencial)
  data_corrompida → datas no formato epoch-day errado (ano 20000+)
  mixed           → mistura de todos os anteriores (modo demo completo)

FLAGS DE VOLUME (--volume):
  mini     → 5 registos anómalos   (demo muito curta)
  pequeno  → 10 registos anómalos  (demo rápida, 1 controlo)
  medio    → 50 registos anómalos  (demo standard)
  grande   → 200 registos anómalos (stress test do controlo)

USO:
  # Demo padrão — injeta mistura de erros e mostra que o controlo bloqueia
  python injetor_anomalias.py --tipo mixed --volume medio

  # Apenas duplicados para mostrar deduplicação na Silver
  python injetor_anomalias.py --tipo duplicados --volume pequeno

  # Stress test — demonstrar que o sistema não colapsa com muitos erros
  python injetor_anomalias.py --tipo mixed --volume grande

  # Depois de injetar, correr o controlo para ver a captura:
  python validar_qualidade.py --date 2026-05-17 --stage bronze

INTEGRAÇÃO NO RELATÓRIO (secção 3.5 / 5.5):
  1. Correr injetor_anomalias.py --tipo mixed --volume medio
  2. Correr validar_qualidade.py --stage bronze  → deve FALHAR
  3. Mostrar iceberg.quarantine.rejected_records no Trino
  4. Correr validar_qualidade.py --stage bronze com dados limpos → PASSA
  → Prova que o controlo distingue dados válidos de inválidos.
"""

import argparse
import os
import random
import sys
from datetime import date, datetime, timezone

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "common"))
from catalogo import SKUS_LOJA, PESOS_LOJA, PRODUTOS_LOJA, erp_product_id
from spark_config_helper import build_spark

DATA_PROCESSO = os.getenv("DATA_PROCESSO") or date.today().isoformat()

# ── Configuração de volumes ───────────────────────────────────────────────────
VOLUMES = {
    "mini":     5,
    "pequeno": 10,
    "medio":   50,
    "grande":  200,
}

# ── DDL da tabela alvo (deve já existir, mas é idempotente) ───────────────────
DDL_VENDAS_CDC = """
    CREATE TABLE IF NOT EXISTS iceberg.bronze.vendas_cdc (
        transaction_id STRING, data_venda STRING, loja STRING,
        produto_id STRING, sku STRING,
        cliente_id STRING, quantidade BIGINT, preco_unitario DOUBLE,
        desconto_pct DOUBLE, total DOUBLE, metodo_pag STRING, canal STRING,
        criado_em STRING, __op STRING, __ts_ms BIGINT, __deleted STRING,
        ingested_at TIMESTAMP
    ) USING iceberg
"""


def esc(s) -> str:
    return str(s).replace("'", "''") if s is not None else ""


# ── Geradores de anomalias ────────────────────────────────────────────────────

def gerar_nulls_chave(n: int) -> list[dict]:
    """
    Registos com transaction_id e/ou sku a NULL.
    Viola a completude de chave — deve ser capturado pelo controlo Bronze.
    Corresponde ao teste: 'vendas_cdc: N registos com transaction_id nulo'
    """
    rows = []
    for i in range(n):
        # Alternância: metade sem transaction_id, metade sem sku
        sem_txn = i % 2 == 0
        rows.append({
            "transaction_id": None if sem_txn else f"ANOM-NULL-{i:05d}",
            "data_venda":     DATA_PROCESSO,
            "loja":           "lisboa-chiado",
            "produto_id":     erp_product_id(SKUS_LOJA[0]),
            "sku":            None if not sem_txn else SKUS_LOJA[0],
            "cliente_id":     "C0001",
            "quantidade":     1,
            "preco_unitario": 100.0,
            "desconto_pct":   0.0,
            "total":          100.0,
            "metodo_pag":     "cartao",
            "canal":          "loja",
            "__op":           "c",
            "__ts_ms":        0,
            "__deleted":      "false",
        })
    return rows


def gerar_duplicados(n: int) -> list[dict]:
    """
    Mesmo transaction_id repetido N vezes.
    Viola unicidade — deve ser capturado pela deduplicação Silver
    e reportado no controlo Silver como 'id_transacao duplicados', após renomeação na Silver.
    """
    txn_base = f"DUP-{datetime.now(timezone.utc).strftime('%H%M%S')}"
    rows = []
    for i in range(n):
        # Mesma transação, timestamps ligeiramente diferentes para simular CDC real
        rows.append({
            "transaction_id": txn_base,       # MESMO ID — é o problema
            "data_venda":     DATA_PROCESSO,
            "loja":           "porto-bonfim",
            "produto_id":     erp_product_id(SKUS_LOJA[1]),
            "sku":            SKUS_LOJA[1],
            "cliente_id":     "C0042",
            "quantidade":     1,
            "preco_unitario": 120.0,
            "desconto_pct":   0.0,
            "total":          120.0,
            "metodo_pag":     "mb_way",
            "canal":          "loja",
            "__op":           "c" if i == 0 else "u",  # simula INSERT + múltiplos UPDATEs
            "__ts_ms":        i * 1000,
            "__deleted":      "false",
        })
    return rows


def gerar_totais_negativos(n: int) -> list[dict]:
    """
    Registos com total < 0 (violação de aditividade da facto_vendas_diarias).
    Deve ser capturado pelo controlo Silver: 'silver.vendas_normalizadas: N totais negativos'.
    Simula erros de integração ERP onde devoluções ficaram como vendas negativas.
    """
    rows = []
    for i in range(n):
        qty = random.randint(1, 3)
        preco = random.choice([100, 120, 150, 180, 220])
        rows.append({
            "transaction_id": f"NEG-{i:05d}-{random.randint(1000,9999)}",
            "data_venda":     DATA_PROCESSO,
            "loja":           random.choice(["lisboa-chiado", "braga-centro"]),
            "produto_id":     erp_product_id(SKUS_LOJA[2]),
            "sku":            SKUS_LOJA[2],
            "cliente_id":     None,
            "quantidade":     qty,
            "preco_unitario": float(preco),
            "desconto_pct":   0.0,
            "total":          -float(preco * qty),   # NEGATIVO — é o problema
            "metodo_pag":     "cartao",
            "canal":          "loja",
            "__op":           "c",
            "__ts_ms":        0,
            "__deleted":      "false",
        })
    return rows


def gerar_sku_desconhecido(n: int) -> list[dict]:
    """
    SKUs que não existem no MDM (mapa_ids_produto).
    Deve ser capturado pelo controlo Silver: 'produto_id sem mapeamento MDM'.
    Simula integração de um ERP legacy que usava códigos de produto diferentes.
    """
    skus_fantasma = [
        "LEGACY-001", "LEGACY-002", "OLD-SKU-XYZ",
        "ERP-MIGR-404", "PROD-OBSOLETO", "SKU-SEM-MAPA",
        "ANTIGO-REF-99", "DESCATALOGADO-A", "FORNECEDOR-X-01",
        "SISTEMA-B-REF-7",
    ]
    rows = []
    for i in range(n):
        sku_fantasma = skus_fantasma[i % len(skus_fantasma)]
        rows.append({
            "transaction_id": f"MDM-{i:05d}-{random.randint(1000,9999)}",
            "data_venda":     DATA_PROCESSO,
            "loja":           "guimaraes-centro",
            "produto_id":     f"ERP-{99900 + i}",    # ID que não existe no MDM
            "sku":            sku_fantasma,            # SKU fantasma
            "cliente_id":     f"C{random.randint(1,200):04d}",
            "quantidade":     1,
            "preco_unitario": 99.99,
            "desconto_pct":   0.0,
            "total":          99.99,
            "metodo_pag":     "numerario",
            "canal":          "loja",
            "__op":           "c",
            "__ts_ms":        0,
            "__deleted":      "false",
        })
    return rows


def gerar_datas_corrompidas(n: int) -> list[dict]:
    """
    Datas no formato epoch-day incorreto que resultam em anos > 2030.
    Simula o bug Arrow/Spark onde datas DATE são expostas como epoch-day string.
    Deve ser filtrado pelos filtros .between('2020-01-01', '2030-12-31') da Silver.
    O controlo Bronze deve emitir aviso de 'late data' para estas partições.
    """
    rows = []
    for i in range(n):
        # Época Unix incorreta: dias desde 0000-01-01 em vez de 1970-01-01
        # Resulta em datas tipo 20000-01-01 se não houver filtro
        epoch_errado = str(random.randint(700000, 900000))  # ano ~3900 se epoch 1970
        rows.append({
            "transaction_id": f"DATE-ERR-{i:05d}",
            "data_venda":     epoch_errado,            # FORMATO ERRADO — é o problema
            "loja":           "online",
            "produto_id":     erp_product_id(SKUS_LOJA[3]),
            "sku":            SKUS_LOJA[3],
            "cliente_id":     None,
            "quantidade":     1,
            "preco_unitario": 150.0,
            "desconto_pct":   0.05,
            "total":          142.50,
            "metodo_pag":     "paypal",
            "canal":          "online",
            "__op":           "c",
            "__ts_ms":        0,
            "__deleted":      "false",
        })
    return rows


def gerar_mixed(n: int) -> list[dict]:
    """
    Mistura realista de todos os tipos de anomalias.
    Modo recomendado para demonstração académica completa:
    mostra que o controlo captura múltiplos problemas numa só execução.
    """
    por_tipo = max(1, n // 5)
    resto    = n - por_tipo * 4

    return (
        gerar_nulls_chave(por_tipo)        +
        gerar_duplicados(por_tipo)         +
        gerar_totais_negativos(por_tipo)   +
        gerar_sku_desconhecido(por_tipo)   +
        gerar_datas_corrompidas(por_tipo + resto)
    )


# ── Escrita via SQL INSERT (evita Python version mismatch) ────────────────────

def injetar_bronze(spark, rows: list[dict], tipo: str):
    """
    Injeta os registos anómalos directamente em iceberg.bronze.vendas_cdc
    via INSERT SQL — mesmo padrão do seed_bronze_historico.py para evitar
    o PYTHON_VERSION_MISMATCH do Spark.
    """
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(DDL_VENDAS_CDC)

    valores = []
    for r in rows:
        txn    = f"'{esc(r['transaction_id'])}'" if r["transaction_id"] else "NULL"
        sku_v  = f"'{esc(r['sku'])}'"            if r["sku"]            else "NULL"
        cli_v  = f"'{esc(r['cliente_id'])}'"     if r["cliente_id"]     else "NULL"
        pid_v  = f"'{esc(r['produto_id'])}'"     if r["produto_id"]     else "NULL"

        valores.append(
            f"({txn},'{esc(r['data_venda'])}','{esc(r['loja'])}',"
            f"{pid_v},{sku_v},{cli_v},"
            f"{r['quantidade']},{r['preco_unitario']},{r['desconto_pct']},"
            f"{r['total']},'{esc(r['metodo_pag'])}','{esc(r['canal'])}',"
            f"NULL,'{esc(r['__op'])}',{r['__ts_ms']},'{esc(r['__deleted'])}',"
            f"current_timestamp())"
        )

    lote = 100
    total_inserido = 0
    for i in range(0, len(valores), lote):
        spark.sql(f"INSERT INTO iceberg.bronze.vendas_cdc VALUES {', '.join(valores[i:i+lote])}")
        total_inserido += len(valores[i:i+lote])

    print(f"\n[Injetor] ✅ {total_inserido} registos anómalos injetados em bronze.vendas_cdc")
    print(f"[Injetor]    Tipo: {tipo}")
    print(f"[Injetor]    Próximo passo: correr o controlo de qualidade Bronze:")
    print(f"[Injetor]    python validar_qualidade.py --date {DATA_PROCESSO} --stage bronze\n")


# ── Relatório de anomalias injetadas ─────────────────────────────────────────

def imprimir_resumo(rows: list[dict], tipo: str, volume: str):
    print(f"\n{'='*60}")
    print(f"  INJETOR DE ANOMALIAS — Relatório de Injeção")
    print(f"{'='*60}")
    print(f"  Tipo:    {tipo}")
    print(f"  Volume:  {volume} ({len(rows)} registos)")
    print(f"  Tabela:  iceberg.bronze.vendas_cdc")
    print(f"  Data:    {DATA_PROCESSO}")
    print()

    # Contagem por tipo de problema
    sem_txn  = sum(1 for r in rows if r["transaction_id"] is None)
    sem_sku  = sum(1 for r in rows if r["sku"] is None)
    neg      = sum(1 for r in rows if r["total"] < 0)
    dup_ids  = len(set(r["transaction_id"] for r in rows if r["transaction_id"])) < len([r for r in rows if r["transaction_id"]])
    fantasma = sum(1 for r in rows if r.get("sku") and r["sku"].startswith(("LEGACY", "OLD", "ERP-MIGR", "PROD", "SKU-", "ANTIGO", "DESCATALOGADO", "FORNECEDOR", "SISTEMA")))

    if sem_txn:   print(f"  • transaction_id NULL:    {sem_txn} registos → controlo Bronze: completude")
    if sem_sku:   print(f"  • sku NULL:               {sem_sku} registos → controlo Bronze: completude")
    if neg:       print(f"  • total negativo:         {neg} registos → controlo Silver: aditividade")
    if dup_ids:   print(f"  • transaction_id duplicado: presente  → controlo Silver: unicidade")
    if fantasma:  print(f"  • sku sem mapeamento MDM: {fantasma} registos → controlo Silver: referencial")

    print()
    print(f"  Queries de verificação (Trino):")
    print(f"  SELECT * FROM quarantine.rejected_records WHERE stage='bronze';")
    print(f"  SELECT * FROM audit.ingestion_log ORDER BY created_at DESC LIMIT 5;")
    print(f"{'='*60}\n")


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Injetor de anomalias para demonstração dos portões de qualidade UrbanEdge"
    )
    parser.add_argument(
        "--tipo",
        choices=["nulls_chave", "duplicados", "totais_negativo",
                 "sku_desconhecido", "data_corrompida", "mixed"],
        default="mixed",
        help="Tipo de anomalia a injetar (default: mixed)",
    )
    parser.add_argument(
        "--volume",
        choices=["mini", "pequeno", "medio", "grande"],
        default="medio",
        help="Volume de registos anómalos: mini=5, pequeno=10, medio=50, grande=200 (default: medio)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Mostra o que seria injetado sem escrever no Iceberg",
    )
    args = parser.parse_args()

    n = VOLUMES[args.volume]

    geradores = {
        "nulls_chave":      gerar_nulls_chave,
        "duplicados":       gerar_duplicados,
        "totais_negativo":  gerar_totais_negativos,
        "sku_desconhecido": gerar_sku_desconhecido,
        "data_corrompida":  gerar_datas_corrompidas,
        "mixed":            gerar_mixed,
    }

    print(f"[Injetor] A gerar {n} registos anómalos ({args.tipo})...")
    rows = geradores[args.tipo](n)

    imprimir_resumo(rows, args.tipo, args.volume)

    if args.dry_run:
        print("[Injetor] --dry-run: nenhum registo escrito.")
        return

    spark = build_spark("UrbanEdge-Injetor-Anomalias")
    injetar_bronze(spark, rows, args.tipo)
    spark.stop()


if __name__ == "__main__":
    main()
