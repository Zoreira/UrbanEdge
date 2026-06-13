"""
sources/oltp/seed_postgres.py
=============================
Povoa o PostgreSQL com 30 dias de histórico sintético antes de
arrancar o pipeline.

FIX: seed_produtos() usava try/except por produto individual que
silenciosamente engolia erros e fazia commit parcial.
Substituído por um único executemany com ON CONFLICT DO NOTHING,
dentro de uma transação atómica. Se falhar, faz rollback e relança
o erro — visível nos logs em vez de falhar silenciosamente.

FIX: seed_clientes() e seed_stock_inicial() também movidos para
transações atómicas limpas.

ORDEM DE EXECUÇÃO (crítica por causa das foreign keys):
  1. seed_produtos  → tabela produtos (referenciada por stock e vendas)
  2. seed_clientes  → tabela clientes
  3. seed_stock_inicial → tabela stock (FK para produtos)
  4. seed_vendas_historicas → tabela vendas (FK para produtos e clientes)
"""

import os
import math
import time
import random
import sys
import psycopg2
from datetime import date, datetime, timedelta
import argparse

sys.path.insert(0, "/app")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "lakehouse", "common"))
from catalogo import PRODUTOS_LOJA, SKUS_LOJA, PESOS_LOJA, erp_product_id

DB_CONFIG = {
    "host":     os.getenv("DB_HOST",     "postgres"),
    "port":     int(os.getenv("DB_PORT", "5432")),
    "dbname":   os.getenv("DB_NAME",     "urbanedge_oltp"),
    "user":     os.getenv("DB_USER",     "urbanedge"),
    "password": os.getenv("DB_PASSWORD", "urbanedge123"),
}

LOJAS     = ["Lisboa-Chiado", "Porto-Bonfim", "Braga-Centro", "Guimaraes-Centro", "Online"]
METODOS   = ["cartao", "mb_way", "numerario", "paypal"]
SEGMENTOS = ["regular", "regular", "regular", "vip", "reseller"]
CIDADES   = ["Lisboa", "Porto", "Braga", "Guimarães", "Coimbra", "Faro",
             "Aveiro", "Setúbal", "Évora", "Leiria", "Viseu", "Funchal"]

SKUS_HYPE = ["SAMBA-WHT", "SAMBA-BLK", "NB550-WHT", "DUNK-PND-PR", "AJ4-WHT"]
SKUS_LUXO = ["SUP-BOX-M", "SUP-HDE-BLK", "OW-TEE-M", "OW-HDE-M", "AMI-PLY-M"]
SKUS_OUTDOOR = ["ARC-GTX-M", "ARC-ATM-M", "CARH-BEA-M", "CARH-JKT-M"]
SKUS_BACK_TO_SCHOOL = ["NB550-WHT", "NB550-GRY", "DUNK-PND-PR", "SAMBA-WHT"]
SKUS_CAMPANHA_VALIDOS = [
    sku for sku in set(SKUS_HYPE + SKUS_LUXO + SKUS_OUTDOOR + SKUS_BACK_TO_SCHOOL)
    if sku in PRODUTOS_LOJA
]


def parse_data_fim(valor: str | None) -> date:
    if not valor:
        return date.today()
    return datetime.strptime(valor, "%Y-%m-%d").date()


def fator_calendario(data: date, data_fim: date) -> float:
    """Padrões de procura para dashboards: semana, época, salário e campanhas."""
    fator = 1.0
    if data.weekday() >= 5:
        fator *= 1.45
    elif data.weekday() == 4:
        fator *= 1.20

    if data.month in (11, 12):
        fator *= 1.35
    elif data.month in (6, 7):
        fator *= 1.15
    elif data.month in (1, 2):
        fator *= 0.90

    if data.day in (25, 26, 27, 28, 29, 30, 31):
        fator *= 1.18

    # Black Friday / Cyber Week.
    if data.month == 11 and data.day >= 20:
        fator *= 1.55

    # Natal e compras de última hora.
    if data.month == 12 and data.day >= 10:
        fator *= 1.35

    # Pequena tendência anual para os dashboards mostrarem crescimento.
    anos_desde_base = max(0, data.year - (data_fim.year - 3))
    fator *= 1.0 + anos_desde_base * 0.08

    return fator


def campanha_do_dia(data: date) -> tuple[list[str], float]:
    """Define produtos em destaque para criar picos realistas de procura."""
    if data.month == 11 and data.day >= 20:
        return [sku for sku in SKUS_LUXO + SKUS_HYPE if sku in PRODUTOS_LOJA], 0.55
    if data.month == 12 and data.day >= 10:
        return [sku for sku in SKUS_LUXO + SKUS_HYPE if sku in PRODUTOS_LOJA], 0.45
    if data.month in (8, 9):
        return [sku for sku in SKUS_BACK_TO_SCHOOL if sku in PRODUTOS_LOJA], 0.38
    if data.month in (10, 11, 12, 1):
        return [sku for sku in SKUS_OUTDOOR if sku in PRODUTOS_LOJA], 0.32
    if data.day in (5, 6, 7):
        return [sku for sku in SKUS_HYPE if sku in PRODUTOS_LOJA], 0.42
    return [], 0.0


def aguardar_postgres(max_tentativas: int = 30):
    for i in range(max_tentativas):
        try:
            conn = psycopg2.connect(**DB_CONFIG, connect_timeout=5)
            conn.close()
            print("[Seed OLTP] PostgreSQL pronto.")
            return
        except psycopg2.OperationalError:
            print(f"[Seed OLTP] A aguardar PostgreSQL... ({i+1}/{max_tentativas})")
            time.sleep(3)
    raise RuntimeError("[Seed OLTP] PostgreSQL não ficou disponível a tempo.")


def seed_produtos(conn):
    """
    Insere todos os produtos do catálogo na tabela produtos.

    FIX anterior: try/except por produto engolia erros silenciosamente.
    Agora: executemany atómico — ou insere tudo ou falha visivelmente.
    ON CONFLICT DO NOTHING garante idempotência em re-runs.
    """
    print(f"[Seed OLTP] A registar {len(PRODUTOS_LOJA)} produtos no catálogo...")
    dados = [
        (
            erp_product_id(sku),
            sku,
            f"{info['marca']} {sku}",
            info['categoria'],
            info['subcategoria'],
            info['marca'],
            info['preco']
        )
        for sku, info in PRODUTOS_LOJA.items()
    ]
    with conn.cursor() as cur:
        cur.execute("""
            ALTER TABLE produtos ADD COLUMN IF NOT EXISTS produto_id VARCHAR(20);
        """)
        cur.execute("""
            ALTER TABLE vendas ADD COLUMN IF NOT EXISTS produto_id VARCHAR(20);
        """)
        cur.executemany("""
            INSERT INTO produtos (produto_id, sku, nome, categoria, subcategoria, marca, preco_base)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (sku) DO UPDATE SET produto_id = EXCLUDED.produto_id
        """, dados)
    conn.commit()
    print(f"[Seed OLTP] {len(dados)} produtos inseridos (ou já existiam).")


def seed_clientes(conn, n: int = 200):
    print(f"[Seed OLTP] A criar {n} clientes...")
    dados = [
        (f"C{i:04d}", f"Cliente {i:04d}", f"cliente{i:04d}@mail.pt",
         random.choice(SEGMENTOS), random.choice(CIDADES))
        for i in range(1, n + 1)
    ]
    with conn.cursor() as cur:
        cur.executemany("""
            INSERT INTO clientes (cliente_id, nome, email, segmento, cidade)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (cliente_id) DO NOTHING
        """, dados)
    conn.commit()
    print(f"[Seed OLTP] {n} clientes inseridos (ou já existiam).")


def seed_stock_inicial(conn):
    """
    FIX: adicionada verificação prévia de que os SKUs existem na tabela produtos
    antes de inserir na tabela stock (que tem FK para produtos).
    """
    print("[Seed OLTP] A verificar produtos antes do stock...")
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM produtos")
        n_produtos = cur.fetchone()[0]

    if n_produtos == 0:
        raise RuntimeError(
            "[Seed OLTP] ERRO: tabela produtos está vazia! "
            "seed_produtos() deve ser chamado antes de seed_stock_inicial()."
        )
    print(f"[Seed OLTP] {n_produtos} produtos verificados. A registar stock inicial...")

    dados = []
    for sku in SKUS_LOJA:
        for loja in LOJAS:
            if loja == "Online":
                continue
            qty = random.randint(20, 100)
            dados.append((sku, loja, qty))

    with conn.cursor() as cur:
        cur.executemany("""
            INSERT INTO stock (sku, loja, quantidade, tipo_movimento)
            VALUES (%s, %s, %s, 'entrada')
        """, dados)
        # Atualiza stock_atual na tabela produtos
        for sku, loja, qty in dados:
            cur.execute("""
                UPDATE produtos SET stock_atual = stock_atual + %s,
                                    atualizado_em = NOW()
                WHERE sku = %s
            """, (qty, sku))
    conn.commit()
    print(f"[Seed OLTP] {len(dados)} movimentos de stock inseridos.")


def seed_vendas_historicas(
    conn,
    dias: int = 30,
    max_vendas_dia: int = None,
    n_clientes: int = 200,
    data_fim: date | None = None,
):
    data_fim = data_fim or date.today()
    data_inicio = data_fim - timedelta(days=dias - 1)
    print(f"[Seed OLTP] A gerar {dias} dias de histórico de vendas ({data_inicio}..{data_fim})...")
    total = 0
    random.seed(os.getenv("SEED_RANDOM", "urbanedge-dashboard-patterns"))
    with conn.cursor() as cur:
        for offset in range(dias):
            data       = data_inicio + timedelta(days=offset)
            dias_atras = (data_fim - data).days
            dia_semana = data.weekday()
            if max_vendas_dia is not None:
                n_vendas = max_vendas_dia
            else:
                if dia_semana >= 5:
                    base = random.randint(260, 380)
                elif dia_semana == 4:
                    base = random.randint(210, 300)
                else:
                    base = random.randint(140, 230)
                onda = 1.0 + 0.08 * math.sin(data.toordinal() / 17.0)
                n_vendas = max(20, int(base * fator_calendario(data, data_fim) * onda))

            skus_campanha, prob_campanha = campanha_do_dia(data)

            batch = []
            for i in range(n_vendas):
                if skus_campanha and random.random() < prob_campanha:
                    sku = random.choice(skus_campanha)
                elif dias_atras <= 30 and random.random() < 0.30:
                    sku = random.choice(SKUS_HYPE)
                else:
                    sku = random.choices(SKUS_LOJA, weights=PESOS_LOJA, k=1)[0]

                info    = PRODUTOS_LOJA[sku]
                preco   = info["preco"]
                qty     = random.choices([1, 2, 3], weights=[70, 22, 8])[0]
                if data.month == 11 and data.day >= 20:
                    desc = random.choices([0, 0.05, 0.10, 0.15, 0.20], weights=[35, 25, 20, 15, 5])[0]
                    pesos_loja = [22, 20, 14, 9, 35]
                elif data.month in (6, 7):
                    desc = random.choices([0, 0.05, 0.10, 0.15], weights=[45, 25, 20, 10])[0]
                    pesos_loja = [25, 22, 17, 11, 25]
                else:
                    desc = random.choices([0, 0.05, 0.10, 0.15], weights=[60, 20, 15, 5])[0]
                    pesos_loja = [28, 25, 18, 12, 17]

                loja    = random.choices(LOJAS, weights=pesos_loja)[0]
                canal   = "online" if loja == "Online" else "loja"
                txn_id  = f"SEED-{data.strftime('%Y%m%d')}-{i:05d}-{random.randint(100,999)}"
                cliente = f"C{random.randint(1,n_clientes):04d}" if random.random() > 0.20 else None
                punit   = round(preco * (1 - desc), 2)
                batch.append((txn_id, data, loja, erp_product_id(sku), sku, cliente,
                              qty, punit, desc, round(punit * qty, 2),
                              random.choice(METODOS), canal))

            cur.executemany("""
                INSERT INTO vendas
                    (transaction_id, data_venda, loja, produto_id, sku, cliente_id,
                     quantidade, preco_unitario, desconto_pct, total, metodo_pag, canal)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (transaction_id) DO NOTHING
            """, batch)
            total += len(batch)

        conn.commit()
    print(f"[Seed OLTP] {total} vendas históricas inseridas ({dias} dias).")


def main():
    # 1. Configurar o script para aceitar comandos do terminal
    parser = argparse.ArgumentParser()
    parser.add_argument("--dias", type=int, default=30, help="Dias de histórico a gerar")
    parser.add_argument("--clientes", type=int, default=200, help="Número de clientes a gerar")
    parser.add_argument("--vendas-dia", type=int, default=None, help="Forçar numero de vendas por dia")
    parser.add_argument(
        "--data-fim",
        default=os.getenv("DATA_PROCESSO") or os.getenv("DATA_FIM") or date.today().isoformat(),
        help="Último dia do histórico no formato YYYY-MM-DD",
    )
    args = parser.parse_args()
    data_fim = parse_data_fim(args.data_fim)

    aguardar_postgres()
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    try:
        seed_produtos(conn)           
        seed_clientes(conn, n=args.clientes)           
        seed_stock_inicial(conn)      
        seed_vendas_historicas(
            conn,
            dias=args.dias,
            max_vendas_dia=args.vendas_dia,
            n_clientes=args.clientes,
            data_fim=data_fim,
        )
        
        print(f"[Seed OLTP] Concluído. {args.dias} dias até {data_fim} e {args.clientes} clientes gerados.")
    except Exception as e:
        conn.rollback()
        print(f"[Seed OLTP] ERRO: {e}")
        raise
    finally:
        conn.close()

if __name__ == "__main__":
    main()
