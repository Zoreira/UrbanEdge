"""
sources/oltp/gerador_oltp.py
============================
Gerador contínuo de atividade POS/ERP no PostgreSQL.
Simula vendas, entradas de stock e devoluções em tempo real.

O Debezium captura cada INSERT/UPDATE/DELETE via WAL lógico
e publica no Kafka (tópicos cdc.public.vendas / cdc.public.stock).

Volume simulado:
  Semana fora de ponta → 1 venda a cada 5-12s
  Semana hora de ponta → 1 venda a cada 2-5s
  Fim de semana        → 1 venda a cada 0.5-2s
"""

import os
import sys
import time
import random
import psycopg2
from datetime import datetime, date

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

_txn_recentes: list[str] = []


def gerar_venda(conn) -> str:
    sku    = random.choices(SKUS_LOJA, weights=PESOS_LOJA, k=1)[0]
    preco  = PRODUTOS_LOJA[sku]["preco"]
    qty    = random.choices([1, 2, 3, 4], weights=[65, 22, 10, 3])[0]
    desc   = random.choices([0, 0.05, 0.10, 0.15, 0.20], weights=[55, 22, 14, 7, 2])[0]
    loja   = random.choices(LOJAS, weights=[28, 25, 18, 12, 17])[0]
    canal  = "online" if loja == "Online" else "loja"
    ts     = datetime.now().strftime("%Y%m%d%H%M%S%f")[:18]
    txn_id = f"TXN-{ts}-{random.randint(1000,9999)}"
    cliente = f"C{random.randint(1,200):04d}" if random.random() > 0.25 else None
    punit  = round(preco * (1 - desc), 2)

    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO vendas
                (transaction_id, data_venda, loja, produto_id, sku, cliente_id,
                 quantidade, preco_unitario, desconto_pct, total, metodo_pag, canal)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (transaction_id) DO NOTHING
        """, (txn_id, date.today(), loja, erp_product_id(sku), sku, cliente,
              qty, punit, desc, round(punit * qty, 2),
              random.choice(METODOS), canal))
        cur.execute("""
            INSERT INTO stock (sku, loja, quantidade, tipo_movimento, referencia)
            VALUES (%s, %s, %s, 'saida', %s)
        """, (sku, loja, -qty, txn_id))
    conn.commit()

    _txn_recentes.append(txn_id)
    if len(_txn_recentes) > 500:
        _txn_recentes.pop(0)
    return txn_id


def gerar_cliente(conn):
    cid = f"C{random.randint(201, 9999):04d}"
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO clientes (cliente_id, nome, email, segmento, cidade)
            VALUES (%s,%s,%s,%s,%s)
            ON CONFLICT (cliente_id) DO NOTHING
        """, (cid, f"Cliente {cid}", f"{cid.lower()}@mail.pt",
              random.choice(SEGMENTOS), random.choice(CIDADES)))
    conn.commit()


def gerar_entrada_stock(conn):
    sku  = random.choices(SKUS_LOJA, weights=PESOS_LOJA, k=1)[0]
    loja = random.choice([l for l in LOJAS if l != "Online"])
    qty  = random.randint(10, 50)
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO stock (sku, loja, quantidade, tipo_movimento)
            VALUES (%s, %s, %s, 'entrada')
        """, (sku, loja, qty))
        cur.execute("""
            UPDATE produtos
            SET stock_atual = GREATEST(0, stock_atual + %s), atualizado_em = NOW()
            WHERE sku = %s
        """, (qty, sku))
    conn.commit()
    print(f"[OLTP] Stock entrada: +{qty} {sku} em {loja}")


def gerar_devolucao(conn):
    if not _txn_recentes:
        return
    txn_id = random.choice(_txn_recentes)
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO stock (sku, loja, quantidade, tipo_movimento, referencia)
            SELECT sku, loja, ABS(quantidade), 'devolucao', %s
            FROM stock WHERE referencia = %s AND tipo_movimento = 'saida'
            LIMIT 1
        """, (txn_id, txn_id))
    conn.commit()
    print(f"[OLTP] Devolução: {txn_id}")


def calcular_intervalo() -> float:
    hora       = datetime.now().hour
    is_weekend = datetime.now().weekday() >= 5
    hora_ponta = hora in range(10, 15) or hora in range(18, 22)
    if is_weekend and hora_ponta:
        return random.uniform(0.5, 2.0)
    elif is_weekend or hora_ponta:
        return random.uniform(1.5, 4.0)
    else:
        return random.uniform(4.0, 12.0)


def main():
    print(f"[OLTP Gerador] {len(SKUS_LOJA)} SKUs | A conectar a {DB_CONFIG['host']}...")
    while True:
        try:
            conn = psycopg2.connect(**DB_CONFIG, connect_timeout=10)
            conn.autocommit = False
            print("[OLTP Gerador] Conectado. A simular atividade POS/ERP...\n")
            while True:
                try:
                    r = random.random()
                    if r < 0.82:
                        txn_id = gerar_venda(conn)
                        print(f"[OLTP] Venda: {txn_id}")
                    elif r < 0.90:
                        gerar_cliente(conn)
                    elif r < 0.96:
                        gerar_entrada_stock(conn)
                    else:
                        gerar_devolucao(conn)
                    time.sleep(calcular_intervalo())
                except psycopg2.Error as e:
                    print(f"[OLTP] Erro na operação: {e}")
                    conn.rollback()
                    time.sleep(2)
        except psycopg2.OperationalError as e:
            print(f"[OLTP Gerador] Falha de ligação: {e}")
            time.sleep(10)


if __name__ == "__main__":
    main()
