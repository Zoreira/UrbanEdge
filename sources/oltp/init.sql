-- ============================================================
-- UrbanEdge OLTP INIT (CORRIGIDO)
-- ============================================================

-- 1. Bases de dados
CREATE DATABASE urbanedge_oltp;
CREATE DATABASE airflow_db;

\connect urbanedge_oltp

-- 2. Debezium user (CDC)
CREATE USER debezium WITH PASSWORD 'debezium123';

ALTER ROLE debezium WITH LOGIN;
ALTER ROLE debezium WITH REPLICATION;

GRANT CONNECT ON DATABASE urbanedge_oltp TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;

-- IMPORTANTE: permissões para CDC
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
GRANT SELECT ON TABLES TO debezium;

-- ============================================================
-- 3. TABELAS OLTP
-- ============================================================

CREATE TABLE IF NOT EXISTS produtos (
    produto_id VARCHAR(20) UNIQUE,
    sku VARCHAR(20) PRIMARY KEY,
    nome VARCHAR(200) NOT NULL,
    categoria VARCHAR(50) NOT NULL,
    subcategoria VARCHAR(50),
    marca VARCHAR(50) NOT NULL,
    preco_base NUMERIC(10,2) NOT NULL,
    stock_atual INTEGER DEFAULT 0,
    ativo BOOLEAN DEFAULT true,
    criado_em TIMESTAMP DEFAULT NOW(),
    atualizado_em TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS clientes (
    cliente_id VARCHAR(10) PRIMARY KEY,
    nome VARCHAR(100),
    email VARCHAR(150),
    segmento VARCHAR(20) DEFAULT 'regular',
    cidade VARCHAR(50),
    criado_em TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stock (
    id BIGSERIAL PRIMARY KEY,
    sku VARCHAR(20) NOT NULL REFERENCES produtos(sku),
    loja VARCHAR(60) NOT NULL,
    quantidade INTEGER NOT NULL,
    tipo_movimento VARCHAR(20) NOT NULL,
    referencia VARCHAR(40),
    timestamp_mov TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS vendas (
    transaction_id VARCHAR(40) PRIMARY KEY,
    data_venda DATE NOT NULL,
    loja VARCHAR(60) NOT NULL,
    produto_id VARCHAR(20),
    sku VARCHAR(20) NOT NULL REFERENCES produtos(sku),
    cliente_id VARCHAR(10),
    quantidade INTEGER NOT NULL,
    preco_unitario NUMERIC(10,2) NOT NULL,
    desconto_pct NUMERIC(5,4) DEFAULT 0,
    total NUMERIC(10,2) NOT NULL,
    metodo_pag VARCHAR(20) NOT NULL,
    canal VARCHAR(20) DEFAULT 'loja',
    criado_em TIMESTAMP DEFAULT NOW()
);

-- ============================================================
-- 4. PUBLICATION CDC (DEPOIS DAS TABELAS)
-- ============================================================

CREATE PUBLICATION debezium_pub
FOR TABLE vendas, clientes, stock, produtos;
