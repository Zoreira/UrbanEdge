"""
orchestration/airflow/dags/pipeline_diario.py
================================================================================
Pipeline ETL diário UrbanEdge — executa às 02:00 todos os dias.

  - REMOVIDO: IoT (Footfall), Clickstream, E-commerce silo.
  - MANTIDO: Vendas (agora integra online/loja no OLTP), Stock, Clientes, 
    Redes Sociais (com inferência RoBERTa), Resale e Taxas de cambio.
  - MANTIDO: Portões de Qualidade rígidos (Bronze, Silver, Gold).

DECISÃO ARQUITECTURAL — FX EM BRONZE + SILVER:
  As taxas de câmbio são uma fonte externa pequena mas relevante para auditoria.
  O job fx_enriquecimento grava a fotografia raw em bronze.taxas_cambio_raw.
  A transformação bronze_para_silver_fx cria silver.taxas_cambio. A Silver
  Resale usa a tabela curada para converter preços internacionais para EUR.

DEPENDÊNCIAS DO AIRFLOW:
  Grupo A — Ingestão Bronze (em paralelo):
    cdc_kafka_para_bronze, resale_para_bronze, fx_enriquecimento

  Controlo de qualidade Bronze:
    qa_bronze → aguarda todo o Grupo A + Tabelas de Referência (MDM)

  FX Bronze/Silver:
    fx_enriquecimento → escreve bronze.taxas_cambio_raw
    bronze_para_silver_fx → escreve silver.taxas_cambio

  Grupo B — Silver (em paralelo, aguardam qa_bronze):
    vendas, produtos, clientes, stock, social, fx
    resale → aguarda também bronze_para_silver_fx

  Controlo de qualidade Silver:
    qa_silver → aguarda todo o Grupo B

  Grupo C — Gold + ML (em sequência):
    silver_para_gold → gerar_previsao_procura

  Controlo de qualidade Gold:
    qa_gold → aguarda gerar_previsao_procura

  Notificação:
    publicar_resultados_bi → aguarda qa_gold
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from common import spark_command

default_args = {
    "owner": "urbanedge",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="pipeline_diario",
    description="Pipeline ETL diário UrbanEdge: Bronze → QA → Silver → QA → Gold → QA → BI",
    schedule="0 2 * * *",
    start_date=datetime(2026, 4, 18),
    catchup=False,
    default_args=default_args,
    max_active_tasks=4,
    tags=["urbanedge", "etl", "daily", "governed"],
) as dag:

    # ══════════════════════════════════════════════════════════════
    #  GRUPO A — INGESTÃO BRONZE (paralelo)
    #  FX corre num ramo próprio porque também produz Silver curada.
    # ══════════════════════════════════════════════════════════════

    cdc_para_bronze = BashOperator(
        task_id="cdc_kafka_para_bronze",
        bash_command=spark_command(
            "/app/lakehouse/ingestion/batch/cdc_kafka_para_bronze.py"
        ),
    )

    resale_para_bronze = BashOperator(
        task_id="resale_para_bronze",
        bash_command=spark_command(
            "/app/lakehouse/ingestion/batch/resale_para_bronze.py",
            env={"DATA_PROCESSO": "{{ ds }}"},
        ),
    )

    # Tabelas de referência MDM — necessárias antes da Silver
    reference_tables = BashOperator(
        task_id="criar_tabelas_referencia",
        bash_command=spark_command(
            "/app/lakehouse/reference/criar_tabelas_referencia.py"
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  FX — BRONZE RAW
    #  Corre em paralelo com o Grupo A, mas o controlo Bronze espera por ele
    #  porque FX é uma fonte externa auditável.
    #  A Silver é criada depois por bronze_para_silver_fx.
    # ══════════════════════════════════════════════════════════════

    fx_enriquecimento = BashOperator(
        task_id="fx_enriquecimento",
        bash_command=spark_command(
            "/app/sources/fx/fx_enriquecimento.py",
            env={
                "DATA_PROCESSO": "{{ ds }}",
                "ENRICHMENT_API_URL": "http://enrichment-api:8090",
                "FX_API_URL": "http://enrichment-api:8090/fx/rates",
            },
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  CONTROLO DE QUALIDADE BRONZE — T_QA_Bronze do BPMN
    # ══════════════════════════════════════════════════════════════

    qa_bronze = BashOperator(
        task_id="qa_portao_bronze",
        bash_command=spark_command(
            "/app/lakehouse/quality/validar_qualidade.py",
            args="--date {{ ds }} --stage bronze --scope incremental",
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  GRUPO B — SILVER (paralelo, aguardam qa_bronze)
    # ══════════════════════════════════════════════════════════════

    silver_vendas = BashOperator(
        task_id="bronze_para_silver_vendas",
        bash_command=spark_command(
            "/app/lakehouse/processing/silver/bronze_para_silver_vendas.py",
            env={"DATA_PROCESSO": "{{ ds }}"},
        ),
    )

    silver_clientes = BashOperator(
        task_id="bronze_para_silver_clientes",
        bash_command=spark_command(
            "/app/lakehouse/processing/silver/bronze_para_silver_clientes.py"
        ),
    )

    silver_produtos = BashOperator(
        task_id="bronze_para_silver_produtos",
        bash_command=spark_command(
            "/app/lakehouse/processing/silver/bronze_para_silver_produtos.py"
        ),
    )

    silver_social = BashOperator(
        task_id="bronze_para_silver_social",
        bash_command=spark_command(
            "/app/lakehouse/processing/silver/bronze_para_silver_social.py",
            env={
                "DATA_PROCESSO": "{{ ds }}",
                "ENRICHMENT_API_URL": "http://enrichment-api:8090",
                "SOCIAL_SENTIMENT_MODE": "api",
                "SOCIAL_API_BATCH_SIZE": "512",
            },
        ),
    )

    silver_resale = BashOperator(
        task_id="bronze_para_silver_resale",
        bash_command=spark_command(
            "/app/lakehouse/processing/silver/bronze_para_silver_resale.py",
            env={"DATA_PROCESSO": "{{ ds }}"},
        ),
    )

    silver_stock = BashOperator(
        task_id="bronze_para_silver_stock",
        bash_command=spark_command(
            "/app/lakehouse/processing/silver/bronze_para_silver_stock.py",
            env={"DATA_PROCESSO": "{{ ds }}"},
        ),
    )

    silver_fx = BashOperator(
        task_id="bronze_para_silver_fx",
        bash_command=spark_command(
            "/app/lakehouse/processing/silver/bronze_para_silver_fx.py",
            env={"DATA_PROCESSO": "{{ ds }}"},
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  CONTROLO DE QUALIDADE SILVER — T_QA_Silver do BPMN
    # ══════════════════════════════════════════════════════════════

    qa_silver = BashOperator(
        task_id="qa_portao_silver",
        bash_command=spark_command(
            "/app/lakehouse/quality/validar_qualidade.py",
            args="--date {{ ds }} --stage silver --scope incremental",
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  GRUPO C — GOLD + ML (sequencial)
    # ══════════════════════════════════════════════════════════════

    silver_para_gold = BashOperator(
        task_id="silver_para_gold",
        bash_command=spark_command(
            "/app/lakehouse/processing/gold/silver_para_gold.py",
            env={"DATA_PROCESSO": "{{ ds }}"},
        ),
    )

    gerar_previsao_procura = BashOperator(
        task_id="gerar_previsao_procura",
        bash_command=spark_command(
            "/app/lakehouse/ml/trend_forecast.py",
            env={
                "MINIO_ENDPOINT": "http://minio:9000",
                "MINIO_ACCESS": "urbanedge",
                "MINIO_SECRET": "urbanedge123",
                "ML_MODE": "forecast",
                "ML_FIXED_MODEL": "holt_winters",
                "ML_USE_REGISTRY": "true",
                "DATA_PROCESSO": "{{ ds }}",
            },
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  CONTROLO DE QUALIDADE GOLD — T_QA_Gold do BPMN
    # ══════════════════════════════════════════════════════════════

    qa_gold = BashOperator(
        task_id="qa_portao_gold",
        bash_command=spark_command(
            "/app/lakehouse/quality/validar_qualidade.py",
            args="--date {{ ds }} --stage gold --scope incremental",
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  NOTIFICAÇÃO BI — T_Notify do BPMN
    # ══════════════════════════════════════════════════════════════

    publicar_bi = BashOperator(
        task_id="publicar_resultados_bi",
        bash_command=(
            "echo '[Pipeline] ✅ Gold certificada em {{ ds }}. "
            "Dados disponíveis para BI e ciência de dados.' && "
            "echo '[Pipeline] Tabelas Gold: facto_vendas_diarias, facto_tendencias_produto, "
            "facto_stock_diario, facto_social_produto_diario, facto_previsoes_procura' && "
            "echo '[Pipeline] Dimensões: dimensao_produto, dimensao_marca, dimensao_loja, "
            "dimensao_tempo, dimensao_cliente'"
        ),
    )

    # ══════════════════════════════════════════════════════════════
    #  GRAFO DE DEPENDÊNCIAS
    # ══════════════════════════════════════════════════════════════

    # Grupo A → Controlo Bronze
    ingestao_bronze = [cdc_para_bronze, resale_para_bronze, fx_enriquecimento]
    ingestao_bronze >> qa_bronze

    # MDM corre em paralelo com o Grupo A (independente do OLTP)
    reference_tables >> qa_bronze

    # Controlo Bronze → Silver
    silver_todas = [
        silver_vendas,
        silver_produtos,
        silver_clientes,
        silver_social,
        silver_resale,
        silver_stock,
        silver_fx,
    ]
    qa_bronze >> silver_todas

    # silver_resale precisa de FX Silver (taxas de câmbio para conversão EUR).
    # Dependência explícita bronze_para_silver_fx → silver_resale
    # garante que as taxas estão disponíveis antes da agregação de preços.
    silver_fx >> silver_resale

    # Controlo Silver → Gold → previsão operacional → Controlo Gold → BI
    silver_todas >> qa_silver
    qa_silver >> silver_para_gold >> gerar_previsao_procura >> qa_gold >> publicar_bi
