#!/usr/bin/env python3
"""
Entrada operacional unica do UrbanEdge Lakehouse.

Uso normal:
  python ops/urbanedge.py run

O comando decide automaticamente:
  - lago vazio  -> bootstrap historico completo;
  - lago com dados -> execucao incremental do dia.

Funciona em Linux, macOS e Windows porque nao depende de Bash.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time
from datetime import date
from pathlib import Path
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]

BASE_SERVICES = [
    "postgres",
    "minio",
    "minio-init",
    "nessie",
    "kafka",
    "kafka-connect",
    "debezium-init",
    "spark-master",
    "spark-worker-1",
    "trino",
    "enrichment-api",
    "airflow-init",
    "airflow",
]

LIVE_SERVICES = ["oltp-generator", "social-producer", "spark-streaming-social"]

VOLUME_DIAS = {
    "demo": 1,
    "pequeno": 2,
    "medio": 7,
    "grande": 30,
    "maximo": 365,
    "final": 1095,
    "5anos": 1825,
}

SILVER_JOBS = [
    "/app/lakehouse/processing/silver/bronze_para_silver_produtos.py",
    "/app/lakehouse/processing/silver/bronze_para_silver_clientes.py",
    "/app/lakehouse/processing/silver/bronze_para_silver_vendas.py",
    "/app/lakehouse/processing/silver/bronze_para_silver_stock.py",
    "/app/lakehouse/processing/silver/bronze_para_silver_fx.py",
    "/app/lakehouse/processing/silver/bronze_para_silver_resale.py",
    "/app/lakehouse/processing/silver/bronze_para_silver_social.py",
]


def log(msg: str = "") -> None:
    print(msg, flush=True)


def is_noisy_runtime_line(line: str) -> bool:
    stripped = line.strip()
    if not stripped:
        return True
    if " WARN " in line or line.startswith("WARN "):
        return True
    if stripped in {"COUNT(*)", "{", "}", "},", "} ],", "[ ],", "[ ]"}:
        return True
    noisy_prefixes = (
        "#",
        "Image ",
        "Container ",
        "Network ",
        "Volume ",
        "Pushing operators",
        "Pushed filters:",
        "Pushed Filters:",
        "Pushed Aggregate Functions:",
        "Pushed Group by:",
        "Post-Scan Filters:",
        "Filters evaluated",
        "Output:",
        "\"id\" :",
        "\"runId\" :",
        "\"name\" :",
        "\"timestamp\" :",
        "\"batchId\" :",
        "\"numInputRows\" :",
        "\"inputRowsPerSecond\" :",
        "\"processedRowsPerSecond\" :",
        "\"durationMs\" :",
        "\"addBatch\" :",
        "\"commitOffsets\" :",
        "\"getBatch\" :",
        "\"latestOffset\" :",
        "\"queryPlanning\" :",
        "\"triggerExecution\" :",
        "\"walCommit\" :",
        "\"stateOperators\" :",
        "\"sources\" :",
        "\"description\" :",
        "\"startOffset\" :",
        "\"endOffset\" :",
        "\"latestOffset\" :",
        "\"metrics\" :",
        "\"avgOffsetsBehindLatest\" :",
        "\"maxOffsetsBehindLatest\" :",
        "\"minOffsetsBehindLatest\" :",
        "\"sink\" :",
        "\"numOutputRows\" :",
        "\"cdc.public.",
        "\"0\" :",
        "auto.include.jmx.reporter",
        "bootstrap.servers",
        "client.",
        "connections.",
        "default.api.timeout.ms",
        "metadata.",
        "metric.",
        "metrics.",
        "receive.buffer.bytes",
        "reconnect.",
        "request.timeout.ms",
        "retries =",
        "retry.backoff.ms",
        "sasl.",
        "security.",
        "send.buffer.bytes",
        "socket.",
        "ssl.",
    )
    return stripped.startswith(noisy_prefixes)


def run_cmd(
    args: list[str],
    *,
    env: dict[str, str] | None = None,
    capture: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess:
    merged_env = os.environ.copy()
    if env:
        merged_env.update({k: str(v) for k, v in env.items() if v is not None})
    if capture:
        return subprocess.run(
            args,
            cwd=ROOT,
            env=merged_env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=check,
        )

    process = subprocess.Popen(
        args,
        cwd=ROOT,
        env=merged_env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=1,
    )
    assert process.stdout is not None
    for line in process.stdout:
        if " INFO " in line or line.startswith("INFO "):
            continue
        if is_noisy_runtime_line(line):
            continue
        print(line, end="")
    returncode = process.wait()
    if check and returncode != 0:
        raise subprocess.CalledProcessError(returncode, args)
    return subprocess.CompletedProcess(args, returncode)


def compose(*args: str, check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    return run_cmd(["docker", "compose", *args], check=check, capture=capture)


def docker_exec(
    service: str,
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    capture: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess:
    args = ["docker", "exec"]
    if env:
        for key, value in env.items():
            args.extend(["-e", f"{key}={value}"])
    args.extend([service, *command])
    return run_cmd(args, capture=capture, check=check)


def spark_submit(app: str, app_args: list[str] | None = None, env: dict[str, str] | None = None) -> None:
    app_args = app_args or []
    env = env or {}

    spark_env = {
        "PYSPARK_PYTHON": "python3.11",
        "PYSPARK_DRIVER_PYTHON": "python3.11",
        "PYTHONPATH": "/app/lakehouse/common:/app",
        "DATA_PROCESSO": env.get("DATA_PROCESSO", ""),
        "DATA_FIM": env.get("DATA_FIM", ""),
        "DIAS_HISTORICO": env.get("DIAS_HISTORICO", ""),
        "CHUNK_DIAS_BULK": env.get("CHUNK_DIAS_BULK", ""),
        "FX_DIAS_HISTORICO": env.get("FX_DIAS_HISTORICO", ""),
        "SAMPLE_ROWS_PER_TABLE": env.get("SAMPLE_ROWS_PER_TABLE", ""),
        "CDC_INCLUDE_SNAPSHOT": env.get("CDC_INCLUDE_SNAPSHOT", "false"),
        "CDC_STARTING_OFFSETS": env.get("CDC_STARTING_OFFSETS", "latest"),
        "VENDAS_BATCH_DIAS": env.get("VENDAS_BATCH_DIAS", ""),
        "STOCK_BATCH_DIAS": env.get("STOCK_BATCH_DIAS", ""),
        "RESALE_WRITE_PARTITIONS": env.get("RESALE_WRITE_PARTITIONS", ""),
        "GOLD_WRITE_PARTITIONS": env.get("GOLD_WRITE_PARTITIONS", ""),
        "RESALE_BATCH_DIAS": env.get("RESALE_BATCH_DIAS", ""),
        "QA_SCOPE": env.get("QA_SCOPE", ""),
        "MAX_PANDAS_SOCIAL_ROWS": env.get("MAX_PANDAS_SOCIAL_ROWS", ""),
        "SOCIAL_SENTIMENT_MODE": env.get("SOCIAL_SENTIMENT_MODE", ""),
        "SOCIAL_API_BATCH_SIZE": env.get("SOCIAL_API_BATCH_SIZE", ""),
        "SOCIAL_API_MAX_ROWS": env.get("SOCIAL_API_MAX_ROWS", ""),
        "SOCIAL_BATCH_DIAS": env.get("SOCIAL_BATCH_DIAS", ""),
        "SOCIAL_WRITE_PARTITIONS": env.get("SOCIAL_WRITE_PARTITIONS", ""),
        "ML_MODE": env.get("ML_MODE", ""),
        "ML_FIXED_MODEL": env.get("ML_FIXED_MODEL", ""),
        "ML_USE_REGISTRY": env.get("ML_USE_REGISTRY", ""),
        "ML_PROMOTE_BEST": env.get("ML_PROMOTE_BEST", ""),
        "ML_FORECAST_HORIZON_DAYS": env.get("ML_FORECAST_HORIZON_DAYS", ""),
        "ML_MIN_TRAINING_POINTS": env.get("ML_MIN_TRAINING_POINTS", ""),
        "ML_VALIDATION_DAYS": env.get("ML_VALIDATION_DAYS", ""),
        "ENRICHMENT_API_URL": env.get("ENRICHMENT_API_URL", "http://enrichment-api:8090"),
        "FX_API_URL": env.get("FX_API_URL", "http://enrichment-api:8090/fx/rates"),
        "SENTIMENT_API_URL": env.get("SENTIMENT_API_URL", "http://enrichment-api:8090"),
        "MINIO_ENDPOINT": env.get("MINIO_ENDPOINT", "http://minio:9000"),
        "MINIO_ACCESS": env.get("MINIO_ACCESS", "urbanedge"),
        "MINIO_SECRET": env.get("MINIO_SECRET", "urbanedge123"),
        "NESSIE_URI": env.get("NESSIE_URI", "http://nessie:19120/api/v2"),
        "POSTGRES_URL": env.get("POSTGRES_URL", "jdbc:postgresql://postgres:5432/urbanedge_oltp"),
        "POSTGRES_USER": env.get("POSTGRES_USER", "urbanedge"),
        "POSTGRES_PASS": env.get("POSTGRES_PASS", "urbanedge123"),
    }

    command = [
        "/opt/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--conf", f"spark.cores.max={env.get('SPARK_CORES_MAX', '2')}",
        "--conf", f"spark.executor.cores={env.get('SPARK_EXECUTOR_CORES', '2')}",
        "--conf", f"spark.executor.memory={env.get('SPARK_EXECUTOR_MEMORY', '2g')}",
        "--driver-memory", env.get("SPARK_DRIVER_MEMORY", "1g"),
        "--conf", "spark.ui.showConsoleProgress=false",
        "--conf", f"spark.sql.shuffle.partitions={env.get('SPARK_SQL_SHUFFLE_PARTITIONS', '32')}",
        "--conf", "spark.driver.extraJavaOptions=-Dlog4j2.rootLogger.level=WARN",
        "--conf", "spark.executor.extraJavaOptions=-Dlog4j2.rootLogger.level=WARN",
        "--conf", f"spark.sql.codegen.wholeStage={env.get('SPARK_SQL_CODEGEN_WHOLESTAGE', 'false')}",
        "--conf=spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
        "--conf", "spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog",
        "--conf", "spark.sql.catalog.iceberg.catalog-impl=org.apache.iceberg.nessie.NessieCatalog",
        "--conf", "spark.sql.catalog.iceberg.uri=http://nessie:19120/api/v2",
        "--conf", "spark.sql.catalog.iceberg.ref=main",
        "--conf", "spark.sql.catalog.iceberg.warehouse=s3a://lakehouse/",
        "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
        "--conf", "spark.hadoop.fs.s3a.access.key=urbanedge",
        "--conf", "spark.hadoop.fs.s3a.secret.key=urbanedge123",
        "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
        "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        app,
        *app_args,
    ]
    docker_exec("spark-master", command, env=spark_env)


def trino_scalar(sql: str) -> str | None:
    result = docker_exec(
        "trino",
        ["trino", "--catalog", "iceberg", "--output-format", "TSV", "--execute", sql],
        capture=True,
        check=False,
    )
    if result.returncode != 0 or not result.stdout:
        return None
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    return lines[-1] if lines else None


def data_iso(valor: str) -> str:
    try:
        return date.fromisoformat(valor).isoformat()
    except ValueError as exc:
        raise RuntimeError(f"Data invalida: {valor}. Usa o formato YYYY-MM-DD.") from exc


def tabela_trino_existe(schema: str, tabela: str) -> bool:
    count = trino_scalar(
        "SELECT count(*) FROM information_schema.tables "
        f"WHERE table_schema = '{schema}' AND table_name = '{tabela}'"
    )
    return count == "1"


def estado_lago() -> str:
    """Classifica o estado operacional do lago antes de arrancar o pipeline."""
    count = trino_scalar("SELECT count(*) FROM bronze.vendas_cdc")
    if count is None:
        return "vazio"
    try:
        if int(count) == 0:
            return "vazio"
    except ValueError:
        return "vazio"
    if not tabela_trino_existe("gold", "facto_vendas_diarias"):
        return "parcial"
    return "pronto"


def wait_for_trino(timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if trino_scalar("SELECT 1") == "1":
            return
        time.sleep(3)
    raise RuntimeError("Trino nao ficou pronto a tempo para verificar o estado do lago.")


def wait_for_enrichment_api(timeout_s: int = 180) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with urlopen("http://localhost:8090/health", timeout=5) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        time.sleep(3)
    raise RuntimeError("Enrichment API nao ficou pronta a tempo.")


def ensure_stack(build: bool, live_services: bool = True) -> None:
    args = ["up", "-d"]
    if build:
        args.extend(["--build", "--quiet-build", "--quiet-pull"])
    if not live_services:
        args.extend(BASE_SERVICES)
    compose(*args)


def start_live_services() -> None:
    compose("up", "-d", *LIVE_SERVICES)


def seed_postgres(env: dict[str, str], clientes: int) -> None:
    compose("build", "oltp-generator")
    run_cmd([
        "docker", "compose", "run", "--rm",
        "-e", f"DATA_PROCESSO={env['DATA_PROCESSO']}",
        "-e", f"DATA_FIM={env['DATA_FIM']}",
        "oltp-generator",
        "python", "-u", "seed_postgres.py",
        "--dias", env["DIAS_HISTORICO"],
        "--clientes", str(clientes),
        "--data-fim", env["DATA_PROCESSO"],
    ])


def validate(stage: str, env: dict[str, str]) -> None:
    spark_submit(
        "/app/lakehouse/quality/validar_qualidade.py",
        ["--date", env["DATA_PROCESSO"], "--stage", stage, "--scope", env.get("QA_SCOPE", "incremental")],
        env,
    )


def pipeline(env: dict[str, str], *, bootstrap: bool, demo_erros: bool = False) -> None:
    if bootstrap:
        log("\n[1/8] Bootstrap Bronze historico")
        spark_submit("/app/lakehouse/bootstrap/seed_bronze_historico.py", ["--dias", env["DIAS_HISTORICO"]], env)
    else:
        log("\n[1/8] Bootstrap saltado: lago ja tem dados")

    log("\n[2/8] Fontes batch: resale + taxas de cambio")
    if bootstrap:
        log("[2/8] Resale diario saltado: bootstrap ja gerou o historico de resale.")
    else:
        spark_submit("/app/lakehouse/ingestion/batch/resale_para_bronze.py", env=env)
    spark_submit("/app/sources/fx/fx_enriquecimento.py", env=env)

    if bootstrap:
        log("\n[3/8] CDC saltado no bootstrap para evitar duplicar historico")
    else:
        log("\n[3/8] CDC incremental")
        spark_submit("/app/lakehouse/ingestion/batch/cdc_kafka_para_bronze.py", env=env)

    if demo_erros:
        log("\n[4/8] Injecao de anomalias")
        spark_submit(
            "/app/lakehouse/quality/injetor_anomalias.py",
            ["--tipo", env["TIPO_ERRO"], "--volume", env["VOLUME_ERRO"]],
            env,
        )
    else:
        log("\n[4/8] Sem injecao de anomalias")

    log("\n[5/8] Controlo de qualidade Bronze")
    if env.get("QA_SCOPE") == "skip":
        log("Saltado: QA desativado por configuração.")
    else:
        validate("bronze", env)

    log("\n[6/8] Reference + Silver")
    spark_submit("/app/lakehouse/reference/criar_tabelas_referencia.py", env=env)
    for job in SILVER_JOBS:
        job_env = env
        if job.endswith("bronze_para_silver_social.py"):
            social_mode = env.get("SOCIAL_SENTIMENT_MODE")
            if not social_mode:
                social_mode = "bronze" if bootstrap else "api"
            job_env = {
                **env,
                "SOCIAL_SENTIMENT_MODE": social_mode,
            }
        spark_submit(job, env=job_env)

    log("\n[7/8] Controlo de qualidade Silver")
    if env.get("QA_SCOPE") == "skip":
        log("Saltado: QA desativado por configuração.")
    else:
        validate("silver", env)

    log("\n[8/8] Gold + ML + Controlo de qualidade Gold")
    spark_submit("/app/lakehouse/processing/gold/silver_para_gold.py", env=env)
    spark_submit(
        "/app/lakehouse/ml/trend_forecast.py",
        env={
            **env,
            "ML_MODE": "forecast",
            "ML_FIXED_MODEL": env.get("ML_FIXED_MODEL", "holt_winters"),
            "ML_USE_REGISTRY": env.get("ML_USE_REGISTRY", "true"),
        },
    )
    if env.get("QA_SCOPE") == "skip":
        log("Saltado: QA desativado por configuração.")
    else:
        validate("gold", env)


def command_run(args: argparse.Namespace) -> None:
    data_processo = data_iso(args.data or date.today().isoformat())
    dias = VOLUME_DIAS[args.volume]
    env = {
        "DATA_PROCESSO": data_processo,
        "DATA_FIM": data_processo,
        "DIAS_HISTORICO": str(dias),
        "SAMPLE_ROWS_PER_TABLE": "5" if args.volume == "demo" else "",
        "SPARK_CORES_MAX": os.getenv("SPARK_CORES_MAX", "4"),
        "SPARK_SQL_SHUFFLE_PARTITIONS": os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "64"),
        "SPARK_EXECUTOR_CORES": os.getenv("SPARK_EXECUTOR_CORES", "2"),
        "SPARK_EXECUTOR_MEMORY": os.getenv("SPARK_EXECUTOR_MEMORY", "2g"),
        "SPARK_DRIVER_MEMORY": os.getenv("SPARK_DRIVER_MEMORY", "1g"),
        "SPARK_SQL_CODEGEN_WHOLESTAGE": os.getenv("SPARK_SQL_CODEGEN_WHOLESTAGE", "false"),
        "CHUNK_DIAS_BULK": os.getenv("CHUNK_DIAS_BULK", "60"),
        "VENDAS_BATCH_DIAS": os.getenv("VENDAS_BATCH_DIAS", "180"),
        "STOCK_BATCH_DIAS": os.getenv("STOCK_BATCH_DIAS", "180"),
        "RESALE_WRITE_PARTITIONS": os.getenv("RESALE_WRITE_PARTITIONS", "16"),
        "GOLD_WRITE_PARTITIONS": os.getenv("GOLD_WRITE_PARTITIONS", "32"),
        "RESALE_BATCH_DIAS": os.getenv("RESALE_BATCH_DIAS", "180"),
        "CDC_STARTING_OFFSETS": os.getenv("CDC_STARTING_OFFSETS", "latest"),
        "MAX_PANDAS_SOCIAL_ROWS": os.getenv("MAX_PANDAS_SOCIAL_ROWS", "30000"),
        "SOCIAL_SENTIMENT_MODE": os.getenv("SOCIAL_SENTIMENT_MODE", ""),
        "SOCIAL_API_BATCH_SIZE": os.getenv("SOCIAL_API_BATCH_SIZE", "512"),
        "SOCIAL_API_MAX_ROWS": os.getenv("SOCIAL_API_MAX_ROWS", "5000"),
        "SOCIAL_BATCH_DIAS": os.getenv("SOCIAL_BATCH_DIAS", "180"),
        "SOCIAL_WRITE_PARTITIONS": os.getenv("SOCIAL_WRITE_PARTITIONS", "16"),
        "ML_MODE": os.getenv("ML_MODE", "forecast"),
        "ML_FIXED_MODEL": os.getenv("ML_FIXED_MODEL", "holt_winters"),
        "ML_USE_REGISTRY": os.getenv("ML_USE_REGISTRY", "true"),
        "TIPO_ERRO": args.tipo_erro,
        "VOLUME_ERRO": args.volume_erro,
    }

    log("\n============================================================")
    log("  UrbanEdge Lakehouse")
    log("============================================================")
    log(f"  Data processo: {data_processo}")
    log(f"  Volume:        {args.volume} ({dias} dias se bootstrap)")

    ensure_stack(build=args.build, live_services=False)
    wait_for_trino()
    wait_for_enrichment_api()
    estado = estado_lago()
    bootstrap = estado == "vazio"

    if bootstrap:
        log("  Estado:        lago vazio -> bootstrap historico")
        env = {
            **env,
            "QA_SCOPE": "incremental" if args.qa_scope == "auto" else args.qa_scope,
        }
        seed_postgres(env, clientes=args.clientes)
    elif estado == "pronto":
        log("  Estado:        lago com dados -> incremental")
        # O volume escolhido controla apenas a carga inicial. Em execução
        # incremental, manter DIAS_HISTORICO=1825 faria jobs como FX, Resale
        # e Social relerem/regravarem todo o histórico em vez do dia atual.
        env = {
            **env,
            "DIAS_HISTORICO": "0",
            "FX_DIAS_HISTORICO": "0",
            "QA_SCOPE": "incremental" if args.qa_scope == "auto" else args.qa_scope,
        }
    else:
        raise RuntimeError(
            "Lago parcialmente construido: ha dados em Bronze, mas a Gold principal "
            "nao existe. Faz `python ops/urbanedge.py reset -y` e volta a correr o "
            "bootstrap para evitar um incremental sobre estado incompleto."
        )
    pipeline(env, bootstrap=bootstrap, demo_erros=args.demo_erros)
    if not args.no_start_live:
        start_live_services()

    log("\n[Run] Concluido.")


def command_reset(args: argparse.Namespace) -> None:
    if not args.yes:
        resposta = input("Isto apaga volumes locais do projeto. Escreve RESET para continuar: ")
        if resposta != "RESET":
            log("[Reset] Cancelado.")
            return
    compose("down", "-v", "--remove-orphans")
    for pycache in ROOT.rglob("__pycache__"):
        shutil.rmtree(pycache, ignore_errors=True)
    log("[Reset] Concluido.")


def command_status(_: argparse.Namespace) -> None:
    ensure_stack(build=False, live_services=False)
    wait_for_trino()
    for table in [
        "bronze.vendas_cdc",
        "bronze.resale_prices",
        "bronze.social_posts",
        "bronze.stock_cdc",
        "silver.vendas_normalizadas",
        "silver.precos_revenda_diarios",
        "silver.sentimento_social_diario",
        "silver.stock_diario",
        "gold.facto_vendas_diarias",
        "gold.facto_tendencias_produto",
        "gold.facto_stock_diario",
        "gold.facto_social_produto_diario",
        "gold.facto_cliente_comportamento",
        "gold.facto_previsoes_procura",
        "gold.dimensao_produto",
        "gold.dimensao_cliente",
    ]:
        count = trino_scalar(f"SELECT count(*) FROM {table}")
        log(f"{table}: {count if count is not None else 'indisponivel'}")


def command_ml_sandbox(args: argparse.Namespace) -> None:
    ensure_stack(build=False, live_services=False)
    wait_for_trino()
    promote_best = args.promote_best or args.publish_best
    log("\n[ML Sandbox] A avaliar modelos candidatos sobre a Gold existente.")
    spark_submit(
        "/app/lakehouse/ml/trend_forecast.py",
        env={
            "ML_MODE": "evaluate",
            "ML_FIXED_MODEL": args.fixed_model,
            "ML_FORECAST_HORIZON_DAYS": str(args.horizon_days),
            "ML_PROMOTE_BEST": "true" if promote_best else "false",
            "SPARK_CORES_MAX": os.getenv("SPARK_CORES_MAX", "2"),
            "SPARK_EXECUTOR_CORES": os.getenv("SPARK_EXECUTOR_CORES", "2"),
            "SPARK_EXECUTOR_MEMORY": os.getenv("SPARK_EXECUTOR_MEMORY", "2g"),
            "SPARK_DRIVER_MEMORY": os.getenv("SPARK_DRIVER_MEMORY", "1g"),
            "SPARK_SQL_SHUFFLE_PARTITIONS": os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "32"),
        },
    )
    if promote_best:
        log("[ML Sandbox] Melhor modelo por SKU promovido para iceberg.audit.ml_model_registry.")
    log("[ML Sandbox] Concluído.")


def command_qa(args: argparse.Namespace) -> None:
    data_processo = args.data or date.today().isoformat()
    ensure_stack(build=False, live_services=False)
    wait_for_trino()
    stages = ["bronze", "silver", "gold"] if args.stage == "all" else [args.stage]
    env = {
        "DATA_PROCESSO": data_processo,
        "QA_SCOPE": args.scope,
        "SPARK_CORES_MAX": os.getenv("SPARK_CORES_MAX", "4"),
        "SPARK_EXECUTOR_CORES": os.getenv("SPARK_EXECUTOR_CORES", "2"),
        "SPARK_EXECUTOR_MEMORY": os.getenv("SPARK_EXECUTOR_MEMORY", "2g"),
        "SPARK_DRIVER_MEMORY": os.getenv("SPARK_DRIVER_MEMORY", "1g"),
        "SPARK_SQL_SHUFFLE_PARTITIONS": os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "64"),
        "SPARK_SQL_CODEGEN_WHOLESTAGE": os.getenv("SPARK_SQL_CODEGEN_WHOLESTAGE", "false"),
    }
    for stage in stages:
        validate(stage, env)
    log(f"[QA] Concluído ({args.scope}).")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Operacao local do UrbanEdge Lakehouse")
    sub = parser.add_subparsers(dest="command")

    run_p = sub.add_parser("run", help="auto: bootstrap se vazio, incremental se ja tiver dados")
    run_p.add_argument("--volume", choices=VOLUME_DIAS.keys(), default="final")
    run_p.add_argument("--data", help="Data de processo YYYY-MM-DD; por defeito, hoje")
    run_p.add_argument("--build", action="store_true", help="reconstroi imagens Docker antes de arrancar")
    run_p.add_argument("--clientes", type=int, default=1500)
    run_p.add_argument("--demo-erros", action="store_true", help="injeta anomalias antes do portao Bronze")
    run_p.add_argument("--tipo-erro", default="mixed")
    run_p.add_argument("--volume-erro", default="pequeno")
    run_p.add_argument(
        "--no-start-live",
        action="store_true",
        help="nao arranca gerador OLTP e streaming social no fim do pipeline",
    )
    run_p.add_argument(
        "--qa-scope",
        choices=["auto", "incremental", "full", "skip"],
        default="auto",
        help="auto usa incremental; full faz scans completos; skip desativa QA no pipeline",
    )
    run_p.set_defaults(func=command_run)

    reset_p = sub.add_parser("reset", help="remove containers/volumes locais")
    reset_p.add_argument("-y", "--yes", action="store_true")
    reset_p.set_defaults(func=command_reset)

    status_p = sub.add_parser("status", help="mostra contagens principais")
    status_p.set_defaults(func=command_status)

    qa_p = sub.add_parser("qa", help="executa controlos de qualidade/profiling")
    qa_p.add_argument("--stage", choices=["bronze", "silver", "gold", "all"], default="all")
    qa_p.add_argument("--scope", choices=["incremental", "full"], default="incremental")
    qa_p.add_argument("--data", help="Data de processo YYYY-MM-DD; por defeito, hoje")
    qa_p.set_defaults(func=command_qa)

    ml_p = sub.add_parser("ml-sandbox", help="avalia modelos candidatos fora do pipeline operacional")
    ml_p.add_argument("--promote-best", action="store_true",
                      help="promove o melhor modelo por SKU para o registry usado pelo pipeline")
    ml_p.add_argument("--publish-best", action="store_true",
                      help="alias legado de --promote-best")
    ml_p.add_argument("--fixed-model", default="holt_winters",
                      choices=["holt_winters", "moving_average_7d", "naive_last_value"])
    ml_p.add_argument("--horizon-days", type=int, default=30)
    ml_p.set_defaults(func=command_ml_sandbox)
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    if not args.command:
        args = parser.parse_args(["run"])
    try:
        args.func(args)
    except subprocess.CalledProcessError as exc:
        log(f"\n[Erro] Comando falhou com codigo {exc.returncode}: {' '.join(exc.cmd)}")
        if exc.stdout:
            log(exc.stdout)
        sys.exit(exc.returncode)
    except RuntimeError as exc:
        log(f"\n[Erro] {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
