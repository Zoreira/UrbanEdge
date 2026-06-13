"""
lakehouse/common/spark_config_helper.py
======================================
Configuração centralizada da SparkSession para o projeto UrbanEdge.
"""

import os
from pyspark.sql import SparkSession

def build_spark(app_name: str) -> SparkSession:
    """
    Constrói uma SparkSession com todas as configurações necessárias
    para Iceberg + Nessie + MinIO S3A.
    """
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_access   = os.getenv("MINIO_ACCESS",   "urbanedge")
    minio_secret   = os.getenv("MINIO_SECRET",   "urbanedge123")
    nessie_uri     = os.getenv("NESSIE_URI",     "http://nessie:19120/api/v2")
    timezone       = os.getenv("SPARK_SQL_TIMEZONE", "Europe/Lisbon")
    shuffle_partitions = os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "32")
    whole_stage_codegen = os.getenv("SPARK_SQL_CODEGEN_WHOLESTAGE", "false")

    # ── Alocação de memória ──
    # Defaults conservadores, mas sempre configuráveis por variável de ambiente.
    if "streaming" in app_name.lower():
        driver_mem = os.getenv("SPARK_DRIVER_MEMORY", "512m")
        exec_mem = os.getenv("SPARK_EXECUTOR_MEMORY", "512m")
    else:
        driver_mem = os.getenv("SPARK_DRIVER_MEMORY", "1g")
        exec_mem = os.getenv("SPARK_EXECUTOR_MEMORY", "2g")

    spark = (
        SparkSession.builder
        .appName(app_name)
        
        # ── Recursos e Otimização Local (Estável para Docker Local) ──
        .config("spark.driver.memory", driver_mem)
        .config("spark.executor.memory", exec_mem)
        .config("spark.memory.offHeap.enabled", "false") # Evita que o OOM Killer do Docker mate o processo
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        
        # ── S3A / MinIO ──────────────────────────────────────────────
        .config("spark.hadoop.fs.s3a.endpoint",          minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key",        minio_access)
        .config("spark.hadoop.fs.s3a.secret.key",        minio_secret)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
                
        # ── Iceberg + Nessie ─────────────────────────────────────────
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "org.projectnessie.spark.extensions.NessieSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.catalog-impl",
                "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.iceberg.uri",       nessie_uri)
        .config("spark.sql.catalog.iceberg.ref",       "main")
        .config("spark.sql.catalog.iceberg.warehouse", "s3a://lakehouse/")
        .config("spark.sql.session.timeZone", timezone)
        
        # ── Otimizações Spark ──
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.sql.codegen.wholeStage", whole_stage_codegen)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
