"""
Helpers comuns para DAGs UrbanEdge.

Mantem a configuracao Spark/Iceberg/Nessie num unico sitio para evitar
divergencias entre pipelines Airflow.
"""

SPARK_SUBMIT = (
    "export PYSPARK_PYTHON=python3 && "
    "export PYSPARK_DRIVER_PYTHON=python3 && "
    "export PYTHONPATH=/app/lakehouse/common:/app:$PYTHONPATH && "
    "spark-submit --master spark://spark-master:7077 "
    "--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.95.0,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 "
    "--conf spark.cores.max=${SPARK_CORES_MAX:-1} "
    "--conf spark.executor.cores=${SPARK_EXECUTOR_CORES:-1} "
    "--conf spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-1024m} "
    "--driver-memory ${SPARK_DRIVER_MEMORY:-768m} "
    "--conf spark.sql.shuffle.partitions=${SPARK_SQL_SHUFFLE_PARTITIONS:-24} "
    "--conf spark.sql.codegen.wholeStage=${SPARK_SQL_CODEGEN_WHOLESTAGE:-false} "
)

NESSIE_CONF = (
    "--conf spark.sql.extensions="
    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
    "org.projectnessie.spark.extensions.NessieSparkSessionExtensions "
    "--conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog "
    "--conf spark.sql.catalog.iceberg.catalog-impl=org.apache.iceberg.nessie.NessieCatalog "
    "--conf spark.sql.catalog.iceberg.uri=http://nessie:19120/api/v2 "
    "--conf spark.sql.catalog.iceberg.ref=main "
    "--conf spark.sql.catalog.iceberg.warehouse=s3a://lakehouse/ "
    "--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 "
    "--conf spark.hadoop.fs.s3a.access.key=urbanedge "
    "--conf spark.hadoop.fs.s3a.secret.key=urbanedge123 "
    "--conf spark.hadoop.fs.s3a.path.style.access=true "
    "--conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem "
    "--conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider "
    "--conf spark.sql.session.timeZone=Europe/Lisbon "
    "--conf spark.sql.execution.arrow.pyspark.enabled=false "
)


def spark_command(script_path: str, env: dict[str, str] | None = None, args: str = "") -> str:
    env_prefix = " ".join(f"{key}={value}" for key, value in (env or {}).items())
    return " ".join(
        part for part in [env_prefix, SPARK_SUBMIT, NESSIE_CONF, script_path, args]
        if part
    )
