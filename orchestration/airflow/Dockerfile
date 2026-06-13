FROM apache/airflow:3.2.0-python3.11

USER root

RUN apt-get update && \
    apt-get install -y default-jre-headless gcc g++ curl && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow

# Instalar pacotes + PySpark alinhado com os Workers
RUN pip install --no-cache-dir \
    duckdb==1.4.4 \
    pandas==2.2.3 \
    statsmodels==0.14.4 \
    boto3==1.35.99 \
    psycopg2-binary==2.9.10 \
    apache-airflow-providers-standard==1.12.3 \
    pyspark==3.5.5

# 2. Truque para pré-descarregar todos os JARs (Iceberg, Nessie, AWS, Kafka)
# Criamos um ficheiro vazio e mandamos o spark-submit "correr".
# Isto força o download dos pacotes para a cache do Docker de uma só vez!
RUN touch /tmp/dummy.py && \
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.95.0,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /tmp/dummy.py || true
