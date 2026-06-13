FROM apache/spark:3.5.5-python3

USER root

ARG MINIFORGE_VERSION=24.11.3-2
ARG MINIFORGE_SHA256=65af53dad30b3fcbd1cb1d4ad62fd3a86221464754844544558aae3a28795189

# 1. Instalar o Miniforge (A versão limpa da Comunidade Open-Source, sem Termos de Serviço!)
RUN apt-get update && apt-get install -y curl && \
    curl -sL https://github.com/conda-forge/miniforge/releases/download/${MINIFORGE_VERSION}/Miniforge3-${MINIFORGE_VERSION}-Linux-x86_64.sh -o miniforge.sh && \
    echo "${MINIFORGE_SHA256}  miniforge.sh" | sha256sum -c - && \
    bash miniforge.sh -b -p /opt/conda && \
    rm miniforge.sh && \
    /opt/conda/bin/conda install -y python=3.11 pip && \
    /opt/conda/bin/conda clean -afy && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# 2. Definir o Python do Miniforge como o principal do sistema e do Spark
ENV PATH="/opt/conda/bin:$PATH"
ENV PYSPARK_PYTHON=/opt/conda/bin/python
ENV PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python

# 3. Instalar dependencias Python que nao precisam do solver Conda
RUN pip install --no-cache-dir \
    pandas==2.2.3 \
    statsmodels==0.14.4 \
    boto3==1.35.99 \
    psycopg2-binary==2.9.10

WORKDIR /opt/spark/jars

# ============================================================
#  PORQUÊ DOWNGRADE SPARK 4.0 → 3.5?
#
#  O Apache Iceberg não publicou ainda suporte ao Spark 4.0.
#  O repositório Maven do Iceberg tem módulos até spark/v3.5:
#    iceberg-spark-runtime-3.5_2.12  ✓ existe
#    iceberg-spark-runtime-4.0_2.13  ✗ 404 em todas as versões
#
#  Spark 3.5.x é a versão LTS atual, amplamente suportada
#  pelo ecossistema Iceberg, Nessie e Kafka connectors.
#
#  VERSÕES COMPATÍVEIS:
#    Spark:          3.5.5  (Python 3, Scala 2.12)
#    Iceberg:        1.7.1  (suporte Spark 3.5, Nessie, S3)
#    Nessie ext:     0.95.0 (spark extensions para Spark 3.5)
#    Hadoop AWS:     3.3.4  (bundled no Spark 3.5)
#    AWS SDK Bundle: 1.12.700
#    PostgreSQL:     42.7.3
#    Kafka Spark:    3.5.5
# ============================================================

# Iceberg 1.7.1 para Spark 3.5 (Scala 2.12)
RUN curl -fO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar

# Nessie Spark Extensions para Spark 3.5
RUN curl -fO https://repo1.maven.org/maven2/org/projectnessie/nessie-integrations/nessie-spark-extensions-3.5_2.12/0.95.0/nessie-spark-extensions-3.5_2.12-0.95.0.jar

# AWS S3A para MinIO (Hadoop 3.3.4 é a versão bundled no Spark 3.5)
RUN curl -fO https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fO https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.700/aws-java-sdk-bundle-1.12.700.jar

# PostgreSQL JDBC
RUN curl -fO https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar

# Kafka connector para Spark 3.5 (Scala 2.12)
RUN curl -fO https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar && \
    curl -fO https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar && \
    curl -fO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar && \
    curl -fO https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

RUN chmod 644 /opt/spark/jars/*.jar

# Voltar ao utilizador padrão do Spark
USER spark
