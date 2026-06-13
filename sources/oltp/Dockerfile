FROM python:3.11.9-slim-bookworm
WORKDIR /app

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

RUN pip install psycopg2-binary==2.9.10

# Catalogo canonico usado pelos geradores.
COPY lakehouse/common/catalogo.py .

# Scripts da fonte OLTP/ERP simulada.
COPY sources/oltp/seed_postgres.py .
COPY sources/oltp/gerador_oltp.py .
COPY sources/oltp/init.sql .

CMD ["sh", "-c", "python -u gerador_oltp.py"]
