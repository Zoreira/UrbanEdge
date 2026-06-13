FROM python:3.11.9-slim-bookworm
WORKDIR /app

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

RUN pip install kafka-python-ng==2.2.2

# Catalogo canonico usado pelo produtor.
COPY lakehouse/common/catalogo.py .

# Produtor da fonte social simulada.
COPY sources/social/produtor_social.py .

CMD ["python", "-u", "produtor_social.py"]
