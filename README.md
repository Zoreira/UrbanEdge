# UrbanEdge Lakehouse

UrbanEdge Lakehouse is an end-to-end data engineering project that simulates a
modern retail analytics platform using a lakehouse architecture.

The project integrates transactional data, CDC events, resale market snapshots,
social listening data, enrichment APIs and forecasting jobs into Bronze, Silver
and Gold analytical layers. It was built as a portfolio/academic project to
demonstrate the design and implementation of a complete local data platform.

## Highlights

- Batch and streaming ingestion with Apache Spark, Apache Kafka and Debezium
- Lakehouse storage with MinIO, Apache Iceberg and Nessie
- Workflow orchestration with Apache Airflow
- SQL serving with Trino
- Dimensional Gold layer prepared for BI consumption
- Demand forecasting and model evaluation workflow
- Reproducible local environment with Docker Compose
- Technical documentation for data sources, mappings and dimensional modelling

## Architecture

The platform follows a layered lakehouse approach:

- **Bronze**: raw and near-raw source data, preserving source structure
- **Silver**: cleaned, typed, normalized and deduplicated data
- **Gold**: dimensional facts, analytical metrics and forecasting outputs
- **Reference**: technical dictionaries and source-to-target mapping support

Implemented source domains include:

- PostgreSQL OLTP simulation for retail transactions, customers, products and
  stock
- Debezium CDC events published through Kafka
- Resale market snapshots
- Social listening event stream
- FX, weather and sentiment enrichment through a FastAPI service

## Tech Stack

- Python
- Apache Spark
- Apache Kafka
- Debezium
- PostgreSQL
- MinIO
- Apache Iceberg
- Nessie
- Apache Airflow
- Trino
- FastAPI
- Docker Compose

## Project Structure

```text
ops/                         Operational CLI for local runs
sources/                     Simulated source systems and producers
lakehouse/                   Bronze, Silver, Gold, quality and ML jobs
orchestration/airflow/       Airflow DAGs and Airflow image
services/                    Spark and enrichment API services
infra/                       Trino and infrastructure configuration
docs/                        Architecture and modelling documentation
```

## Local Execution

The project has a single operational entry point in Python:

```bash
python ops/urbanedge.py run
```

The command detects the lakehouse state automatically:

- if the lake is empty, it creates the initial historical dataset;
- if data already exists, it processes only the new day and new CDC events.

Run a small demonstration:

```bash
python ops/urbanedge.py reset --yes
python ops/urbanedge.py run --volume demo
```

Run a small demo including data quality errors and quarantine flows:

```bash
python ops/urbanedge.py run --volume demo --demo-erros
```

Check main table counts and platform status:

```bash
python ops/urbanedge.py status
```

Run the ML sandbox:

```bash
python ops/urbanedge.py ml-sandbox
python ops/urbanedge.py ml-sandbox --promote-best
```

The first execution can take some time because Docker images, Spark JARs and
Python dependencies need to be downloaded and built.

## Main Services

After startup, the main local services are exposed on:

- PostgreSQL: `localhost:5432`
- MinIO Console: `http://localhost:9001`
- Trino: `http://localhost:8080`
- Spark UI: `http://localhost:8081`
- Airflow: `http://localhost:8082`
- Enrichment API: `http://localhost:8090/health`

## Documentation

- [Source-to-target mapping](docs/fontes_source_to_target.md)
- [Field dictionary](docs/dicionario_campos_pt_pt.md)
- [Business report](docs/relatorio_empresarial.md)
- [BPMN documentation](docs/bpmn/README.md)
- [Dimensional model / Golfarelli DFM](docs/golfarelli/README.md)

## Implementation Status

Implemented:

- OLTP source simulation with PostgreSQL
- CDC ingestion with Debezium and Kafka
- Batch and streaming ingestion into the Bronze layer
- Silver transformations for sales, stock, products, customers, resale, social
  data and FX rates
- Gold dimensional facts and analytical metrics
- Initial historical data generation
- Data quality validation and anomaly injection for demo scenarios
- Forecasting sandbox with model evaluation metrics
- Local orchestration through Airflow and operational CLI

Planned or intentionally simplified:

- Separate e-commerce transactional source
- IoT/footfall source simulation
- Clickstream ingestion
- Final production BI deployment
- Full quantitative validation of the forecasting model

## Portfolio Note

This repository is designed for local reproducibility and portfolio review. It
demonstrates data engineering architecture, orchestration, lakehouse modelling
and analytical pipeline implementation, but it is not intended as a production
deployment template.
