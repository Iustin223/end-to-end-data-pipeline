# Zomato — End-to-End Cloud Data Engineering & AI Pipeline

A portfolio project that turns food-delivery data into analytics-ready datasets and natural-language insights. It combines cloud storage, a Snowflake data warehouse, dbt transformations and data quality tests, an automated Airflow workflow, and locally hosted AI models.

**35.1M source records · 10M orders · 23M order items · 7 source datasets · 4 analytical marts**

`Azure Blob Storage` · `Snowflake` · `SQL` · `dbt` · `Apache Airflow` · `Docker` · `Python` · `Ollama` · `Streamlit`

## Table of contents

- [Project background and adaptations](#project-background-and-adaptations)
- [Architecture](#architecture)
- [Dataset and scale](#dataset-and-scale)
- [Data engineering](#data-engineering)
- [Orchestration and data quality](#orchestration-and-data-quality)
- [AI applications](#ai-applications)
- [Technology stack](#technology-stack)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started)
- [Limitations and roadmap](#limitations-and-roadmap)
- [Acknowledgements and data sources](#acknowledgements-and-data-sources)

## Project background and adaptations

This project is a hands-on adaptation of [Darshil Parmar's Zomato AI Data Engineering tutorial](https://github.com/darshilparmar/zomato-ai-data-engineering-end-to-end-project). I followed the original project as a learning foundation and adapted its cloud ingestion and AI components to my own environment.

| Component | Original tutorial | My implementation |
| --- | --- | --- |
| Cloud object storage | Amazon S3 | Microsoft Azure Blob Storage |
| Snowflake ingestion | S3 storage integration and AWS IAM | Azure storage integration and external stage |
| Review enrichment and answer generation | OpenAI `gpt-4o-mini` | Local `qwen2.5:3b` served by Ollama |
| Text embeddings | OpenAI `text-embedding-3-small` | Local `nomic-embed-text` served by Ollama |
| AI runtime | Hosted OpenAI API | Local inference with an OpenAI-compatible API |

I configured the Azure-to-Snowflake ingestion path, adapted the Python AI applications to local models, and resolved host-to-container connectivity so the Dockerized Airflow enrichment task can reach Ollama on Windows. These changes remove the need for a paid OpenAI API in this implementation while retaining the original project's analytical workflow. Snowflake, Azure and local computing resources may still incur costs.

## Architecture

The system separates scheduled data processing from interactive AI applications. Snowflake is the central analytical store, while Ollama runs on the host machine and serves the local Python applications and the Dockerized enrichment task.

```mermaid
flowchart TD
    A[Zomato Dataset] --> B[Azure Blob Storage]
    B -->|COPY INTO| C[Snowflake RAW - Bronze]
    C --> D[dbt STAGING - Silver]
    D --> E[dbt MARTS - Gold]

    D --> F[AI Review Enrichment]
    F --> G[Ollama - Qwen2.5]
    G --> H[(AI.REVIEW_ENRICHED)]

    H --> I[mart_review_insights]
    D --> I

    D --> J[Nomic Embeddings]
    J --> K[(Parquet Cache)]
    K --> L[RAG Assistant]

    E --> M[Text-to-SQL]

    L --> N[Streamlit]
    M --> N

    style B fill:#0078d4,color:#fff
    style C fill:#a16207,color:#fff
    style D fill:#94a3b8,color:#111
    style E fill:#eab308,color:#111
    style G fill:#7c3aed,color:#fff
    style H fill:#29b5e8,color:#fff
    style J fill:#7c3aed,color:#fff
    style N fill:#dc2626,color:#fff
```


Solid arrows show data flow; dashed arrows represent orchestration or model access. The RAG and Text-to-SQL applications are run independently of the scheduled DAG.

## Dataset and scale

The datasets were obtained from the tutorial’s shared dataset folder. The original project describes four dimension datasets and three generated fact/review datasets; this is an educational food-delivery dataset, not verified production data from Zomato. The following counts were measured in Snowflake on December 17, 2026. They describe the RAW layer, not a per-run processing benchmark.

| Source dataset | Rows |
| --- | ---: |
| Restaurants | 148,541 |
| Users | 100,000 |
| Food | 371,561 |
| Menu | 1,179,936 |
| Orders | 10,000,000 |
| Order items | 22,998,179 |
| Reviews | 300,000 |
| **Total RAW records** | **35,098,217** |

At the same snapshot, 110 reviews had been enriched with AI. The RAG prototype searches a separate sample of up to 500 reviews and retrieves the five highest-scoring matches per question. Neither AI component has processed the entire review dataset.

## Data engineering

### 1. Cloud ingestion

Seven source datasets are organized in Azure Blob Storage. A Snowflake external stage and CSV file format provide the interface for loading them into the RAW schema with `COPY INTO`. The ingestion task uses the existing stage rather than downloading the datasets to Airflow.

![Azure Blob Storage source folders](docs/images/azure_storage.png)

### 2. Transformation and dimensional modeling

The warehouse follows a layered, medallion-inspired design:

| Layer | Responsibility |
| --- | --- |
| `RAW` | Source-aligned ingested tables |
| `STAGING` | Seven dbt views for cleaning, casting and preparing data |
| `MARTS` | Four dimensions, two facts and four analytical marts |
| `AI` | Structured review classifications and enrichment metadata |

The dimensional layer defines customer, restaurant, food and date dimensions alongside two fact tables:

| Fact table | Intended grain | Incremental key |
| --- | --- | --- |
| `fct_orders` | One row per order | `order_id` |
| `fct_order_items` | One row per order item | `order_item_id` |

Both fact models use dbt's incremental `merge` strategy and an order-timestamp watermark to limit subsequent processing. The current watermark is designed for newer records; late-arriving or updated historical records require additional handling.

<details>
<summary>Snowflake warehouse structure</summary>

![Snowflake RAW, STAGING and MARTS objects](docs/images/snowflake_warehouse.png)

</details>

### 3. Business analytics marts

| Data mart | Grain | Example metrics |
| --- | --- | --- |
| `mart_daily_city_revenue` | Date × city | Orders, delivered orders, cancellation rate, GMV, AOV |
| `mart_restaurant_performance` | Restaurant | Orders, delivered revenue, average rating and delivery time |
| `mart_delivery_sla` | City × hour of day | Delivered orders, p50 and p90 delivery times |
| `mart_review_insights` | City × topic × sentiment | Review counts, average sentiment and rating, flagged issues |

GMV is defined in this project as delivered sales amount. AOV uses delivered orders as its denominator. Revenue is not profit; the current marts do not model operating costs or net margins.

### 4. Data lineage

The dbt dependency graph documents the flow from source tables to staging, facts, dimensions and analytical marts, including the AI-enriched review source and its downstream mart.

![dbt model lineage graph](docs/images/dbt_lineage.png)

## Orchestration and data quality

Apache Airflow 3.0.3 runs with Docker Compose, LocalExecutor and PostgreSQL for metadata. dbt runs in a dedicated Python virtual environment inside the Airflow image.

The `zomato_batch` DAG is scheduled daily with catchup disabled and four sequential tasks:

```mermaid
flowchart LR
    A[reload_raw] --> B[dbt_build_core] --> C[enrich_reviews] --> D[dbt_build_ai]
```

| Task | Responsibility |
| --- | --- |
| `reload_raw` | Load source files from Azure into Snowflake RAW |
| `dbt_build_core` | Build and test the core dbt models, excluding the `ai` tag |
| `enrich_reviews` | Classify a batch of previously unenriched reviews |
| `dbt_build_ai` | Build and test selected AI-tagged resources |

The default success-based task dependencies prevent downstream processing when an upstream task fails. The enrichment script reports failure when it finds reviews to process but none are successfully classified.

**Execution evidence:** the manual DAG run shown below completed all four tasks successfully on December 16, 2026, in 1 minute and 28 seconds. This is an observed incremental workflow run, not the time required to ingest or process the full 35 million records from scratch.

![Successful four-task Airflow DAG run](docs/images/airflow_pipeline.png)

Data quality checks include:

- Uniqueness and non-null checks for selected staging and fact identifiers.
- Referential integrity between orders and customers.
- Accepted values for order status.
- A custom SQL test for positive order-item quantities.

## AI applications

### 1. AI-powered review enrichment

[`ai/enrich_reviews.py`](ai/enrich_reviews.py) uses Qwen2.5 3B through Ollama to transform unstructured review text into structured, queryable attributes:

| Attribute | Purpose |
| --- | --- |
| `sentiment_label` | Positive, negative or neutral |
| `sentiment_score` | Model-estimated sentiment on a requested -1 to 1 scale |
| `topic` | Food quality, delivery, pricing, service, packaging or other |
| `key_issue` | Short issue description, or NULL when no issue is identified |
| `model`, `enriched_at` | Model and processing-time metadata |

The script selects review IDs not already present in `AI.REVIEW_ENRICHED`, classifies them through the local model and inserts successful results in batches. The current batch size is five reviews per run. dbt then combines enriched records with the staging review data to produce `mart_review_insights`.

This component demonstrates how generative AI can enrich an analytical warehouse without retraining a model or paying a hosted LLM fee for each request.

### 2. Retrieval-Augmented Generation (RAG)

[`ai/rag_chat.py`](ai/rag_chat.py) is a Streamlit application that answers questions about customer feedback using retrieved review text as evidence.

```mermaid
flowchart TD
    A[Snowflake STG_REVIEWS] --> B[Sample up to 500 reviews]
    B --> C[Nomic embedding model<br/>Batches of 32]
    C --> D[(Parquet cache)]
    Q[User question] --> E[Question embedding]
    D --> F[Cosine similarity ranking]
    E --> F
    F --> G[Top 5 review texts]
    G --> H[Augmented prompt]
    Q --> H
    H --> I[Qwen2.5 3B via Ollama]
    I --> J[Answer and retrieved evidence]
```

- **Retrieval:** NumPy compares the question embedding with cached review embeddings and ranks the results.
- **Augmentation:** The original question is combined with the retrieved review texts and metadata.
- **Generation:** Qwen produces an answer from the supplied context.

Embeddings are generated with `nomic-embed-text` and persisted locally in Parquet to avoid recomputing them at each application restart. The interface displays retrieved review IDs, comments, ratings and similarity scores for traceability. Answers are limited to the sampled evidence and should not be interpreted as population-wide statistics.

![RAG assistant with retrieved reviews and similarity scores](docs/images/rag_assistant.png)

### 3. Natural-language Text-to-SQL

[`ai/text_to_sql.py`](ai/text_to_sql.py) converts English business questions into Snowflake SQL using a schema-aware prompt and Qwen2.5 3B. The Streamlit application displays generated SQL, executes queries that pass its basic checks, and renders results as tables or bar charts where applicable.

Example questions:

- Top 10 cities by GMV.
- Top 10 restaurants by revenue.
- How many orders were placed by payment method?
- Average delivery time by city, sorted from highest to lowest (top 20).

The application is a prototype: its keyword-based SQL checks are not a complete security boundary, and generated queries must be validated for both syntax and business meaning. A dedicated read-only role, updated schema metadata and stronger SQL validation are planned improvements.

**Execution example:** the application generated and executed a city-level delivery-time query against `FCT_ORDERS`, ordered by average delivery time in descending order and limited to 20 results. The interface reported 20 returned rows. The screenshot shows part of the generated SQL and the first visible result rows; it is a demonstration of the workflow, not an independent validation of the full SQL or delivery-time metric.

![Text-to-SQL assistant displaying average delivery time by city and query results](docs/images/text_to_sql.png)

## Technology stack

| Technology | Role |
| --- | --- |
| Microsoft Azure Blob Storage | Cloud object storage for source CSV files |
| Snowflake | Cloud data warehouse and analytical SQL execution |
| dbt Core / dbt-snowflake | Transformation, incremental models, tests and lineage |
| Apache Airflow | Scheduled workflow orchestration |
| Docker / Docker Compose | Containerized development environment |
| PostgreSQL | Airflow metadata database |
| Python | Enrichment, retrieval and AI application logic |
| Ollama / Qwen2.5 3B | Local LLM inference |
| Nomic Embed Text / NumPy | Embedding generation and vector similarity |
| Pandas / PyArrow / Parquet | Tabular data processing and persistent cache |
| Streamlit | Interactive RAG and Text-to-SQL interfaces |

## Repository structure

```text
.
├── ai/
│   ├── enrich_reviews.py
│   ├── rag_chat.py
│   └── text_to_sql.py
├── airflow/
│   ├── dags/
│   │   └── zomato_batch.py
│   ├── Dockerfile
│   └── docker-compose.yaml
├── zomato_data/
│   ├── macros/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── tests/
│   └── dbt_project.yml
├── docs/
│   └── images/
├── .gitignore
└── README.md
```

## Getting started

The repository contains the pipeline and application source code. It currently assumes an existing Azure/Snowflake setup; the full infrastructure bootstrap, source data and reusable configuration templates are not included. The following steps describe the local development workflow rather than a one-command deployment.

### Prerequisites

- Azure Blob Storage with the seven source datasets, arranged using the paths in the DAG.
- Snowflake with database `ZOMATO`, the RAW schema and tables, external stage `ZOMATO_RAW_STAGE`, CSV file format, an appropriately authorized role and a warehouse (the Compose configuration uses `ZOMATO_WH` and `DBT_ROLE`).
- Python, Docker Desktop with Docker Compose, and Ollama.
- Local Snowflake credentials in `ai/.env` and `airflow/.env` as needed, and a valid dbt profile in `airflow/profile/profiles.yml`. These files are intentionally excluded from Git.

### 1. Clone the repository

```bash
git clone https://github.com/Iustin223/end-to-end-data-pipeline.git
cd end-to-end-data-pipeline
```

### 2. Prepare the local AI environment

```bash
python -m pip install openai python-dotenv numpy pandas pyarrow streamlit "snowflake-connector-python[pandas]"
ollama pull qwen2.5:3b
ollama pull nomic-embed-text
```

Start Ollama and verify that its API responds at `http://localhost:11434/api/tags`. The Streamlit applications use localhost, whereas the Airflow enrichment task uses `host.docker.internal:11434` to reach Ollama on the host. Ensure the container can access the host API; keep the unauthenticated Ollama service restricted to trusted local connections.

### 3. Configure and run the pipeline

Populate the local environment files with the Snowflake account, user and password, and supply warehouse, database and schema settings as needed by the Python scripts. Configure the local dbt profile to match the project's profile name and target. Do not commit credentials.

```bash
cd airflow
docker compose up -d --build
docker compose ps
```

Open Airflow at <http://localhost:8080>, enable `zomato_batch` and trigger a run. Verify each task completes successfully. The Compose file contains development-only authentication defaults; do not expose this setup publicly.

### 4. Run the interactive applications

From the repository root, in separate terminals:

```bash
cd ai
python -m streamlit run rag_chat.py --server.port 8501
```

```bash
cd ai
python -m streamlit run text_to_sql.py --server.port 8502
```

The first RAG run builds its local embedding cache; subsequent launches reuse it. Snowflake usage and local computing resources may still incur costs even though model inference is local.


## Acknowledgements and data sources

Credit to **Darshil Parmar** for the original end-to-end project, educational walkthrough and shared datasets. This repository documents my adapted implementation; it is not presented as an independently originated project.

- [Original video tutorial / playlist (YouTube)](https://www.youtube.com/watch?v=kYwaNMQ3XT8&list=PLBJe2dFI4sgvQTNNkI3ETYJgNPR4CBpFd)
- [Original GitHub repository](https://github.com/darshilparmar/zomato-ai-data-engineering-end-to-end-project)
- [Source dataset folder (Google Drive)](https://drive.google.com/drive/folders/1FEnGWMHhHzzTUCZOw1-YnH2v3DMuM-rs)

This is an educational portfolio project and is not affiliated with Zomato. Raw datasets are not redistributed in this repository; consult the original source for usage and redistribution terms.
