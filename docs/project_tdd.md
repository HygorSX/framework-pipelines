# Documento de Design Técnico (TDD)
## Pipeline de Dados Ponta a Ponta com Arquitetura Medalhão

| | |
|---|---|
| **Projeto** | Pipeline Medalhão — MySQL → Delta Lake → Postgres |
| **Autor** | — |
| **Status** | Rascunho para estudo/portfólio (v2 — simplificado) |
| **Versão** | 2.0 |
| **Data** | Julho/2026 |
| **Público-alvo** | Você mesmo, durante a codificação (guia de referência) |

---

## Sumário

1. [Visão Geral da Arquitetura](#1-visão-geral-da-arquitetura)
2. [Estrutura de Repositório](#2-estrutura-de-repositório)
3. [Definição das Camadas (Medalhão)](#3-definição-das-camadas-medalhão)
4. [Estratégia de Orquestração](#4-estratégia-de-orquestração)
5. [Recomendações de Código](#5-recomendações-de-código)
6. [Roadmap Sugerido](#6-roadmap-sugerido-fora-do-escopo-inicial)

---

## 1. Visão Geral da Arquitetura

### 1.1 Papel de cada componente

Ajuste importante em relação à v1: o **DuckDB não é mais a origem** do pipeline — ele vira uma **ferramenta de carga inicial (loader)**, usada uma única vez para popular a origem de verdade.

| Componente | Papel | Quando entra em ação |
|---|---|---|
| **Dataset público** (CSV/Parquet baixado) | Massa de dados inicial | Uma vez, no setup |
| **DuckDB** | Utilitário que lê o dataset público e carrega o **MySQL** | Script de setup, fora da orquestração recorrente |
| **MySQL** | **Origem transacional** (o "sistema produtivo" simulado) | Fonte que o pipeline extrai de fato |
| **Delta Lake (MinIO)** | Data Lake — Bronze, Silver e Gold | Todo o processamento recorrente (Spark) |
| **PostgreSQL** | **Destino Gold** — Data Mart de consumo analítico | Carga final, para BI/consultas |
| **Apache Airflow** | Orquestração de tudo, exceto a carga inicial no MySQL | Recorrente (diário/incremental) |

Ou seja: a carga do dataset público → MySQL é um **passo de setup** (rodado uma vez via script/Makefile), não uma DAG do Airflow — assim como, em um cenário real, você não fica orquestrando a carga inicial de um sistema transacional, só a extração recorrente dele.

DuckDB tem uma extensão que conecta diretamente em um MySQL (`ATTACH ... (TYPE mysql)`), o que torna esse loader bem simples:

```sql
INSTALL mysql;
LOAD mysql;

ATTACH 'host=localhost user=root password=... database=source_db' AS mysql_db (TYPE mysql);

CREATE TABLE mysql_db.orders AS
SELECT * FROM read_csv('loader/data/orders.csv');
```

### 1.2 Fluxo de dados

```
┌─────────────────────┐
│  Dataset público       │  CSV/Parquet baixado (ex: e-commerce, vendas)
│  (CSV/Parquet)         │
└──────────┬───────────┘
           │  carga única (script de setup, usa DuckDB p/ ler e escrever)
           ▼
┌─────────────────────┐
│        MySQL           │  ORIGEM — sistema transacional simulado
│  (docker container)    │  É daqui que o pipeline extrai de verdade
└──────────┬───────────┘
           │  EXTRAÇÃO (Spark lê via JDBC — recorrente, orquestrado)
           ▼
┌─────────────────────┐
│   BRONZE (raw)         │  Cópia fiel da origem + metadados técnicos
│   Delta Lake            │  Append-only, particionado por data de ingestão
│   (MinIO, bucket bronze)│
└──────────┬───────────┘
           │  Spark: limpeza, dedup, validação
           ▼
┌─────────────────────┐
│   SILVER (clean)       │  Schema tipado, deduplicado, validado
│   Delta Lake            │  Registros inválidos → quarentena
│   (MinIO, bucket silver)│
└──────────┬───────────┘
           │  Spark: star schema, SCD2
           ▼
┌─────────────────────┐
│   GOLD (curated)       │  Fatos + Dimensões
│   Delta Lake            │
│   (MinIO, bucket gold)  │
└──────────┬───────────┘
           │  Spark JDBC write (upsert)
           ▼
┌─────────────────────┐
│     PostgreSQL         │  Data Mart de consumo analítico
│  (schema: gold)        │  BI / dashboards / SQL ad-hoc
└─────────────────────┘

Orquestração recorrente (a partir da extração): Apache Airflow
```

### 1.3 Resumo por camada

| Camada | Formato | Storage | Mutabilidade |
|---|---|---|---|
| Origem | Tabelas relacionais | MySQL | Mutável (transacional) |
| Bronze | Delta Lake | MinIO | Append-only, imutável |
| Silver | Delta Lake | MinIO | Upsert (merge) por chave de negócio |
| Gold | Delta Lake + Postgres | MinIO + Postgres | Upsert / SCD2 |

### 1.4 Stack consolidada

| Componente | Tecnologia | Papel |
|---|---|---|
| Dataset inicial | Público (CSV/Parquet) | Massa de dados real para popular a origem |
| Loader | DuckDB | Carrega o dataset público no MySQL (setup, uma vez) |
| Origem transacional | MySQL | Fonte extraída recorrentemente pelo Spark |
| Processamento | Apache Spark (PySpark) | Todas as transformações Bronze→Silver→Gold |
| Formato de tabela | Delta Lake | ACID, `MERGE`, schema evolution, time travel |
| Object storage | MinIO (S3-compatible) | Data Lake físico (Bronze/Silver/Gold) |
| Orquestração | Apache Airflow 3.x | Agendamento, dependências, retries |
| Destino analítico | PostgreSQL | Data Mart / Star Schema para BI |
| Containerização | Docker Compose | Sobe MySQL, MinIO, Postgres, Airflow e Spark localmente |

---

## 2. Estrutura de Repositório

Estrutura enxuta, mantendo os mesmos princípios da v1, só com menos pastas/aninhamento — dá pra crescer depois se o projeto exigir.

```
data-pipeline-medallion/
│
├── dags/
│   ├── bronze_ingestion_dag.py
│   ├── silver_processing_dag.py
│   ├── gold_processing_dag.py
│   └── common/
│       └── default_args.py        # retries, alertas padrão, reutilizados pelas 3 DAGs
│
├── jobs/                          # scripts Spark, chamados via spark-submit pelo Airflow
│   ├── bronze/
│   │   └── ingest_mysql_to_bronze.py
│   ├── silver/
│   │   └── build_silver_<entidade>.py
│   ├── gold/
│   │   └── build_gold_<entidade>.py
│   └── common/
│       ├── spark_session.py       # factory da SparkSession (configs Delta + MinIO)
│       ├── io.py                  # read_delta/write_delta padronizados
│       └── data_quality.py        # validações genéricas (nulos, unicidade, ranges)
│
├── loader/                        # setup único: popula a origem (MySQL)
│   ├── data/                      # dataset público baixado (csv/parquet)
│   └── load_dataset_to_mysql.py   # usa DuckDB para ler o dataset e escrever no MySQL
│
├── tests/
│   ├── test_transformations.py    # testa funções puras de jobs/common e jobs/*
│   └── conftest.py                # fixture de SparkSession local
│
├── docker/
│   └── docker-compose.yaml        # mysql + minio + postgres + airflow + spark
│
├── config/
│   └── settings.yaml              # buckets, nomes de tabelas, conexões
│
├── docs/
│   └── TDD.md                     # este documento
│
├── .env.example
├── requirements.txt
├── Makefile                       # make setup / make up / make test
└── README.md
```

**Princípios mantidos:**

- **DAGs finas**: `dags/` só orquestra (`SparkSubmitOperator` apontando para `jobs/`), zero lógica de transformação ali dentro.
- **`jobs/common/` como biblioteca interna**: leitura/escrita e qualidade de dados isoladas em funções puras, testáveis sem cluster.
- **Configuração fora do código**: `settings.yaml` + variáveis de ambiente — nunca hardcoded nos jobs.
- **Setup separado do recorrente**: `loader/` roda uma vez (fora do Airflow); `dags/` + `jobs/` rodam recorrentemente.

Se o projeto crescer (mais entidades, mais times), dá pra evoluir para a estrutura mais granular da v1 (schemas versionados, ADRs, testes de integração separados) sem quebrar nada — mas para o MVP de portfólio, isso aqui já cobre bem os fundamentos.

---

## 3. Definição das Camadas (Medalhão)

### 3.1 Bronze — Extração (Raw)

**Objetivo:** capturar os dados do MySQL exatamente como estão, sem regra de negócio, com trilha de auditoria imutável.

**O que acontece:**

1. **Extração via JDBC**: Spark lê as tabelas do MySQL (`spark.read.jdbc(...)`, driver `mysql-connector-j`). É o cenário mais realista possível — o mesmo padrão usado para extrair de qualquer RDBMS em produção.

2. **Nenhuma transformação de regra de negócio.** No máximo, casts mínimos para persistir o dado sem perda.

3. **Metadados técnicos adicionados em toda tabela Bronze:**
   - `_ingestion_timestamp` (timestamp UTC da extração)
   - `_source_system` (`"mysql_source_db"`)
   - `_batch_id` (id do run do Airflow)
   - `_ingestion_date` (partição)

4. **Estratégia de carga:**
   - **Full snapshot** para tabelas pequenas/dimensão (sobrescrevendo a partição do dia).
   - **Incremental por watermark** (`updated_at > última_extração`) para tabelas de fato, evitando reprocessar tudo a cada execução.

5. **Armazenamento:** Delta Lake, particionado por `_ingestion_date`. Append-only — nunca `UPDATE`/`DELETE` na Bronze.

---

### 3.2 Silver — Limpeza, Padronização e Deduplicação

**Objetivo:** dados confiáveis, schema forte, sem duplicidade e com qualidade validada — ainda no grão original, prontos para modelagem.

1. **Tipagem explícita** (cast para `date`, `decimal`, `int` etc. — nunca inferência automática).

2. **Padronização**: trim/normalização de strings, formatos de data/hora unificados, normalização de categóricos.

3. **Deduplicação** via window function, mantendo a linha mais recente por chave de negócio:

```python
from pyspark.sql import Window
from pyspark.sql import functions as F

window_spec = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())

df_deduped = (
    df_bronze
    .withColumn("_rn", F.row_number().over(window_spec))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)
```

4. **Data Quality**: colunas obrigatórias não nulas, chaves únicas após deduplicação, ranges válidos, integridade referencial leve entre tabelas Silver. Comece com validações customizadas em PySpark (simples e transparente); evolua depois para **Great Expectations** ou **Pandera**.

5. **Quarentena (dead-letter pattern)**: registros que falham na validação vão para `silver_<entidade>_rejected`, com `_rejection_reason` — nunca descarte silencioso.

6. **Merge/Upsert via Delta**, refletindo o estado mais atual dos dados:

```python
delta_table.alias("target").merge(
    df_novos_registros.alias("source"),
    "target.order_id = source.order_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()
```

7. **Particionamento** por coluna de negócio relevante (ex: `order_date` truncada por mês).

---

### 3.3 Gold — Modelagem Dimensional (Star Schema)

**Objetivo:** modelo otimizado para consulta analítica, fácil de entender via BI.

```
                     ┌───────────────────┐
                     │   dim_customer     │
                     │  customer_sk (PK)  │
                     │  customer_id (BK)  │
                     │  valid_from/to     │ ← SCD Type 2
                     └─────────┬─────────┘
                               │
┌───────────────┐    ┌────────┴─────────┐    ┌───────────────┐
│   dim_product   ├────┤   fact_orders    ├────┤    dim_date    │
│ product_sk (PK) │    │  order_sk (PK)   │    │  date_sk (PK)  │
└───────────────┘    │  quantity, total  │    └───────────────┘
                     └───────────────────┘
```

- **Grão da fato**: item de pedido (`order_item`), não o pedido inteiro.
- **Chaves substitutas (`_sk`)**: geradas na Gold, desacoplando o modelo analítico das chaves técnicas da origem.
- **SCD Type 2** em dimensões que mudam ao longo do tempo (`valid_from`, `valid_to`, `is_current`).
- **`dim_date`**: gerada uma única vez por script separado, não vem da origem.
- **Métricas na fato** apenas no grão compatível (`quantity`, `unit_price`, `total_amount`) — agregações maiores ficam para a camada de consumo/BI.

**Carga final:**

1. Gold gravada em Delta Lake no MinIO (fonte de verdade, versionada).
2. Job de "load" lê a Gold do lake e grava no **PostgreSQL** via JDBC, em schema dedicado (`gold.fact_orders`, `gold.dim_customer`).
3. Para fatos grandes, staging table + `MERGE`/`INSERT ON CONFLICT` no Postgres, em vez de `overwrite` total.
4. `OPTIMIZE` + `ZORDER BY` (Delta) nas colunas mais filtradas, e `broadcast()` nos joins com dimensões pequenas.

---

## 4. Estratégia de Orquestração

### 4.1 Uma DAG por camada

Recomendo **uma DAG por camada** (`bronze_ingestion_dag`, `silver_processing_dag`, `gold_processing_dag`), em vez de uma DAG monolítica: reprocessamento independente por camada, mais fácil de entender e testar, e reflete a arquitetura medalhão 1:1.

### 4.2 Encadeamento entre camadas: Assets (Airflow 3.x)

O Airflow 3.0 renomeou o antigo recurso de **Datasets** (2.4+) para **Assets**, com sintaxe declarativa via `Asset`/`@asset`. Use isso para conectar as DAGs por **dependência de dados**, não por horário fixo:

```python
from airflow.sdk import DAG, Asset

bronze_orders_asset = Asset("minio://bronze/orders")

# Na DAG de Bronze: a task de escrita declara outlets=[bronze_orders_asset]

# Na DAG de Silver: agenda para rodar quando o asset for atualizado
with DAG(
    dag_id="silver_processing_dag",
    schedule=[bronze_orders_asset],
    catchup=False,
):
    ...
```

Vantagem: a dependência é modelada em termos de **dados**, não de execução, fica visível na UI, e não consome worker slot esperando (diferente de sensors tradicionais). Se preferir algo mais simples para começar, `TriggerDagRunOperator` também funciona e é mais fácil de debugar no início.

### 4.3 Tratamento de dependências e falhas

- **Idempotência obrigatória** em toda task:
  - Bronze: sobrescrever a partição do dia, nunca `append` cego.
  - Silver/Gold: `MERGE` por chave de negócio, nunca `INSERT` simples.
- **Retries com backoff exponencial** nos `default_args` (ex: 3 tentativas, delay crescente), absorvendo falhas transitórias.
- **Circuit breaker de qualidade de dados**: se a validação de DQ na Silver falhar acima de um threshold (ex: >5% de registros rejeitados), a task falha explicitamente e **bloqueia** a Gold — nunca deixar o pipeline seguir com dado ruim.
- **Alertas** via `on_failure_callback` nas DAGs.
- **Backfill**: no Airflow 3, backfills são gerenciados pelo próprio scheduler (visíveis na UI) — vale praticar reprocessando um dia da Bronze e observando a propagação até a Gold.

### 4.4 Parametrização

- **Airflow Connections** para JDBC do MySQL, do Postgres e credenciais do MinIO — nunca hardcoded.
- **Airflow Variables**/`config/settings.yaml` para nomes de bucket, ambiente (`dev`/`prod`), paths.
- Parâmetros passados do Airflow para o Spark via `application_args` do `SparkSubmitOperator` — os scripts em `jobs/` devem rodar via `spark-submit` puro também, sem depender do contexto do Airflow (importante para testabilidade).

---

## 5. Recomendações de Código

### 5.1 PySpark — padrões e escalabilidade

- **Funções puras e testáveis**: toda transformação recebe DataFrame(s) e retorna DataFrame, sem I/O dentro dela.

```python
def deduplicate_by_key(df: DataFrame, key_cols: list[str], order_col: str) -> DataFrame:
    """Função pura: fácil de testar isoladamente com pytest."""
    window_spec = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )
```

- **Separe I/O de lógica**: `read → transform (funções puras) → write`, nunca misturado.
- **Factory para SparkSession** (`jobs/common/spark_session.py`): centraliza configs de Delta Lake e credenciais do MinIO/S3, evitando duplicação entre jobs.
- **Evite UDFs** quando existir função nativa equivalente — UDFs em Python quebram otimizações do Catalyst/Tungsten.
- **Broadcast joins explícitos** para dimensões pequenas (`F.broadcast(df_dim)`).
- **Schema explícito na leitura**, nunca `inferSchema=True` além do protótipo inicial.
- **`MERGE INTO`** para upsert, em vez de recriar tabelas inteiras a cada execução.

### 5.2 Design patterns aplicáveis

- **Factory Pattern**: criação de `SparkSession` e conexões (JDBC, S3).
- **Strategy Pattern**: se no futuro precisar suportar mais de uma fonte, abstraia a extração atrás de uma interface (`Extractor.extract() -> DataFrame`).
- **Repository Pattern**: abstraia leitura/escrita de cada camada, para os jobs não conhecerem detalhes de path/formato diretamente.
- **Dependency Injection simples**: passe configs/sessões como parâmetro, evite globais.

### 5.3 Testes

- **pytest** + **`chispa`** (ou `pyspark.testing.assertDataFrameEqual`) para comparar DataFrames.
- Fixture de `SparkSession` local (`master("local[*]")`) em `tests/conftest.py`.
- Teste de integridade das DAGs: garante que todas carregam sem erro de import/sintaxe.

### 5.4 Airflow — boas práticas de código

- **DAGs finas**: só orquestração, nada de transformação.
- **`default_args` centralizados** em `dags/common/default_args.py`.
- **TaskGroups** para organizar etapas relacionadas visualmente.
- **Type hints e docstrings** em todo o código, inclusive nas DAGs.
- **Logging estruturado**, correlacionando Airflow e Spark por `_batch_id`/`run_id`.

---

## 6. Roadmap sugerido (fora do escopo inicial)

- **CI simples** (GitHub Actions): lint + testes a cada push.
- **Great Expectations**/**Pandera** substituindo as validações de DQ customizadas.
- **dbt** sobre a Gold no Postgres, para modelagem adicional e linhagem documentada.
- **Dashboard de BI** (Metabase/Superset via Docker Compose) consumindo o Postgres, fechando o ciclo ponta a ponta.

---

### Anexo: convenção de nomenclatura

- **Buckets MinIO**: `bronze/`, `silver/`, `gold/`.
- **Tabelas Delta**: `<camada>_<entidade>` (ex: `bronze_orders`, `silver_customers`, `gold_fact_orders`).
- **Colunas técnicas**: prefixadas com `_` (`_ingestion_timestamp`, `_batch_id`, `_rejection_reason`).
- **DAGs**: `<camada>_<verbo>_dag.py`.