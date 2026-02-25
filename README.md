Pipeline de Dados de Atrasos Aéreos (PySpark + Docker)

Pipeline de Engenharia de Dados construído com PySpark e Docker para processar dados históricos de atrasos aéreos, aplicando arquitetura medalhão (Bronze, Silver, Gold) e gerando KPIs analíticos prontos para Business Intelligence.

![Pipeline Execution](docs/pyspark-flight-pipeline.gif)

##Arquitetura

O projeto segue a arquitetura de **Medalhão (Bronze, Silver, Gold)**:

1.  **Ingestion (Bronze/Raw):** Leitura dos dados brutos em CSV e conversão para Parquet com tipagem correta (`Double`, `Integer`).
2.  **Trusted (Silver):** Limpeza de nulos, remoção de duplicatas, tratamento de strings e criação de colunas de data.
3.  **Refined (Gold):** Agregação de dados para KPIs de negócios (Visão por Cia Aérea e Tendência Mensal).

##Tecnologias Utilizadas

* **Linguagem:** Python 3.10
* **Processamento:** PySpark 3.x / 4.x
* **Containerização:** Docker & Docker Compose


## Como Executar

### Pré-requisitos
* Docker Desktop instalado e rodando.

### Passo a Passo

1.  Clone o repositório:
    ```bash
    git clone [https://github.com/IainaraCerqueira/pyspark-flight-pipeline.git](https://github.com/IainaraCerqueira/pyspark-flight-pipeline.git)
    cd pyspark-flight-pipeline
    ```

2.  Coloque o arquivo de dados `Airline_Delay_Cause.csv` na pasta `data/source/` (o arquivo não está no repo por questões de tamanho):

Entre no Kaggle  ao Kaggle através deste link: [Airline Delay Cause Dataset](https://www.kaggle.com/datasets/abdelazizel7or/airline-delay-cause)

Faça o download do ficheiro Airline_Delay_Cause.csv.

Crie uma pasta chamada data/source/ na raiz do projeto e coloque o ficheiro CSV lá dentro.

3.  Execute o pipeline completo:
    ```bash
    docker-compose up refined-job --build
    ```
    *Isso irá disparar os jobs na ordem: Ingestion -> Trusted -> Refined.*

4.  Verifique os resultados na pasta `data/refined/`.

## Resultados

O pipeline gera dois datasets finais otimizados para BI:
* `kpi_carrier_performance`: Métricas de atraso e cancelamento por companhia aérea.
* `kpi_monthly_trend`: Evolução temporal dos atrasos.


Desenvolvido para fins de estudo e portfólio em Engenharia/Análise de Dados