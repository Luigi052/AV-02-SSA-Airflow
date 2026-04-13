# AV-02-SSA-Airflow

Estrutura criada para a entrega da DAG do pipeline pedido no AV-02.

## Arquivos

- `dags/av02_ssa_airflow.py`: DAG com as 10 tasks.
- `sql/init_stream_tables.sql`: criação das tabelas e carga da dimensão `genero_musical`.
- `data/dados-stream.csv`: dataset de entrada usado no roteiro.

## Como subir no Airflow com Docker

Este projeto já inclui `docker-compose.yaml` e `.env` prontos para execução local.

1. Suba a inicialização do Airflow:

```bash
docker compose up -d
```

2. Acesse o Airflow em `http://localhost:8080` com:

- usuário: `airflow`
- senha: `airflow`

3. Execute a DAG `av02_ssa_airflow`.

Observações:

- o volume `data` já está montado em `/opt/airflow/data`;
- a conexão `postgres` já é injetada no Airflow por variável de ambiente, então não precisa criar manualmente em `Admin > Connections`;
- as tabelas `genero_musical` e `descartados` são criadas automaticamente no `docker compose up`;
- o dataset já está disponível em `data/dados-stream.csv`.

## O que a DAG faz

- `task-1`: copia `dados-stream.csv` para `entrada.csv`.
- `task-2`: normaliza a coluna `data_execucao` para `dd/mm/aaaa`.
- `task-3`: remove linhas com `nome_musica` vazio, gera `task3.csv` e envia a quantidade descartada por XCom.
- `task-4`: insere na tabela `descartados` a quantidade descartada.
- `task-5`: consulta `genero_musical`.
- `task-6`: enriquece `task3.csv` com a coluna `nome_genero` e gera `task4.csv`.
- `task-7`: gera `media_avaliacao.csv`.
- `task-8`: gera `total_artista.csv`.
- `task-9`: remove `entrada.csv` com `trigger_rule="all_done"`.
- `task-10`: marca o fim com `EmptyOperator`.

## Resultados esperados

Com o CSV fornecido no roteiro:

- `task-3` descarta `3` registros.
- `task-7` gera `media_avaliacao.csv`.
- `task-8` gera `total_artista.csv`.

## Validação realizada

Validação executada neste ambiente em `2026-04-13`:

- `docker compose up -d`: sucesso
- criação automática das tabelas no `postgres`: sucesso
- import da DAG no scheduler: sem erros
- execução da DAG `av02_ssa_airflow`: `success`
- valor inserido em `descartados`: `3`
