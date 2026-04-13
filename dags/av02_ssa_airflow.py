from __future__ import annotations

import csv
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import get_current_context


DATA_DIR = Path("/opt/airflow/data")
SOURCE_FILE = DATA_DIR / "dados-stream.csv"
INPUT_FILE = DATA_DIR / "entrada.csv"
TASK2_FILE = DATA_DIR / "task2.csv"
TASK3_FILE = DATA_DIR / "task3.csv"
TASK4_FILE = DATA_DIR / "task4.csv"
AVG_FILE = DATA_DIR / "media_avaliacao.csv"
ARTIST_FILE = DATA_DIR / "total_artista.csv"

BASE_FIELDS = ["id_genero", "data_execucao", "nota", "nome_musica", "nome_artista"]
ENRICHED_FIELDS = BASE_FIELDS + ["nome_genero"]


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file, delimiter=";"))


def write_csv_rows(path: Path, rows: list[dict[str, str]], fieldnames: list[str]) -> None:
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames, delimiter=";")
        writer.writeheader()
        writer.writerows(rows)


def normalize_date(value: str) -> str:
    cleaned = (value or "").strip()
    for date_format in ("%d/%m/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(cleaned, date_format).strftime("%d/%m/%Y")
        except ValueError:
            continue
    raise ValueError(f"Data inválida encontrada no arquivo: {value!r}")


def task_2_tratar_datas() -> None:
    rows = read_csv_rows(INPUT_FILE)
    for row in rows:
        row["data_execucao"] = normalize_date(row.get("data_execucao", ""))
        row["id_genero"] = row.get("id_genero", "").zfill(3)
    write_csv_rows(TASK2_FILE, rows, BASE_FIELDS)


def task_3_remover_musicas_vazias() -> None:
    rows = read_csv_rows(TASK2_FILE)
    filtered_rows = []
    discarded = 0

    for row in rows:
        row["id_genero"] = row.get("id_genero", "").zfill(3)
        if row.get("nome_musica", "").strip():
            filtered_rows.append(row)
        else:
            discarded += 1

    write_csv_rows(TASK3_FILE, filtered_rows, BASE_FIELDS)
    get_current_context()["ti"].xcom_push(key="descartados", value=discarded)


def task_6_enriquecer_genero() -> None:
    ti = get_current_context()["ti"]
    genres = ti.xcom_pull(task_ids="task-5") or []
    genre_map = {str(genre_id).zfill(3): genre_name for genre_id, genre_name in genres}

    rows = read_csv_rows(TASK3_FILE)
    enriched_rows = []

    for row in rows:
        row["id_genero"] = row.get("id_genero", "").zfill(3)
        row["nome_genero"] = genre_map.get(row["id_genero"], "")
        enriched_rows.append(row)

    write_csv_rows(TASK4_FILE, enriched_rows, ENRICHED_FIELDS)


def task_7_media_por_musica() -> None:
    rows = read_csv_rows(TASK4_FILE)
    notes_by_song: dict[str, list[float]] = defaultdict(list)

    for row in rows:
        song_name = row.get("nome_musica", "").strip()
        if song_name:
            notes_by_song[song_name].append(float(row.get("nota", 0)))

    output_rows = [
        {
            "nome_musica": song_name,
            "media_avaliacao": f"{sum(notes) / len(notes):.2f}",
        }
        for song_name, notes in notes_by_song.items()
    ]
    output_rows.sort(key=lambda row: (-float(row["media_avaliacao"]), row["nome_musica"]))

    write_csv_rows(AVG_FILE, output_rows, ["nome_musica", "media_avaliacao"])


def task_8_total_por_artista() -> None:
    rows = read_csv_rows(TASK4_FILE)
    total_by_artist: dict[str, int] = defaultdict(int)

    for row in rows:
        artist_name = row.get("nome_artista", "").strip()
        if artist_name:
            total_by_artist[artist_name] += 1

    output_rows = [
        {
            "nome_artista": artist_name,
            "total_musicas_ouvidas": total,
        }
        for artist_name, total in total_by_artist.items()
    ]
    output_rows.sort(key=lambda row: (-int(row["total_musicas_ouvidas"]), row["nome_artista"]))

    write_csv_rows(ARTIST_FILE, output_rows, ["nome_artista", "total_musicas_ouvidas"])


with DAG(
    dag_id="av02_ssa_airflow",
    description="Pipeline de processamento de dados de streaming musical.",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["av02", "ssa", "airflow"],
) as dag:
    task_1 = BashOperator(
        task_id="task-1",
        bash_command=f"cp {SOURCE_FILE} {INPUT_FILE}",
    )

    task_2 = PythonOperator(
        task_id="task-2",
        python_callable=task_2_tratar_datas,
    )

    task_3 = PythonOperator(
        task_id="task-3",
        python_callable=task_3_remover_musicas_vazias,
    )

    task_4 = SQLExecuteQueryOperator(
        task_id="task-4",
        conn_id="postgres",
        sql="""
        INSERT INTO descartados (total)
        VALUES ({{ ti.xcom_pull(task_ids='task-3', key='descartados') }});
        """,
    )

    task_5 = SQLExecuteQueryOperator(
        task_id="task-5",
        conn_id="postgres",
        sql="""
        SELECT id_genero, nome_genero
        FROM genero_musical
        ORDER BY id_genero
        """,
    )

    task_6 = PythonOperator(
        task_id="task-6",
        python_callable=task_6_enriquecer_genero,
    )

    task_7 = PythonOperator(
        task_id="task-7",
        python_callable=task_7_media_por_musica,
    )

    task_8 = PythonOperator(
        task_id="task-8",
        python_callable=task_8_total_por_artista,
    )

    task_9 = BashOperator(
        task_id="task-9",
        bash_command=f"rm -f {INPUT_FILE}",
        trigger_rule="all_done",
    )

    task_10 = EmptyOperator(task_id="task-10")

    task_1 >> task_2 >> task_3 >> task_4 >> task_5 >> task_6
    task_6 >> [task_7, task_8] >> task_9 >> task_10
