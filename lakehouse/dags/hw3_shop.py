from pathlib import Path
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")

def _run_file(name, day=None):
    sql = (SQL_DIR / name).read_text(encoding="utf-8")
    if day is not None:
        sql = sql.replace("{{ ds }}", day)
    hook = TrinoHook(trino_conn_id="trino_shop")
    return hook.run(sql, split_statements=True)

@task
def staging():
    _run_file("staging.sql")

@task
def intermediate():
    _run_file("intermediate.sql")

@task
def facts():
    day = get_current_context()["ds"]
    _run_file("facts.sql", day)

@task
def dimensions():
    _run_file("dimensions.sql")

@task
def check():
    day = get_current_context()["ds"]
    sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    rows = hook.get_records(sql.replace("{{ ds }}", day))
    if rows:
        raise ValueError(f"check_day за {day}: найдены нарушения: {rows}")

@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=datetime(2026, 3, 1),
    end_date=datetime(2026, 7, 12),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
)

def hw3_shop():
    s = staging()
    i = intermediate()
    f = facts()
    d = dimensions()
    c = check()
    s >> i >> f >> d >> c

hw3_shop()