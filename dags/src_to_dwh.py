# =====================================================================
# Урок 15. Весь конвейер: источник → stg → витрина в тенге, с проверками.
# Это новая версия src_to_dwh.py — ЗАМЕНИТЕ ею старый файл в airflow/dags
# (старый, если жалко, сохраните копией ВНЕ папки dags — иначе будет два DAG с одним именем).
#
# Connection-ы те же: neon (урок 13) и dwh (урок 14). <логин> менять не нужно.
# Новое по сравнению с уроком 14:
#   load_rates   — курсы Нацбанка за день ds прямо в хранилище (stg.nbk_rates)
#   build_mart   — витрина mart.daily_turnover_kzt: обороты за день в тенге
#                  (сам SQL — в файле dags/sql/build_mart.sql: положите папку sql рядом с этим файлом)
#   check_mart   — проверка: у каждой строки витрины нашёлся курс
#   (load_branches и проверка суммы — из ДЗ 12)
# =====================================================================

import xml.etree.ElementTree as ET
from pathlib import Path

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

TXN_COLUMNS = ["txn_id", "account_id", "txn_ts", "txn_type",
               "channel", "amount", "currency_code", "updated_at"]
DAY = "txn_ts >= %s::date AND txn_ts < %s::date + 1"      # «операции за день ds»
SQL_DIR = Path(__file__).parent / "sql"                     # папка dags/sql рядом с этим файлом


@dag(
    schedule="0 10 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Almaty"),
    catchup=False,
    max_active_runs=1,                  # дни по одному: витрине нужны курсы прошлых дней
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=1)},
    tags=["курс"],
)
def src_to_dwh():

    @task
    def create_tables():
        dwh = PostgresHook(postgres_conn_id="dwh")
        dwh.run("""
            CREATE SCHEMA IF NOT EXISTS stg;
            CREATE SCHEMA IF NOT EXISTS mart;

            CREATE TABLE IF NOT EXISTS stg.currencies (
                currency_code char(3) PRIMARY KEY,
                currency_name text NOT NULL,
                loaded_at     timestamp NOT NULL DEFAULT now()
            );
            CREATE TABLE IF NOT EXISTS stg.branches (
                branch_id   int PRIMARY KEY,
                branch_name text NOT NULL,
                city        text,
                loaded_at   timestamp NOT NULL DEFAULT now()
            );
            CREATE TABLE IF NOT EXISTS stg.transactions (
                txn_id        bigint    NOT NULL,
                account_id    bigint    NOT NULL,
                txn_ts        timestamp NOT NULL,
                txn_type      text,
                channel       text,
                amount        numeric(18,2),
                currency_code char(3),
                updated_at    timestamp,
                loaded_at     timestamp NOT NULL DEFAULT now()
            );
            CREATE TABLE IF NOT EXISTS stg.nbk_rates (
                rate_date     date          NOT NULL,
                currency_code char(3)       NOT NULL,
                rate          numeric(14,4) NOT NULL,
                quant         int           NOT NULL,
                loaded_at     timestamp     NOT NULL DEFAULT now(),
                PRIMARY KEY (rate_date, currency_code)
            );

            CREATE TABLE IF NOT EXISTS stg.clients (
            client_id BIGINT,
            iin TEXT,
            last_name TEXT,
            first_name TEXT,
            birth_date DATE,
            city TEXT,
            branch_id INTEGER,
            created_at TIMESTAMP,
            updated_at TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS stg.accounts (
            account_id BIGINT,
            client_id BIGINT,
            currency_code TEXT,
            open_date DATE,
            close_date DATE,
            status TEXT,
            updated_at TIMESTAMP
            );

            -- Витрина: одна строка = день × валюта × тип операции
            CREATE TABLE IF NOT EXISTS mart.daily_turnover_kzt (
                day           date          NOT NULL,
                currency_code char(3)       NOT NULL,
                txn_type      text          NOT NULL,
                txn_cnt       int           NOT NULL,
                amount        numeric(18,2) NOT NULL,   -- в валюте операции
                rate_kzt      numeric(14,6),            -- курс за 1 единицу валюты
                rate_date     date,                     -- за какую дату взят курс
                amount_kzt    numeric(18,2),            -- в тенге
                built_at      timestamp     NOT NULL DEFAULT now(),
                PRIMARY KEY (day, currency_code, txn_type)
            );
        """)

    # ---------- Справочники: целиком ----------
    @task
    def load_currencies():
        neon = PostgresHook(postgres_conn_id="neon")
        dwh = PostgresHook(postgres_conn_id="dwh")
        rows = neon.get_records("SELECT currency_code, currency_name FROM src.currencies")
        dwh.run("TRUNCATE stg.currencies")
        dwh.insert_rows(table="stg.currencies", rows=rows,
                        target_fields=["currency_code", "currency_name"])
        print("Валют загружено:", len(rows))
    @task
    def load_clients():
        neon = PostgresHook(postgres_conn_id="neon")
        dwh = PostgresHook(postgres_conn_id="dwh")

        rows = neon.get_records("""
            SELECT
                client_id,
                iin,
                last_name,
                first_name,
                birth_date,
                city,
                branch_id,
                created_at,
                updated_at
            FROM src.clients
        """)

        dwh.run("TRUNCATE TABLE stg.clients")

        dwh.insert_rows(
            table="stg.clients",
            rows=rows,
            target_fields=[
                "client_id",
                "iin",
                "last_name",
                "first_name",
                "birth_date",
                "city",
                "branch_id",
                "created_at",
                "updated_at"
            ]
        )

        print("Клиентов загружено:", len(rows))
    @task
    def load_accounts():
        neon = PostgresHook(postgres_conn_id="neon")
        dwh = PostgresHook(postgres_conn_id="dwh")

        rows = neon.get_records("""
            SELECT
                account_id,
                client_id,
                currency_code,
                open_date,
                close_date,
                status,
                updated_at
            FROM src.accounts
        """)

        dwh.run("TRUNCATE TABLE stg.accounts")

        dwh.insert_rows(
            table="stg.accounts",
            rows=rows,
            target_fields=[
                "account_id",
                "client_id",
                "currency_code",
                "open_date",
                "close_date",
                "status",
                "updated_at"
            ]
        )

        print("Счетов загружено:", len(rows))
    @task
    def load_branches():
        neon = PostgresHook(postgres_conn_id="neon")
        dwh = PostgresHook(postgres_conn_id="dwh")
        rows = neon.get_records("SELECT branch_id, branch_name, city FROM src.branches")
        dwh.run("TRUNCATE stg.branches")
        dwh.insert_rows(table="stg.branches", rows=rows,
                        target_fields=["branch_id", "branch_name", "city"])
        print("Филиалов загружено:", len(rows))

    # ---------- Факты и курсы: за день ds ----------
    @task
    def load_transactions(ds=None):
        neon = PostgresHook(postgres_conn_id="neon")
        dwh = PostgresHook(postgres_conn_id="dwh")
        rows = neon.get_records(
            "SELECT txn_id, account_id, txn_ts, txn_type, channel, amount, currency_code, updated_at "
            f"FROM src.transactions WHERE {DAY}", parameters=(ds, ds))
        dwh.run(f"DELETE FROM stg.transactions WHERE {DAY}", parameters=(ds, ds))
        dwh.insert_rows(table="stg.transactions", rows=rows, target_fields=TXN_COLUMNS)
        print(f"Операций за {ds}: {len(rows)}")

    @task
    def load_rates(ds=None):
        """Курсы Нацбанка за день ds — сразу в хранилище. Код как на уроках 12–13."""
        y, m, d = ds.split("-")
        response = requests.get("https://nationalbank.kz/rss/get_rates.cfm",
                                params={"fdate": f"{d}.{m}.{y}"}, timeout=30)
        response.raise_for_status()
        root = ET.fromstring(response.content)
        rows = [(ds, item.findtext("title"), float(item.findtext("description")),
                 int(item.findtext("quant")))
                for item in root.findall("item")]

        dwh = PostgresHook(postgres_conn_id="dwh")
        dwh.run("DELETE FROM stg.nbk_rates WHERE rate_date = %s", parameters=(ds,))
        dwh.insert_rows(table="stg.nbk_rates", rows=rows,
                        target_fields=["rate_date", "currency_code", "rate", "quant"])
        print(f"Курсов за {ds}: {len(rows)}")

    # ---------- Проверка stg ----------
    @task
    def check_counts(ds=None):
        neon = PostgresHook(postgres_conn_id="neon")
        dwh = PostgresHook(postgres_conn_id="dwh")
        src_cnt, src_sum = neon.get_first(
            f"SELECT COUNT(*), SUM(amount) FROM src.transactions WHERE {DAY}", parameters=(ds, ds))
        dwh_cnt, dwh_sum = dwh.get_first(
            f"SELECT COUNT(*), SUM(amount) FROM stg.transactions WHERE {DAY}", parameters=(ds, ds))
        print(f"{ds}: источник {src_cnt} строк / {src_sum}, dwh {dwh_cnt} строк / {dwh_sum}")
        if src_cnt != dwh_cnt or src_sum != dwh_sum:
            raise ValueError(f"stg не сошёлся с источником за {ds}")

    # ---------- Витрина ----------
    @task
    def build_mart(ds=None):
        """Витрина в тенге за день ds. SQL лежит в dags/sql/build_mart.sql — Airflow только запускает его."""
        dwh = PostgresHook(postgres_conn_id="dwh")
        with open(SQL_DIR / "build_mart.sql", encoding="utf-8") as f:   # сам SQL — в отдельном файле
            sql = f.read()
        dwh.run(sql, parameters={"ds": ds}, split_statements=True)   # в файле две команды: DELETE и INSERT
        print("Витрина за", ds, "построена")

    @task
    def check_mart(ds=None):
        """Проверки витрины: курс нашёлся везде, операций столько же, сколько последних версий в stg."""
        dwh = PostgresHook(postgres_conn_id="dwh")
        no_rate = dwh.get_first(
            "SELECT COUNT(*) FROM mart.daily_turnover_kzt WHERE day = %s AND amount_kzt IS NULL",
            parameters=(ds,))[0]
        mart_cnt, total_kzt = dwh.get_first(
            "SELECT COALESCE(SUM(txn_cnt), 0), SUM(amount_kzt) FROM mart.daily_turnover_kzt WHERE day = %s",
            parameters=(ds,))
        stg_cnt = dwh.get_first(
            f"SELECT COUNT(DISTINCT txn_id) FROM stg.transactions WHERE {DAY}", parameters=(ds, ds))[0]
        print(f"{ds}: операций в витрине {mart_cnt}, в stg {stg_cnt}, оборот {total_kzt} тенге, без курса {no_rate}")
        if no_rate > 0:
            raise ValueError(f"{ds}: для {no_rate} строк витрины не нашёлся курс")
        if mart_cnt != stg_cnt:
            raise ValueError(f"{ds}: в витрине {mart_cnt} операций, в stg {stg_cnt}")

    loads = [
    load_currencies(),
    load_branches(),
    load_clients(),
    load_accounts(),
    load_transactions(),
    load_rates()
]

    create_tables() >> loads >> check_counts() >> build_mart() >> check_mart()

src_to_dwh()
