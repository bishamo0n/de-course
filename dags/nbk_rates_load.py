# =====================================================================
# Урок 13. DAG: каждый день берёт курсы Нацбанка и кладёт их в нашу таблицу в Neon.
# Положите этот файл в папку airflow/dags.
#
# Перед запуском:
#   1) В Airflow создан Connection с именем neon (Admin → Connections) — см. слайды.
#   2) Ниже в SCHEMA замените <логин> на свой логин (Ctrl+F).
#   3) Таблица <логин>.stg_nbk_rates уже есть — её создал nbk.py на уроке 12.
# =====================================================================

import xml.etree.ElementTree as ET

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

SCHEMA = "zhanerke"                       # ваша схема в Neon


@dag(
    schedule="0 9 * * *",               # каждый день в 9:00 по Алматы
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Almaty"),
    catchup=True,                        # догнать все дни с 1 декабря до сегодня
    max_active_runs=2,                   # не больше 2 дней одновременно — бережём сайт и базу
    default_args={
        "retries": 2,                                 # при ошибке повторить ещё 2 раза
        "retry_delay": pendulum.duration(minutes=1),  # через минуту
    },
    tags=["курс"],
)
def nbk_rates_load():

    @task
    def fetch_rates(ds=None):
        """Курсы за дату запуска. Тот же код, что в nbk_rates_print."""
        y, m, d = ds.split("-")
        date_str = f"{d}.{m}.{y}"
        print("Берём курсы за", date_str)

        response = requests.get("https://nationalbank.kz/rss/get_rates.cfm",
                                params={"fdate": date_str}, timeout=30)
        response.raise_for_status()
        root = ET.fromstring(response.content)

        rates = []
        for item in root.findall("item"):
            rates.append({"code":  item.findtext("title"),
                          "name":  item.findtext("fullname"),
                          "rate":  float(item.findtext("description")),
                          "quant": int(item.findtext("quant"))})
        print("Получили валют:", len(rates))
        return rates

    @task
    def load_to_db(rates, ds=None):
        """Курсы за дату → таблица в Neon. Повторный запуск не создаёт дублей."""
        hook = PostgresHook(postgres_conn_id="neon")      # адрес и пароль — из Connection

        # 1. Удаляем только этот день — остальные дни не трогаем
        hook.run(f"DELETE FROM {SCHEMA}.stg_nbk_rates WHERE rate_date = %s",
                 parameters=(ds,))

        # 2. Вставляем курсы этого дня
        rows = [(ds, r["code"], r["name"], r["rate"], r["quant"]) for r in rates]
        hook.insert_rows(
            table=f"{SCHEMA}.stg_nbk_rates",
            rows=rows,
            target_fields=["rate_date", "currency_code", "currency_name", "rate", "quant"],
        )

        # 3. Сверка: сколько строк за этот день теперь в таблице
        loaded = hook.get_first(
            f"SELECT COUNT(*) FROM {SCHEMA}.stg_nbk_rates WHERE rate_date = %s",
            parameters=(ds,))[0]
        print(f"За {ds}: получили {len(rows)}, в таблице {loaded}")
        if loaded != len(rows):
            raise ValueError("Сверка не сошлась!")       # задача станет красной                           # порядок: fetch → load
    
    @task
    def check_usd(ds=None):
        hook = PostgresHook(postgres_conn_id="neon")

        row = hook.get_first(
            f"SELECT rate FROM {SCHEMA}.stg_nbk_rates "
            "WHERE rate_date = %s AND currency_code = 'USD'",
            parameters=(ds,)
        )

        if row is None:
            raise ValueError(f"Нет курса доллара за {ds}!")

        print(f"Доллар за {ds}: {row[0]}")
    load_to_db(fetch_rates()) >> check_usd() 
nbk_rates_load()
