# =====================================================================
# Первичная загрузка истории операций: ВСЕ операции из src.transactions → stg.transactions.
# Запускается ОДИН РАЗ вручную (Trigger ▶), по расписанию не работает.
# Зачем: ежедневный src_to_dwh грузит по одному дню, а для звезды и витрин нужна вся история
# (с 01.01.2025). Гонять src_to_dwh Backfill-ом за 21 месяц — несколько часов, а так — минуты.
# Повторный запуск безопасен: таблица сначала очищается.
# =====================================================================

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

TXN_COLUMNS = ["txn_id", "account_id", "txn_ts", "txn_type",
               "channel", "amount", "currency_code", "updated_at"]
CHUNK = 20000                                   # сколько строк переносим за один раз


@dag(schedule=None,                             # только вручную
     start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Almaty"),
     catchup=False, tags=["курс"])
def initial_load():

    @task
    def load_all_transactions():
        neon = PostgresHook(postgres_conn_id="neon")
        dwh = PostgresHook(postgres_conn_id="dwh")

        dwh.run("TRUNCATE stg.transactions")
        total, last_id = 0, -1
        while True:                             # переносим кусками по txn_id, чтобы не держать всё в памяти
            rows = neon.get_records(
                "SELECT txn_id, account_id, txn_ts, txn_type, channel, amount, currency_code, updated_at "
                "FROM src.transactions WHERE txn_id > %s ORDER BY txn_id LIMIT %s",
                parameters=(last_id, CHUNK))
            if not rows:
                break
            # у операции бывает несколько версий с одним txn_id — берём весь последний txn_id целиком
            last_id = rows[-1][0]
            rest = neon.get_records(
                "SELECT txn_id, account_id, txn_ts, txn_type, channel, amount, currency_code, updated_at "
                "FROM src.transactions WHERE txn_id = %s", parameters=(last_id,))
            rows = [r for r in rows if r[0] != last_id] + rest
            dwh.insert_rows(table="stg.transactions", rows=rows, target_fields=TXN_COLUMNS,
                            commit_every=5000)
            total += len(rows)
            print(f"Перенесено {total} строк (до txn_id {last_id})")

        src_cnt = neon.get_first("SELECT COUNT(*) FROM src.transactions")[0]
        dwh_cnt = dwh.get_first("SELECT COUNT(*) FROM stg.transactions")[0]
        print(f"Источник: {src_cnt}, stg: {dwh_cnt}")
        if src_cnt != dwh_cnt:
            raise ValueError("Сверка не сошлась!")

    load_all_transactions()


initial_load()
