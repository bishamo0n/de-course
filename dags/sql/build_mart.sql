-- =====================================================================
-- Витрина mart.daily_turnover_kzt за один день.
-- Запускает задача build_mart в DAG src_to_dwh; %(ds)s — дата запуска (подставляет Airflow).
-- Чтобы проверить в DBeaver: замените %(ds)s на дату в кавычках, например '2026-09-30'.
-- =====================================================================

-- 0. Убрать этот день из витрины (перезапуск без дублей)
DELETE FROM mart.daily_turnover_kzt WHERE day = %(ds)s;

-- 1–3. Посчитать день заново: последняя версия операции → курс → свернуть
INSERT INTO mart.daily_turnover_kzt
       (day, currency_code, txn_type, txn_cnt, amount, rate_kzt, rate_date, amount_kzt)
WITH last_version AS (              -- 1. у операции бывает несколько версий: берём последнюю
    SELECT t.*,
           ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY updated_at DESC) AS rn
    FROM stg.transactions t
    WHERE txn_ts >= %(ds)s::date AND txn_ts < %(ds)s::date + 1
),
txn AS (
    SELECT txn_ts::date AS day, currency_code, txn_type, amount
    FROM last_version
    WHERE rn = 1
),
with_rate AS (                      -- 2. к каждой операции — курс
    SELECT txn.*,
           CASE WHEN txn.currency_code = 'KZT' THEN 1 ELSE r.rate_kzt END AS rate_kzt,
           CASE WHEN txn.currency_code = 'KZT' THEN txn.day ELSE r.rate_date END AS rate_date
    FROM txn
    LEFT JOIN LATERAL (             -- последний известный курс НЕ ПОЗЖЕ даты операции
        SELECT nr.rate / nr.quant AS rate_kzt, nr.rate_date
        FROM stg.nbk_rates nr
        WHERE nr.currency_code = txn.currency_code
          AND nr.rate_date <= txn.day
        ORDER BY nr.rate_date DESC
        LIMIT 1
    ) r ON true
)
SELECT day, currency_code, txn_type,     -- 3. свернуть до дня × валюты × типа
       COUNT(*), SUM(amount), rate_kzt, rate_date,
       ROUND(SUM(amount) * rate_kzt, 2)
FROM with_rate
GROUP BY day, currency_code, txn_type, rate_kzt, rate_date;
