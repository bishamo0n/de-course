-- =========================================================
-- FINAL PROJECT
-- Business Mart: Sleeping Accounts
-- Grain: month_end x currency_code
-- Source: dds.dim_account + dds.fact_transactions
-- =========================================================

-- 1. Создание схемы и таблицы

CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS mart.sleeping_accounts (
    month_end DATE NOT NULL,
    currency_code CHAR(3) NOT NULL,
    open_accounts INTEGER NOT NULL,
    active_accounts_90d INTEGER NOT NULL,
    sleeping_accounts INTEGER NOT NULL,
    sleeping_share_pct NUMERIC(5,2) NOT NULL,
    built_at TIMESTAMP NOT NULL DEFAULT NOW(),

    PRIMARY KEY (month_end, currency_code),

    CHECK (
        open_accounts =
        active_accounts_90d + sleeping_accounts
    )
);


-- 2. Индекс для ускорения поиска операций

CREATE INDEX IF NOT EXISTS idx_fact_transactions_account_ts
ON dds.fact_transactions (account_key, txn_ts);


-- 3. Очищаем старую витрину перед пересчётом

TRUNCATE TABLE mart.sleeping_accounts;


-- 4. Формируем витрину

WITH bounds AS (
    SELECT
        DATE_TRUNC('month', MIN(txn_ts))::date AS first_month,
        DATE_TRUNC('month', MAX(txn_ts))::date AS last_month
    FROM dds.fact_transactions
),

-- Генерируем конец каждого месяца
months AS (
    SELECT
        (
            gs.month_start
            + INTERVAL '1 month'
            - INTERVAL '1 day'
        )::date AS month_end

    FROM bounds b

    CROSS JOIN LATERAL GENERATE_SERIES(
        b.first_month::timestamp,
        b.last_month::timestamp,
        INTERVAL '1 month'
    ) AS gs(month_start)
),

-- Получаем валюты счетов
currencies AS (
    SELECT DISTINCT currency_code
    FROM dds.dim_account
),

-- Создаём комбинации месяц × валюта
month_currency AS (
    SELECT
        m.month_end,
        c.currency_code
    FROM months m
    CROSS JOIN currencies c
),

-- Счета, открытые на конец месяца
open_accounts AS (
    SELECT
        mc.month_end,
        mc.currency_code,
        a.account_key

    FROM month_currency mc

    JOIN dds.dim_account a
        ON a.currency_code = mc.currency_code
       AND a.open_date <= mc.month_end
       AND (
            a.close_date IS NULL
            OR a.close_date > mc.month_end
       )
),

-- Находим счета с операциями за последние 90 дней
active_accounts AS (
    SELECT DISTINCT
        a.month_end,
        a.currency_code,
        a.account_key

    FROM open_accounts a

    JOIN dds.fact_transactions f
        ON f.account_key = a.account_key
       AND f.txn_ts >=
           (a.month_end + 1)::timestamp - INTERVAL '90 days'
       AND f.txn_ts < (a.month_end + 1)::timestamp
),

-- Считаем открытые и активные счета
counts AS (
    SELECT
        a.month_end,
        a.currency_code,

        COUNT(*) AS open_accounts,

        COUNT(aa.account_key) AS active_accounts_90d

    FROM open_accounts a

    LEFT JOIN active_accounts aa
        ON aa.month_end = a.month_end
       AND aa.currency_code = a.currency_code
       AND aa.account_key = a.account_key

    GROUP BY
        a.month_end,
        a.currency_code
)


-- 5. Загружаем данные в бизнес-витрину

INSERT INTO mart.sleeping_accounts (
    month_end,
    currency_code,
    open_accounts,
    active_accounts_90d,
    sleeping_accounts,
    sleeping_share_pct
)

SELECT
    mc.month_end,
    mc.currency_code,

    COALESCE(c.open_accounts, 0),

    COALESCE(c.active_accounts_90d, 0),

    COALESCE(c.open_accounts, 0)
        - COALESCE(c.active_accounts_90d, 0),

    CASE
        WHEN COALESCE(c.open_accounts, 0) = 0
            THEN 0
        ELSE ROUND(
            100.0 * (
                COALESCE(c.open_accounts, 0)
                - COALESCE(c.active_accounts_90d, 0)
            ) / c.open_accounts,
            2
        )
    END

FROM month_currency mc

LEFT JOIN counts c
    ON c.month_end = mc.month_end
   AND c.currency_code = mc.currency_code;


-- =========================================================
-- 6. ПРОВЕРКА КАЧЕСТВА ВИТРИНЫ
-- =========================================================

SELECT
    COUNT(*) AS total_rows,

    COUNT(*) FILTER (
        WHERE open_accounts <>
              active_accounts_90d + sleeping_accounts
           OR active_accounts_90d > open_accounts
           OR sleeping_accounts < 0
    ) AS incorrect_counts,

    COUNT(*) FILTER (
        WHERE sleeping_share_pct <>
            CASE
                WHEN open_accounts = 0 THEN 0
                ELSE ROUND(
                    100.0 * sleeping_accounts / open_accounts,
                    2
                )
            END
    ) AS incorrect_percentages

FROM mart.sleeping_accounts;


-- =========================================================
-- 7. РЕЗУЛЬТАТЫ БИЗНЕС-АНАЛИЗА
-- =========================================================

-- Последний месяц: в какой валюте больше спящих счетов

SELECT *
FROM mart.sleeping_accounts
WHERE month_end = (
    SELECT MAX(month_end)
    FROM mart.sleeping_accounts
)
ORDER BY sleeping_accounts DESC;


-- Динамика доли спящих счетов по месяцам

SELECT
    month_end,
    SUM(open_accounts) AS open_accounts,
    SUM(active_accounts_90d) AS active_accounts,
    SUM(sleeping_accounts) AS sleeping_accounts,

    ROUND(
        100.0 * SUM(sleeping_accounts)
        / NULLIF(SUM(open_accounts), 0),
        2
    ) AS sleeping_share_pct

FROM mart.sleeping_accounts

GROUP BY month_end
ORDER BY month_end;