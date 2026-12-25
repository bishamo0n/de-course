-- =====================================================
-- FINAL PROJECT: DATA QUALITY CHECKS
-- STG -> DDS -> MART
-- Database: DWH
-- =====================================================


-- 1. ПРОВЕРКА КОЛИЧЕСТВА И СУММЫ ОПЕРАЦИЙ: STG -> DDS

WITH latest_stg AS (
    SELECT txn_id, amount
    FROM (
        SELECT
            txn_id,
            amount,
            ROW_NUMBER() OVER (
                PARTITION BY txn_id
                ORDER BY updated_at DESC
            ) AS rn
        FROM stg.transactions
    ) x
    WHERE rn = 1
)

SELECT
    (SELECT COUNT(DISTINCT txn_id)
     FROM stg.transactions) AS stg_unique_operations,

    (SELECT COUNT(*)
     FROM dds.fact_transactions) AS dds_operations,

    (SELECT SUM(amount)
     FROM latest_stg) AS stg_sum,

    (SELECT SUM(amount)
     FROM dds.fact_transactions) AS dds_sum;


-- 2. ПРОВЕРКА, ЧТО ID ОПЕРАЦИЙ СОВПАДАЮТ

WITH latest_stg AS (
    SELECT txn_id
    FROM (
        SELECT
            txn_id,
            ROW_NUMBER() OVER (
                PARTITION BY txn_id
                ORDER BY updated_at DESC
            ) AS rn
        FROM stg.transactions
    ) x
    WHERE rn = 1
)

SELECT
    (
        SELECT COUNT(*)
        FROM (
            SELECT txn_id FROM latest_stg
            EXCEPT
            SELECT txn_id FROM dds.fact_transactions
        ) x
    ) AS missing_in_dds,

    (
        SELECT COUNT(*)
        FROM (
            SELECT txn_id FROM dds.fact_transactions
            EXCEPT
            SELECT txn_id FROM latest_stg
        ) x
    ) AS extra_in_dds;


-- 3. ПРОВЕРКА ИЗМЕРЕНИЙ DDS

SELECT
    'clients' AS dimension,
    (SELECT COUNT(DISTINCT client_id)
     FROM stg.clients) AS stg_count,
    (SELECT COUNT(*)
     FROM dds.dim_client
     WHERE client_id <> -1) AS dds_count

UNION ALL

SELECT
    'accounts',
    (SELECT COUNT(*) FROM stg.accounts),
    (SELECT COUNT(*) FROM dds.dim_account)

UNION ALL

SELECT
    'branches',
    (SELECT COUNT(*) FROM stg.branches),
    (SELECT COUNT(*) FROM dds.dim_branch)

UNION ALL

SELECT
    'currencies',
    (SELECT COUNT(*) FROM stg.currencies),
    (SELECT COUNT(*) FROM dds.dim_currency);


-- 4. ПРОВЕРКА ИСТОРИИ КЛИЕНТОВ SCD2

SELECT
    COUNT(*) AS total_versions,
    COUNT(DISTINCT client_id) AS unique_clients,
    COUNT(*) FILTER (
        WHERE valid_to = DATE '9999-12-31'
    ) AS current_versions
FROM dds.dim_client_hist;


-- 5. ПРОВЕРКА ФАКТА НА ОТСУТСТВИЕ СВЯЗЕЙ

SELECT
    COUNT(*) FILTER (
        WHERE a.account_key IS NULL
    ) AS missing_accounts,

    COUNT(*) FILTER (
        WHERE c.client_key IS NULL
    ) AS missing_clients,

    COUNT(*) FILTER (
        WHERE cur.currency_code IS NULL
    ) AS missing_currencies

FROM dds.fact_transactions f

LEFT JOIN dds.dim_account a
    ON f.account_key = a.account_key

LEFT JOIN dds.dim_client c
    ON f.client_key = c.client_key

LEFT JOIN dds.dim_currency cur
    ON f.currency_code = cur.currency_code;


-- 6. ПРОВЕРКА БИЗНЕС-ВИТРИНЫ MART

SELECT
    COUNT(*) AS total_rows,

    COUNT(*) FILTER (
        WHERE open_accounts <>
              active_accounts_90d + sleeping_accounts
           OR active_accounts_90d > open_accounts
           OR sleeping_accounts < 0
    ) AS incorrect_counts,

    COUNT(*) FILTER (
        WHERE sleeping_share_pct IS DISTINCT FROM
            CASE
                WHEN open_accounts = 0 THEN 0
                ELSE ROUND(
                    100.0 * sleeping_accounts
                    / open_accounts,
                    2
                )
            END
    ) AS incorrect_percentages

FROM mart.sleeping_accounts;


-- 7. ИТОГ: СПЯЩИЕ СЧЕТА ПО ВАЛЮТАМ ЗА ПОСЛЕДНИЙ МЕСЯЦ

SELECT *
FROM mart.sleeping_accounts
WHERE month_end = (
    SELECT MAX(month_end)
    FROM mart.sleeping_accounts
)
ORDER BY sleeping_accounts DESC;


-- 8. ДИНАМИКА ДОЛИ СПЯЩИХ СЧЕТОВ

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

SELECT
    month_end,
    currency_code,
    open_accounts,
    active_accounts_90d,
    sleeping_accounts,
    sleeping_share_pct
FROM mart.sleeping_accounts
WHERE month_end = '2026-09-30'
ORDER BY sleeping_accounts DESC;




SELECT
    COUNT(*) AS total_rows,

    COUNT(*) FILTER (
        WHERE open_accounts <>
              active_accounts_90d + sleeping_accounts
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