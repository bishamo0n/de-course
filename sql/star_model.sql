-- =====================================================================
-- Звезда «мини-банка» — полный скрипт загрузки (хеш-ключи)
-- Курс «Инженерия данных с нуля» · урок 8
--
-- ПЕРЕД ЗАПУСКОМ: Ctrl+F → заменить <логин> на свой логин (например, alina)
-- Порядок: сначала измерения, потом факт. Запускайте блоками.
-- Повторный запуск — сначала блок «Очистка» в конце файла.
--
-- Ключи:
--   dim_date      — сама дата (день не меняется и не повторяется)
--   dim_currency  — код валюты (KZT, USD — стабильный и понятный)
--   остальные     — хеш-ключ: md5('src|' || сущность || '|' || натуральный ключ)
--                   md5('src|client|' || client_id)md5('src|account|' || account_id)
--                   тип сущности в ключе — чтобы клиент №5 и счёт №5 не получили один ключ
--                   один и тот же клиент → всегда один и тот же ключ
-- =====================================================================


-- ===== 1. Таблицы =====
CREATE SCHEMA IF NOT EXISTS dds;
CREATE TABLE dds.dim_date (
  date_key    date PRIMARY KEY,
  year        int  NOT NULL,
  month       int  NOT NULL,
  weekday     int  NOT NULL,            -- 1 = понедельник … 7 = воскресенье
  is_weekend  boolean NOT NULL
);

CREATE TABLE dds.dim_currency (
  currency_code char(3) PRIMARY KEY,
  currency_name text NOT NULL
);

CREATE TABLE dds.dim_branch (
  branch_key   char(32) PRIMARY KEY,     -- хеш-ключ
  branch_id   int  NOT NULL UNIQUE,     -- натуральный ключ из источника
  branch_name text NOT NULL,
  city        text NOT NULL
);

CREATE TABLE dds.dim_client (
  client_key   char(32) PRIMARY KEY,
  client_id   bigint NOT NULL UNIQUE,
  last_name   text NOT NULL,
  first_name  text NOT NULL,
  city        text,
  branch_key   char(32) REFERENCES dds.dim_branch (branch_key)
);

-- ===== История клиентов SCD Type 2 =====

CREATE TABLE IF NOT EXISTS dds.dim_client_hist (
    client_key CHAR(32) NOT NULL,
    client_id BIGINT NOT NULL,
    last_name TEXT,
    first_name TEXT,
    city TEXT,
    branch_key CHAR(32),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    row_status CHAR(1) NOT NULL,
    PRIMARY KEY (client_key, valid_from)
);


CREATE TABLE dds.dim_account (
  account_key   char(32) PRIMARY KEY,
  account_id    bigint NOT NULL UNIQUE,
  currency_code char(3) NOT NULL REFERENCES dds.dim_currency (currency_code),
  open_date     date,
  close_date    date,
  status        text NOT NULL CHECK (status IN ('active', 'closed'))
);

CREATE TABLE dds.fact_transactions (
  txn_key       char(32) PRIMARY KEY,                     -- md5('src|txn|' || txn_id)
  txn_id        bigint NOT NULL UNIQUE,                   -- номер из источника; grain: одна операция
  date_key      date     NOT NULL,
  account_key   char(32) NOT NULL REFERENCES dds.dim_account (account_key),
  client_key    char(32) NOT NULL REFERENCES dds.dim_client (client_key),
  currency_code char(3)  NOT NULL REFERENCES dds.dim_currency (currency_code),
  txn_ts        timestamp NOT NULL,
  txn_type      text NOT NULL CHECK (txn_type IN ('in', 'out')),
  channel       text NOT NULL,
  amount        numeric(18,2) NOT NULL
);

-- ===== 2. Измерения =====

-- 2.1 Календарь: в источнике его нет — генерируем
INSERT INTO dds.dim_date (date_key, year, month, weekday, is_weekend)
SELECT d::date,
       EXTRACT(year   FROM d)::int,
       EXTRACT(month  FROM d)::int,
       EXTRACT(isodow FROM d)::int,
       EXTRACT(isodow FROM d) IN (6, 7)
FROM generate_series('2025-01-01'::date, '2026-12-31'::date, interval '1 day') AS d;
-- ожидаем: 730 строк

-- 2.2 Валюты
INSERT INTO dds.dim_currency (currency_code, currency_name)
SELECT currency_code, currency_name
FROM stg.currencies;
-- ожидаем: 10 строк

-- 2.3 Филиалы
INSERT into dds.dim_branch (branch_key, branch_id, branch_name, city)
SELECT md5('src|branch|' || branch_id), branch_id, branch_name, city
FROM stg.branches;
-- ожидаем: 20 строк
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT client_id) AS unique_clients
FROM stg.clients;
-- 2.4 Клиенты. Сначала «неизвестный клиент» для операций по счетам-сиротам
INSERT INTO dds.dim_client (client_key, client_id, last_name, first_name)
VALUES (md5('unknown'), -1, 'Неизвестный', 'клиент');

-- Потом настоящие клиенты без дублей.
-- branch_key считаем той же формулой, что в dim_branch — JOIN не нужен.
INSERT INTO dds.dim_client (client_key, client_id, last_name, first_name, city, branch_key)
SELECT md5('src|client|' || client_id), client_id, last_name, first_name, city,
       md5('src|branch|' || branch_id)
FROM (
  SELECT c.*,
         ROW_NUMBER() OVER (PARTITION BY client_id ORDER BY updated_at DESC) AS rn
  FROM stg.clients c
) x
WHERE rn = 1;
-- ожидаем: 5000 строк (+1 «неизвестный» = 5001)
-- Первоначальное заполнение: одна версия на клиента
TRUNCATE TABLE dds.dim_client_hist;

INSERT INTO dds.dim_client_hist (
    client_key,
    client_id,
    last_name,
    first_name,
    city,
    branch_key,
    valid_from,
    valid_to,
    row_status
)
SELECT
    client_key,
    client_id,
    last_name,
    first_name,
    city,
    branch_key,
    DATE '1900-01-01',
    DATE '9999-12-31',
    'A'
FROM dds.dim_client
WHERE client_id <> -1;
-- 2.5 Счета — все, даже сироты: у счёта своя жизнь
INSERT INTO dds.dim_account (account_key, account_id, currency_code, open_date, close_date, status)
SELECT md5('src|account|' || account_id), account_id, currency_code, open_date, close_date, status
FROM stg.accounts;
-- ожидаем: все счета источника (10 000; на Neon может быть 10 001)

-- ===== 3. Факт =====
-- account_key считаем формулой — без JOIN.
-- client_key тоже формулой, но сначала проверяем, есть ли такой клиент:
-- если нет (счёт-сирота) — ставим ключ «неизвестного клиента».
-- Дубли операций убираем ROW_NUMBER, как на уроке 5.

INSERT INTO dds.fact_transactions
  (txn_key, txn_id, date_key, account_key, client_key, currency_code, txn_ts, txn_type, channel, amount)
SELECT md5('src|txn|' || t.txn_id),
       t.txn_id,
       t.txn_ts::date,
       md5('src|account|' || t.account_id),
       COALESCE(c.client_key, md5('unknown')),
       t.currency_code,
       t.txn_ts,
       t.txn_type,
       t.channel,
       t.amount
FROM (
  SELECT tr.*,
         ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY updated_at DESC) AS rn
  FROM stg.transactions tr
) t
JOIN stg.accounts sa ON sa.account_id = t.account_id
LEFT JOIN dds.dim_client c ON c.client_id = sa.client_id
WHERE t.rn = 1;
-- ожидаем: 300 000 строк

-- ===== 4. Сверка с источником — каждая пара должна совпасть =====

SELECT (SELECT COUNT(*) FROM dds.fact_transactions)       AS fact_rows,
       (SELECT COUNT(DISTINCT txn_id) FROM stg.transactions) AS stg_unique_txn;

WITH clean AS (
  SELECT amount
  FROM (
    SELECT tr.*, ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY updated_at DESC) AS rn
    FROM stg.transactions tr
  ) x
  WHERE rn = 1
)
SELECT (SELECT SUM(amount) FROM dds.fact_transactions) AS fact_sum,
       (SELECT SUM(amount) FROM clean)                     AS stg_clean_sum;

-- Сколько операций на «неизвестном клиенте» и на какую сумму
SELECT COUNT(*) AS ops, SUM(amount) AS total
FROM dds.fact_transactions
WHERE client_key = md5('unknown');


-- ===== Очистка — если нужно начать заново (сначала факт, потом измерения) =====
-- DROP TABLE dds.fact_transactions;
-- DROP TABLE dds.dim_account;
-- DROP TABLE dds.dim_client_hist;
-- DROP TABLE dds.dim_client;
-- DROP TABLE dds.dim_branch;
-- DROP TABLE dds.dim_currency;
-- DROP TABLE dds.dim_date;
