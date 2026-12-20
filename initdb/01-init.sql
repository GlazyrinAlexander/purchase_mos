-- Сырьё: заполняется загрузчиком, читается через dbt source
CREATE SCHEMA IF NOT EXISTS raw;

-- Слои трансформации: создаёт и заполняет dbt
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;

-- Векторный поиск
CREATE EXTENSION IF NOT EXISTS vector;

COMMENT ON SCHEMA raw          IS 'Сырые данные из источников (закупки Москвы). Заполняется загрузчиком, не управляется dbt.';
COMMENT ON SCHEMA staging      IS 'dbt staging: тонкие обёртки над raw, типизация и очистка.';
COMMENT ON SCHEMA intermediate IS 'dbt intermediate: джойны и бизнес-логика.';
COMMENT ON SCHEMA marts        IS 'dbt marts: итоговые бизнес-витрины для BI и поиска.';