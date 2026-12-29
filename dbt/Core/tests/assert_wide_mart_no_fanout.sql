-- Широкая витрина обязана иметь ровно столько строк, сколько фактов контрактов.
-- Если джойн размножил строки — тест вернёт расхождение.
select
    (select count(*) from {{ ref('mart_contract_wide') }}) as wide_rows,
    (select count(*) from {{ ref('fct_contract') }})       as fact_rows
where (select count(*) from {{ ref('mart_contract_wide') }})
   <> (select count(*) from {{ ref('fct_contract') }})