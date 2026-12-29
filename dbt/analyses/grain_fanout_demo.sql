-- Демонстрация ловушки гранулярности.
-- cost живёт на уровне контракта; в среднем 4.20 позиции на контракт, максимум 2472.
-- Наивное суммирование cost после разворота позиций завышает результат.
with contract_total as (
    select sum(cost) as correct_amount, count(*) as contracts
    from {{ ref('stg_contracts') }}
),
naive as (
    select sum(c.cost) as inflated_amount, count(*) as position_rows
    from {{ ref('stg_contract_positions') }} p
    join {{ ref('stg_contracts') }} c using (contract_id)
)
select
    ct.contracts,
    n.position_rows,
    round(n.position_rows::numeric / ct.contracts, 2)      as fanout_factor,
    ct.correct_amount,
    n.inflated_amount,
    round(n.inflated_amount / ct.correct_amount, 2)        as inflation_ratio
from contract_total ct, naive n