-- Сумма cost после разворота позиций не должна превышать сумму по контрактам.
-- Тест падает, если кто-то просуммировал cost на позиционном грануле.
with contract_total as (
    select sum(cost) as amt from {{ ref('stg_contracts') }}
),
position_grain as (
    select sum(c.cost) as amt
    from {{ ref('stg_contract_positions') }} p
    join {{ ref('stg_contracts') }} c using (contract_id)
)
select p.amt as inflated, c.amt as correct
from position_grain p, contract_total c
where p.amt > c.amt * 1.0001