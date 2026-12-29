-- Кросс-гранулярная сверка: сумма позиций = cost контракта.
-- Допуск из границы округления: 0.005 ₽ на позицию, минимум 0.05 ₽.
-- Измерено на полном наборе: 1 расхождение 0.04 ₽ при 12 позициях → покрывается.
with agg as (
    select
        p.contract_id,
        sum(p.position_sum)      as positions_total,
        max(c.cost)              as cost,
        max(c.positions_count)   as positions_count
    from {{ ref('stg_contract_positions') }} p
    join {{ ref('stg_contracts') }} c using (contract_id)
    group by p.contract_id
)
select *
from agg
where abs(positions_total - cost) > greatest(0.05, 0.005 * positions_count)