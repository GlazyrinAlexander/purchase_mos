-- Порог устойчивости медианы должен соблюдаться.
select benchmark_sk, observations
from {{ ref('mart_unit_price_benchmark') }}
where observations < 30