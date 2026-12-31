-- Доли обязаны лежать в 0..100. Ловит ошибки знаменателя.
select 'msp_yearly' as src, agg_sk as sk, msp_share_pct as val
from {{ ref('mart_msp_yearly') }}
where msp_share_pct is not null and (msp_share_pct < 0 or msp_share_pct > 100)
union all
select 'msp_by_grbs', agg_sk, msp_share_pct
from {{ ref('mart_msp_by_grbs') }}
where msp_share_pct is not null and (msp_share_pct < 0 or msp_share_pct > 100)
union all
select 'concentration_cr4', concentration_sk, cr4_pct
from {{ ref('mart_supplier_concentration') }}
where cr4_pct < 0 or cr4_pct > 100
union all
select 'reconciliation', period_label, key_coverage_pct
from {{ ref('mart_source_reconciliation') }}
where key_coverage_pct is not null and (key_coverage_pct < 0 or key_coverage_pct > 100)