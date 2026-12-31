-- Четыре категории обязаны давать ровно все контракты.
select agg_sk, contracts,
       supplier_unmatched + msp_flag_missing + msp_contracts + non_msp_contracts as bucket_sum
from {{ ref('mart_msp_yearly') }}
where supplier_unmatched + msp_flag_missing + msp_contracts + non_msp_contracts <> contracts