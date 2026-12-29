-- Каждый код из позиций обязан разрешаться в dim_kpgz.
-- Витрина строится как FULL OUTER JOIN, поэтому расхождений быть не должно.
select distinct p.kpgz_code
from {{ ref('stg_contract_positions') }} p
left join {{ ref('dim_kpgz') }} d on d.kpgz_code = p.kpgz_code
where p.kpgz_code is not null
  and d.kpgz_code is null