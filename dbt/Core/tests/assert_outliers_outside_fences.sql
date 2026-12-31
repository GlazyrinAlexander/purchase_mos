-- В витрину выбросов не должны попасть позиции внутри границ.
select position_sk, unit_price, lower_fence, upper_fence
from {{ ref('mart_price_outliers') }}
where unit_price between lower_fence and upper_fence