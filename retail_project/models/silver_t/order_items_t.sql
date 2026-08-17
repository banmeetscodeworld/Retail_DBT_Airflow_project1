--want to perform incremental data modeling on silver so as not to add all the records at each time
--for incremental model, we need to specify the unique_id so that dbt can identify new records and update existing ones
{{ 
    config(
        materialized='incremental',
        unique_key='order_item_id'
    )
 }}
select 
    * , current_timestamp() as processed_at
from
{{ source('retail_databricks', 'order_items') }}

--this way we perform incremental data ingestion with upserts in dbt
{% if is_incremental()%}
 where updated_timestamp > (select coalesce(max(updated_timestamp), '1900-01-01') from {{ this }})
{% endif %}