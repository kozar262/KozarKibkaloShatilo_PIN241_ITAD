with counts as (
    select
        (select count(*) from {{ source('raw', 'listings_raw') }}) as raw_rows,
        (select count(*) from {{ ref('staging_listings') }}) as staging_rows,
        (select count(*) from {{ ref('quarantine') }}
         where quality_rule_ids is not null) as quarantine_rows
)
select * from counts
where raw_rows <> staging_rows + quarantine_rows
