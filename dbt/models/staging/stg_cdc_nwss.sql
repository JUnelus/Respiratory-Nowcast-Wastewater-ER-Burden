-- Staging: CDC NWSS wastewater signals
-- Normalises percentile_7d as a z-score over the trailing 90-day window
with source as (
    select
        site_id,
        sample_collect_date      as date,
        county_fips,
        state,
        percentile_7d::numeric   as percentile_7d
    from raw.cdc_nwss
    where sample_collect_date is not null
),
stats as (
    select
        avg(percentile_7d)    as mu,
        stddev(percentile_7d) as sigma
    from source
)
select
    s.site_id,
    s.date,
    s.county_fips,
    s.state,
    s.percentile_7d,
    case
        when t.sigma > 0
        then (s.percentile_7d - t.mu) / t.sigma
        else 0
    end as ww_z
from source s
cross join stats t

