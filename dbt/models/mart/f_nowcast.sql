-- Mart: f_nowcast
-- Daily composite respiratory nowcast score for Kings County, NY
-- composite_score = equal-weight average of available z-scores (0–3 signals)
{{
    config(
        materialized='table',
        schema='mart'
    )
}}

with ww as (
    select
        date,
        county_fips,
        avg(ww_z) as ww_z          -- average across multiple sites if present
    from {{ ref('stg_cdc_nwss') }}
    where county_fips = '36047'
    group by 1, 2
),
ed as (
    select
        date,
        ed_z
    from {{ ref('stg_hhs_facility') }}
    -- county is stored as fips_code; filter already applied in staging
),
tr as (
    select
        date,
        trends_z
    from {{ ref('stg_google_trends') }}
),
spine as (
    select date from ww
    union
    select date from ed
    union
    select date from tr
),
joined as (
    select
        s.date,
        coalesce(w.county_fips, '36047') as county_fips,
        'Kings'                           as county_name,
        w.ww_z,
        e.ed_z,
        t.trends_z,
        -- composite: mean of non-null z-scores
        (
            coalesce(w.ww_z, 0) * case when w.ww_z is not null then 1 else 0 end
          + coalesce(e.ed_z, 0) * case when e.ed_z is not null then 1 else 0 end
          + coalesce(t.trends_z, 0) * case when t.trends_z is not null then 1 else 0 end
        ) / nullif(
            (case when w.ww_z      is not null then 1 else 0 end
           + case when e.ed_z      is not null then 1 else 0 end
           + case when t.trends_z  is not null then 1 else 0 end), 0
        ) as composite_score
    from spine s
    left join ww w on w.date = s.date
    left join ed e on e.date = s.date
    left join tr t on t.date = s.date
)
select *
from joined
order by date desc


