-- Staging: Google Trends – pivot keywords to columns and z-score each
with source as (
    select
        date,
        keyword,
        interest::numeric as interest
    from raw.google_trends
    where date is not null
),
pivoted as (
    select
        date,
        max(case when keyword = 'fever'         then interest end) as fever,
        max(case when keyword = 'cough'         then interest end) as cough,
        max(case when keyword = 'flu symptoms'  then interest end) as flu_symptoms
    from source
    group by 1
),
combined as (
    select
        date,
        coalesce(fever, 0) + coalesce(cough, 0) + coalesce(flu_symptoms, 0) as combined_interest
    from pivoted
),
stats as (
    select
        avg(combined_interest)    as mu,
        stddev(combined_interest) as sigma
    from combined
)
select
    c.date,
    c.combined_interest,
    case
        when t.sigma > 0
        then (c.combined_interest - t.mu) / t.sigma
        else 0
    end as trends_z
from combined c
cross join stats t

