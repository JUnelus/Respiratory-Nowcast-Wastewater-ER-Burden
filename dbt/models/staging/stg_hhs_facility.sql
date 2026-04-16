-- Staging: HHS hospital / ED metrics
-- Rolls up to county-day and computes z-score for ER utilisation
with source as (
    select
        collection_date                          as date,
        county,
        state,
        sum(er_visits)::numeric                  as er_visits,
        sum(staffed_beds)::numeric               as staffed_beds,
        sum(inpatient_beds_used_covid)::numeric  as inpatient_beds_used_covid
    from raw.hhs_facility
    where collection_date is not null
          and state = 'NY'
          and county = '36047'  -- fips_code for Kings County stored as county
    group by 1, 2, 3
),
stats as (
    select
        avg(er_visits)    as mu,
        stddev(er_visits) as sigma
    from source
)
select
    s.date,
    s.county,
    s.state,
    s.er_visits,
    s.staffed_beds,
    s.inpatient_beds_used_covid,
    case
        when t.sigma > 0
        then (s.er_visits - t.mu) / t.sigma
        else 0
    end as ed_z
from source s
cross join stats t


