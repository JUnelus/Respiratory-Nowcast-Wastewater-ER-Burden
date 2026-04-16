# Project Scorecard (Senior Data Engineering Signals)

## Competency matrix

| Competency | Evidence in this repo | Signal strength |
|---|---|---|
| End-to-end platform ownership | Ingestion, warehousing, orchestration, API | High |
| Data modeling and analytics engineering | dbt staging + mart nowcast model | High |
| External API integration | CDC + HHS + Google Trends ingestion | High |
| Operational thinking | Airflow DAGs, local runner, health endpoint | Medium-High |
| Reliability and reproducibility | Evidence logs + run instructions | Medium-High |
| Product thinking | Business framing and risk-index output | High |

## What a hiring panel can infer

- Can drive ambiguous problem statements into clear data products
- Can manage cross-layer dependencies (source, model, service)
- Can communicate both technical depth and business outcomes
- Can prioritize execution and deliver demonstrable artifacts

## Suggested resume bullets

- Built an end-to-end respiratory nowcast platform integrating CDC, HHS, and Google Trends data into a unified daily risk index served via FastAPI.
- Designed dbt-based warehouse models to normalize heterogeneous source signals into z-score features and a composite mart table (`mart.f_nowcast`).
- Implemented resilient ingestion workflows with schema adaptation and reproducible local execution, producing verified load metrics across three external sources.
- Delivered a production-style project package with architecture docs, run evidence, and API contracts to support stakeholder adoption and interview-grade review.

## Suggested interview demo sequence

1. Start from business problem and why each source is predictive
2. Walk through ingestion contracts and source drift handling
3. Show dbt lineage from raw tables to `mart.f_nowcast`
4. Call `/nowcast` endpoint and interpret output
5. Close with productionization roadmap (tests, CI, observability)

