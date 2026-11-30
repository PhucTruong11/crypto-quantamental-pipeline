-- Ephemeral fixture for the onboarding check. The smoke target uses a temporary warehouse.
{{ config(materialized='table', enabled=(target.name == 'smoke')) }}
select count(*)::integer as n from (values (1), (2)) as fixture(i)
