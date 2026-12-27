-- Exercise sparse dates, weighting and the exact boundary through the published view.
begin;
insert into analytics.fleet_group_day
    (day, fleet_group, group_day_key, vehicles, miles, service_cost, utilization)
values
    ('2026-01-01', 'WindowFixture', 'fixture-1', 2, 0, 100, 1),
    ('2026-01-02', 'WindowFixture', 'fixture-2', 4, 20, 10, 0.25),
    ('2026-01-31', 'WindowFixture', 'fixture-3', 1, 10, 5, 1);

do $$
begin
    if not exists (
        select 1 from analytics.fleet_cost_30d
        where fleet_group='WindowFixture' and day='2026-01-01'
        and maintenance_per_mile is null
    ) then raise exception 'Zero miles must produce a null ratio';
    end if;
    if not exists (
        select 1 from analytics.fleet_cost_30d
        where fleet_group='WindowFixture' and day='2026-01-31'
        and observed_days=2 and vehicle_days=5 and service_cost=15
        and maintenance_per_mile=0.5 and abs(utilization-0.4)<0.000001
    ) then raise exception 'Window bounds or weighting failed';
    end if;
end $$;
rollback;
