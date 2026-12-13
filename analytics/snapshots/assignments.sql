{% snapshot observed_assignments %}
{{ config(target_schema='analytics', unique_key='vehicle_id', strategy='check', check_cols=['fleet_group','vehicle_type'],invalidate_hard_deletes=True) }}
select vehicle_id,fleet_group,vehicle_type from {{ source('warehouse','dim_vehicle') }} where valid_to is null
{% endsnapshot %}
