{#
    A cast from timestamp to timestamp_ntz reads the session time zone; epoch seconds and
    timestamp_ntz arithmetic do not, so the result is the same in every session (ADR 0016).
    unix_seconds drops fractions, and period boundaries have none.
#}
{% macro to_warsaw_local(timestamp_utc) -%}
    convert_timezone(
        'UTC',
        'Europe/Warsaw',
        timestamp_ntz '1970-01-01 00:00:00'
        + make_dt_interval(0, 0, 0, unix_seconds({{ timestamp_utc }}))
    )
{%- endmacro %}
