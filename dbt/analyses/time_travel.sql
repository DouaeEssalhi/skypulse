-- Iceberg time travel: how many aircraft were tracked over Morocco at a past moment vs now.
-- Every Iceberg commit is an immutable snapshot, so past states stay queryable.
with snap as (
    select snapshot_id, committed_at
    from iceberg.silver."positions$snapshots"
    order by committed_at
    limit 1
)
select 'first snapshot' as version, (select committed_at from snap) as as_of, count(*) as morocco_reports
from {{ ref('silver_positions') }} for version as of (select snapshot_id from snap)
where region = 'Morocco'
union all
select 'current', current_timestamp, count(*)
from {{ ref('silver_positions') }}
where region = 'Morocco'
