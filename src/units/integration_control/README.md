# Integration control

The unit restores the D0 lineage and cutoffs. The start and completion times
in `lineage.sql` are the captured SQL Server values, not times generated when
this unit runs. Timestamp columns retain microsecond precision.

The estate currently runs D0 only. A replay caller uses the separate SQL files
below, without rerunning the D0 CTAS statements. Supply `:catalog` and
`:gold_schema` to each statement.

1. Before loading an entity, run the statements in `start_replay.sql` in order.
   Supply its exact legacy `:table_name`, the source `:new_cutoff`, and the
   actual `:data_load_started` time on the same clock as completion. The SELECT
   returns the reserved key and previous cutoff. If it returns no row, do not
   load. Serialize allocations per gold schema; the next key comes from the
   lineage high-water mark. Do not overlap replays for the same entity. To
   reproduce legacy key order, start entities in D0 lineage key order.
2. If `was_successful` is false, use that key for the entity load. If the load
   fails, leave the lineage pending and leave the entity cutoff unchanged.
   A retry at the same cutoff reuses the existing key and start time.
3. After a successful load, run `complete_replay.sql` in order with the returned
   `:lineage_key` and the actual `:data_load_completed` time. If start already
   returned `was_successful = true`, skip loading and rerun completion to recover
   any interrupted cutoff write. Completion preserves the first completion time
   and never moves a cutoff backwards or advances Date.
