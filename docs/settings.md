# Settings

All of these are cluster settings and can be changed while the cluster runs.

| Setting | Default | |
|---|---|---|
| `index_join.cache.enabled` | `true` | Keep collected key sets on each node. |
| `index_join.cache.max_size` | `256mb` | Heap budget per node. The least recently used sets go first. |
| `index_join.cache.ttl` | `6h` | Oldest a cached set may be. `0` stores nothing. |
| `index_join.inline_max_size` | `256kb` | Sets up to this size travel with the search request. Nodes fetch larger ones once from the coordinating node. |
| `index_join.pull_on_miss` | `true` | `false` sends every set with the request, whatever its size. |
| `index_join.pull_timeout` | `30s` | How long a node waits for a set from the coordinating node. |
| `index_join.collect_timeout` | `60s` | How long a search waits for the joined index to be read. |
| `index_join.points_lead_max_terms` | `10000` | Above this many keys, the join checks candidate documents instead of looking keys up in the index. Looking up is slower for large sets. |
| `index_join.rewrite_script_filters` | `true` | Run `join_filter` scripts as the native `index_join` query where possible. |
| `index_join.max_items_limit` | `100000000` | Most documents read from the joined index per shard. Past it the join answers from a partial set and logs a warning. |
| `index_join.segment_cache.enabled` | `true` | Remember which documents of a segment a key set matched. |
| `index_join.segment_cache.max_size` | `128mb` | Heap budget per node. Circuit breakers do not count it. |
| `index_join.segment_cache.min_doc_count` | `10000` | Segments smaller than this are not cached. |

## Per request

These go next to `index_name`:

| Parameter | |
|---|---|
| `cache: false` | Use neither cache for this join. |
| `segment_cache: false` | Skip only the per-segment cache. Useful for an index that is written to all the time. |
| `tiebreak_by_join_key: false` | Join sorts only. Leaves ties on the joined value in no fixed order, so pages may repeat or skip rows. |
