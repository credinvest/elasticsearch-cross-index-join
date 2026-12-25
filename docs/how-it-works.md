# How it works

A joined filter runs in two steps: read the keys of the matching documents in the joined index (the *collect*), then keep the documents of the searched index whose key is in that set.

## Key sets

Sets are [Roaring bitmaps](https://roaringbitmap.org), in memory and between nodes. They stay small for scattered keys and for dense ranges.

The coordinating node runs the collect once, caches the set, and sends each data node a reference to it. A data node looks for the set in this order:

1. in the request, if the set is small;
2. in its own cache;
3. on the coordinating node. Shards on the same node share one fetch;
4. by running the collect itself, if the coordinating node no longer has it.

The cache key holds the UUID of the joined index, the join field and the query. A rebuilt index therefore never matches an old entry. In-place writes do not change the key, which is why they need the cache cleared.

## The filter

`index_join` compiles to a Lucene query with two ways to run, and Lucene picks one per segment:

- look the keys up in the index of `primary_field`, which is fast for a small set;
- go through the documents the rest of the query matched and check each key against the bitmap, which is fast when another clause has already narrowed things down.

Above `index_join.points_lead_max_terms` keys only the second is offered.

The first run over a segment also stores which documents matched, so the next page does not repeat the work. Segments never change and the cache key includes a hash of the key set, so this cache cannot serve an old answer.

## The sort

With `cluster_collect: true`, the coordinating node:

1. collects the join keys of the documents the search matches;
2. sorts the joined index restricted to those keys, and takes the first `offset + page size` distinct keys;
3. sends that page of keys to the shards, which sort their documents by position in it.

The join key is always added as the last sort of the joined index. Without it, documents with equal values could be picked differently for each page size, and pages would repeat or skip rows.

## Notes for contributors

- Do not change `ShardSearchRequest.source()` in place. Shards on the same node share that object. Copy it, change the copy, and set it back.
- A cached set is shared by concurrent searches. Never modify one.
- Do no I/O in the fetch phase. A blocking search from a search thread can deadlock a small thread pool.
- Code that turns a query containing `index_join` into a Lucene query must have a `QueryExecutionContext` on the thread.
- `ESIntegTestCase` with several nodes in one JVM cannot run the plugin, because its components are held in a static field. Unit tests use a single node. For several nodes use `./gradlew run` and the scripts in `scripts/`.
- Load test data in shuffled order. Rows written in key order hide tie-break bugs.
