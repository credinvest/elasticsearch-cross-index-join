# Cross-index joins for Elasticsearch

An Elasticsearch plugin that filters and sorts one index by the documents of another, at query time.

Say you have a `people` index and a `companies` index. This finds people who work at companies with over $25M in revenue, without copying revenue onto every person:

```json
POST /people/_search
{
  "query": {
    "index_join": {
      "alias": "employer",
      "index_name": "companies",
      "join_field": "id",
      "primary_field": "company_id",
      "cluster_collect": true,
      "query": { "range": { "revenue": { "gte": 25000000 } } }
    }
  }
}
```

It can also sort people by their company's revenue, and return the company's fields on each hit.

## Is it for you?

Use it when the joined data changes often, or differs per customer, so that copying it onto every document means constant reindexing.

If you can copy the field onto the document and keep it up to date, do that instead: an ordinary filter is faster than any join. Elasticsearch's own [`terms` lookup](https://www.elastic.co/guide/en/elasticsearch/reference/8.11/query-dsl-terms-query.html#query-dsl-terms-lookup) is enough when the list of ids sits in a single document.

Read the [limits](#limits) before you start. The main ones: it runs on Elasticsearch 8.11.4 only, join keys must be 32-bit integers, and it is not safe with document-level or field-level security.

## Install

On **every** node, with Elasticsearch 8.11.4:

```sh
bin/elasticsearch-plugin install https://github.com/credinvest/elasticsearch-cross-index-join/releases/download/v0.1.0/cross-index-join-0.1.0-es8.11.4.zip
```

Restart each node afterwards. All nodes must run the same version of the plugin. The [releases page](https://github.com/credinvest/elasticsearch-cross-index-join/releases) also has a SHA-256 checksum for the zip.

To build it yourself, use Java 17 and run `./gradlew assemble`. The zip is written to `build/distributions/cross-index-join.zip`; install it with a `file:///` URL.

To try it without touching a cluster of yours, start a two-node one with the plugin installed, then run every example on this page against it:

```sh
./gradlew run
python3 scripts/smoke-test.py http://localhost:9200
```

## Filter

`index_join` is an ordinary query. It works inside `bool`, `nested` and the other compound queries, and with aggregations.

| Parameter | Default | |
|---|---|---|
| `index_name` | required | The index to join to. |
| `join_field` | required | The key in the joined index. |
| `primary_field` | `id` | The key in the index you are searching. |
| `alias` | index name | A name for this join. Needed when one search joins the same index twice. |
| `query` | match all | Which documents of the joined index count. |
| `operation` | `include` | `exclude` keeps the documents that do **not** match, including those with no key. |
| `cluster_collect` | `false` | See below. Set it to `true` unless you know your shards line up. |
| `cache` | `true` | `false` reads the joined index again for this request. |

**About `cluster_collect`.** By default each shard joins only to the shard with the same number in the other index. That is fastest, but it is right only when both indices have the same number of shards, are routed by the join key, and have those shards on the same nodes. With `cluster_collect: true` the plugin reads the whole joined index, so any layout works.

The filter can also be written as a script query, `"lang": "index_query", "source": "join_filter"`, with the same parameters under `params`. Clients that only accept standard query types can use that form.

## Sort

```json
POST /people/_search
{
  "sort": [
    {
      "_script": {
        "type": "number",
        "order": "asc",
        "script": {
          "lang": "index_query",
          "source": "join_sort",
          "params": {
            "alias": "employer",
            "index_name": "companies",
            "join_field": "id",
            "primary_field": "company_id",
            "cluster_collect": true,
            "sort": [{ "revenue": "desc" }],
            "_source": ["name", "revenue"]
          }
        }
      }
    },
    { "id": "asc" }
  ]
}
```

- Keep `"type": "number"` and `"order": "asc"` as they are. The direction goes in the inner `sort`.
- The joined company's fields come back on each hit under `fields.<alias>`.
- Ties on the joined value are ordered by join key, then by the rest of your `sort`.
- `from` and `search_after` both work.
- **People with no company are dropped by default** when the page fills up, from the hits and from the total. Add `"disable_primary_filtering": true` to keep them. They then sort last.
- A search can have one join sort, and it can page through the first 10,000 join keys. Raise that with `sort_max_items_limit`.

## Caching

The set of matching keys is kept in memory on each node, so repeating a filter is cheap. The cost is that **a write to the joined index is not seen until the cached set expires**, after 6 hours by default. You have three ways to deal with that:

- Clear it after you write: `DELETE /_index_join/cache?index=companies`
- Shorten `index_join.cache.ttl`. `0` turns the cache off.
- Send `"cache": false` with the requests that must be exact.

Rebuilding an index and moving its alias needs none of these: the new index gets its own entries.

`GET /_index_join/cache` shows what each node holds, with hits and misses.

The [settings](docs/settings.md) are all dynamic. [How it works](docs/how-it-works.md) covers the design.

## Limits

- **Elasticsearch 8.11.4 only.** Plugins are tied to an exact version. To build for another one, change `elasticsearch.version`; expect to fix compile errors.
- **Join keys are 32-bit integers.** Text keys, and numbers above 2,147,483,647, are refused.
- **Do not use it with document-level or field-level security.** The cache is shared by all users and does not record whose permissions a set was read with, so one user's search could be answered from what another may see.
- **The joined index is read from primary shards.** If one is missing, the search fails instead of giving a partial answer.
- **Very large joined indices can be cut short.** The plugin reads at most 100 million matching documents per shard of the joined index, then answers from what it has and only logs a warning. Raise `index_join.max_items_limit` if you may reach that.
- **One index per joined search.** Searching several indices at once is refused.
- `_source` works on join sorts, and on filters without `cluster_collect`.
- A join sort cannot use a `primary_field` inside a `nested` mapping. Filters can.
- Cached keys live on the heap: up to 256 MB per node, plus 128 MB for the per-segment cache. Both are settings.

## Tests

```sh
./gradlew test
```

`scripts/smoke-test.py` and `scripts/join-sort-bruteforce.py` test a live cluster. Both create and delete indices, so point them at a disposable one.

## Licence

[MIT](LICENSE). The zip also contains two [Apache 2.0 libraries](licenses/THIRD-PARTY.txt). Built at [CRED](https://credplatform.com). Not affiliated with Elastic.
