"""Randomized join_sort walks vs a brute-force sort, against a real multi-node cluster.

Port of src/test/.../JoinSortBruteForce.java with larger sizes. Exits non-zero on any mismatch.

usage: python3 scripts/join-sort-bruteforce.py ES_URL ROUNDS [SEED|-] [ALIGNED_NODE (default runTask-0)]

NOT read-only: creates and deletes indices rprimary / rjoin and clears the join cache
cluster-wide. Shard-aligned rounds pin both indices to the node named `runTask-0` (so they stay
co-located), as `./gradlew run` names its first node. Point it
at a disposable cluster only.
"""
import json
import random
import sys
import time
import urllib.request

ES, ROUNDS = sys.argv[1], int(sys.argv[2])
SEED = int(sys.argv[3]) if len(sys.argv) > 3 and sys.argv[3] != "-" else random.randrange(1 << 30)
ALIGNED_NODE = sys.argv[4] if len(sys.argv) > 4 else "runTask-0"  # where shard-aligned rounds pin both indices
rnd = random.Random(SEED)


def req(method, path, body=None, ndjson=False):
    data = None
    headers = {"Content-Type": "application/x-ndjson" if ndjson else "application/json"}
    if body is not None:
        data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
    r = urllib.request.Request(ES + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=120) as resp:
            return json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def round_(n):
    cluster = rnd.random() < 0.6
    join_shards = rnd.randint(1, 6)
    primary_shards = rnd.randint(1, 6) if cluster else join_shards
    keys = rnd.randint(20, 400)
    people = rnd.randint(keys, keys * 6)
    desc = rnd.random() < 0.5
    dpf = rnd.random() < 0.5
    page = rnd.choice([3, 7, 10, 20, 25, 50])
    walks = ["search_after", "from"]
    label = (f"round {n} [cluster={cluster} shards={primary_shards}/{join_shards} keys={keys} "
             f"people={people} desc={desc} dpf={dpf} page={page}]")

    req("DELETE", "/rprimary,rjoin?ignore_unavailable=true")
    alloc = {} if cluster else {"index.routing.allocation.require._name": ALIGNED_NODE}
    for created in (
            req("PUT", "/rjoin", {"settings": {"number_of_shards": join_shards, "number_of_replicas": 0, **alloc},
                                  "mappings": {"properties": {"key": {"type": "long"}, "v": {"type": "long"}}}}),
            req("PUT", "/rprimary", {"settings": {"number_of_shards": primary_shards, "number_of_replicas": 0, **alloc},
                                     "mappings": {"properties": {"id": {"type": "long"}, "key": {"type": "long"},
                                                                 "jobs": {"type": "nested", "properties": {
                                                                     "title": {"type": "keyword"}}}}}})):
        assert created.get("acknowledged"), f"{label} index creation failed: {json.dumps(created)[:300]}"
    health = req("GET", "/_cluster/health/rprimary,rjoin?wait_for_status=green&timeout=60s")
    assert not health.get("timed_out") and health.get("status") == "green", \
        f"{label} indices not green (is there a node named {ALIGNED_NODE!r}?): {json.dumps(health)[:300]}"

    best, lines, row = {}, [], 0
    key_order = list(range(1, keys + 1))
    rnd.shuffle(key_order)
    for k in key_order:
        for _ in range(rnd.randint(1, 3)):
            row += 1
            doc = {"key": k}
            if rnd.randint(1, 100) > 15:
                v = rnd.randint(0, 3)
                doc["v"] = v
                prev = best.get(k)
                best[k] = v if prev is None else (max(prev, v) if desc else min(prev, v))
            meta = {"_index": "rjoin", "_id": str(row)}
            if not cluster:
                meta["routing"] = str(k)
            lines += [json.dumps({"index": meta}), json.dumps(doc)]
    sort_key = {}
    person_order = list(range(1, people + 1))
    rnd.shuffle(person_order)
    for p in person_order:
        k = p if p <= keys else rnd.randint(1, keys)
        pk = [k]
        if cluster and k < keys and rnd.randint(1, 100) <= 20:
            pk.append(rnd.randint(k + 1, keys))
        sort_key[p] = k
        meta = {"_index": "rprimary", "_id": str(p)}
        if not cluster:
            meta["routing"] = str(k)
        lines += [json.dumps({"index": meta}),
                  json.dumps({"id": p, "key": pk, "jobs": [{"title": "a"}, {"title": "b"}]})]
    res = req("POST", "/_bulk?refresh=true", "\n".join(lines) + "\n", ndjson=True)
    assert not res.get("errors"), label + " bulk errors"
    req("DELETE", "/_index_join/cache")

    def order(p):
        v = best.get(sort_key[p])
        missing = v is None
        return (missing, 0 if missing else (-v if desc else v), sort_key[p], p)

    expected = sorted(person_order, key=order)
    params = {"alias": f"rs{n}", "index_name": "rjoin", "join_field": "key", "primary_field": "key",
              "sort": [{"v": "desc" if desc else "asc"}]}
    if cluster:
        params["cluster_collect"] = True
    if dpf:
        params["disable_primary_filtering"] = True
    sort = [{"_script": {"type": "number", "order": "asc",
                         "script": {"lang": "index_query", "source": "join_sort", "params": params}}},
            {"id": "asc"}]

    ok = True
    for walk in walks:
        out, after, t0, pages = [], None, time.time(), 0
        while True:
            body = {"size": page, "track_total_hits": True, "_source": ["id"], "sort": sort,
                    "query": {"match_all": {}}}
            if walk == "from":
                body["from"] = pages * page
            elif after is not None:
                body["search_after"] = after
            r = req("POST", "/rprimary/_search", body)
            if "error" in r or r["_shards"]["failed"]:
                print(f"FAIL {label} {walk}: page {pages} error {json.dumps(r.get('error') or r['_shards'])[:400]}")
                return False
            if r["hits"]["total"]["value"] != people:
                print(f"FAIL {label} {walk}: page {pages} total {r['hits']['total']['value']} != {people}")
                return False
            hits = r["hits"]["hits"]
            if not hits:
                break
            out += [h["_source"]["id"] for h in hits]
            after = hits[-1]["sort"]
            pages += 1
            if pages > 2 * people:
                break
        if out != expected:
            d = next((i for i, (a, b) in enumerate(zip(out, expected)) if a != b), min(len(out), len(expected)))
            print(f"FAIL {label} {walk}: rows {len(out)}/{len(expected)} unique {len(set(out))}, first diff at {d}"
                  f" got {out[d:d + 6]} want {expected[d:d + 6]}")
            ok = False
        else:
            print(f"ok   {label} {walk}: {pages} pages in {time.time() - t0:.1f}s")
    return ok


print(f"seed {SEED}")
failed = sum(0 if round_(i) else 1 for i in range(ROUNDS))
print(f"done: {ROUNDS - failed}/{ROUNDS} rounds passed")
sys.exit(1 if failed else 0)
