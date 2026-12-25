"""Runs the examples in the README against a live cluster and checks every answer.

usage: python3 scripts/smoke-test.py [ES_URL]   (default http://localhost:9200)

Creates and deletes the indices join-demo-companies and join-demo-people. Use a test cluster.
"""
import json
import random
import sys
import urllib.error
import urllib.request

ES = (sys.argv[1] if len(sys.argv) > 1 else "http://localhost:9200").rstrip("/")
COMPANIES, PEOPLE = "join-demo-companies", "join-demo-people"
rnd = random.Random(7)
failures = 0


def req(method, path, body=None):
    headers = {"Content-Type": "application/json"}
    if isinstance(body, str):
        headers["Content-Type"] = "application/x-ndjson"
        data = body.encode()
    else:
        data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(ES + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=120) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def check(name, ok, detail=""):
    global failures
    failures += 0 if ok else 1
    print(("ok    " if ok else "FAIL  ") + name + ("" if ok else f": {str(detail)[:600]}"))


def search(body, index=PEOPLE):
    status, r = req("POST", f"/{index}/_search", {"size": 1000, "track_total_hits": True, **body})
    if status != 200 or r["_shards"]["failed"]:
        return None, r
    return [h["_source"]["id"] for h in r["hits"]["hits"]], r


def join(**params):
    return {"index_join": {"alias": "employer", "index_name": COMPANIES, "join_field": "id",
                           "primary_field": "company_id", "cluster_collect": True, **params}}


def sort_by(**params):
    return {"_script": {"type": "number", "order": "asc", "script": {
        "lang": "index_query", "source": "join_sort", "params": {
            "alias": "employer", "index_name": COMPANIES, "join_field": "id", "primary_field": "company_id",
            "cluster_collect": True, **params}}}}


# Different shard counts on purpose: that is what cluster_collect is for.
req("DELETE", f"/{COMPANIES},{PEOPLE}?ignore_unavailable=true")
for index, shards, properties in (
        (COMPANIES, 3, {"id": {"type": "integer"}, "name": {"type": "keyword"}, "revenue": {"type": "long"},
                        "code": {"type": "keyword"}, "big": {"type": "long"}}),
        (PEOPLE, 2, {"id": {"type": "integer"}, "title": {"type": "keyword"}, "company_id": {"type": "integer"},
                     "company_big": {"type": "long"}})):
    status, r = req("PUT", f"/{index}", {"settings": {"number_of_shards": shards, "number_of_replicas": 0},
                                         "mappings": {"properties": properties}})
    assert status == 200, r

companies = {i: {"id": i, "name": f"Company {i}", "revenue": rnd.randint(1, 50) * 1_000_000, "code": f"c{i}",
                 "big": 3_000_000_000 + i} for i in range(1, 41)}
people = {}
for i in range(1, 301):
    people[i] = {"id": i, "title": rnd.choice(["engineer", "designer"])}
    if i % 10:  # one in ten has no employer
        people[i]["company_id"] = rnd.randint(1, 40)
        people[i]["company_big"] = 3_000_000_000 + people[i]["company_id"]
lines = []
for index, docs in ((COMPANIES, companies), (PEOPLE, people)):
    order = list(docs)
    rnd.shuffle(order)
    for i in order:
        lines += [json.dumps({"index": {"_index": index, "_id": str(i)}}), json.dumps(docs[i])]
status, r = req("POST", "/_bulk?refresh=true", "\n".join(lines) + "\n")
assert status == 200 and not r["errors"], r

BIG = {"range": {"revenue": {"gte": 25_000_000}}}
rich = {i for i, c in companies.items() if c["revenue"] >= 25_000_000}
employed_by_rich = {i for i, p in people.items() if p.get("company_id") in rich}

ids, r = search({"query": join(query=BIG)})
check("filter: people at companies over a revenue", ids is not None and set(ids) == employed_by_rich, r)

ids, r = search({"query": join(query=BIG, operation="exclude")})
check("exclude: everyone else, people with no company included",
      ids is not None and set(ids) == set(people) - employed_by_rich, r)

ids, r = search({"query": {"bool": {"filter": [{"term": {"title": "engineer"}}, join(query=BIG)]}}})
check("filter combined with an ordinary query", ids is not None and
      set(ids) == {i for i in employed_by_rich if people[i]["title"] == "engineer"}, r)

ids, r = search({"query": {"script": {"script": {"lang": "index_query", "source": "join_filter",
                                                  "params": join(query=BIG)["index_join"]}}}})
check("the same filter written as a script", ids is not None and set(ids) == employed_by_rich, r)

ids, r = search({"size": 0, "query": join(query=BIG), "aggs": {"titles": {"terms": {"field": "title"}}}})
check("aggregation over a joined filter", ids is not None and
      sum(b["doc_count"] for b in r["aggregations"]["titles"]["buckets"]) == len(employed_by_rich), r)


def revenue_order(i):
    c = people[i].get("company_id")
    return (c is None, -companies[c]["revenue"] if c else 0, c or 0, i)


by_revenue = sorted(people, key=revenue_order)
body = {"size": 20, "sort": [sort_by(sort=[{"revenue": "desc"}], _source=["name", "revenue"]), {"id": "asc"}]}
ids, r = search(body)
check("sort: people by their company's revenue", ids == by_revenue[:20], (ids, by_revenue[:20], r))
hit = r["hits"]["hits"][0] if ids else {}
company = companies[people[by_revenue[0]]["company_id"]]
check("sort: the hit carries the joined company's fields",
      hit.get("fields", {}).get("employer", [{}])[0].get("_source") == {k: company[k] for k in ("name", "revenue")},
      hit)

body["sort"][0] = sort_by(sort=[{"revenue": "desc"}], disable_primary_filtering=True)
walked, after = [], None
while True:
    ids, r = search({**body, **({"search_after": after} if after else {})})
    if not ids:
        break
    walked += ids
    after = r["hits"]["hits"][-1]["sort"]
check("sort: search_after pages through every person once, no company last", walked == by_revenue, r)

# In-place writes: a cached set stays in use until it is cleared or its ttl runs out.
newly_rich = next(i for i in companies if i not in rich and any(p.get("company_id") == i for p in people.values()))
req("POST", f"/{COMPANIES}/_update/{newly_rich}?refresh=true", {"doc": {"revenue": 99_000_000}})
now_rich = {i for i, p in people.items() if p.get("company_id") in rich | {newly_rich}}
stale, _ = search({"query": join(query=BIG)})
fresh, _ = search({"query": join(query=BIG, cache=False)})
check("cache: a write to the join index is not seen while the set is cached", set(stale or []) == employed_by_rich)
check("cache: \"cache\": false sees it", set(fresh or []) == now_rich)
status, r = req("DELETE", f"/_index_join/cache?index={COMPANIES}")
ids, _ = search({"query": join(query=BIG)})
check("cache: so does every search after DELETE /_index_join/cache", status == 200 and set(ids or []) == now_rich, r)
status, r = req("GET", "/_index_join/cache")
check("cache: GET /_index_join/cache answers", status == 200 and "nodes" in r, r)

# Limits: these must fail loudly, never answer wrongly.
ids, r = search({"query": join(join_field="code")})
check("limit: a keyword join field is refused", ids is None, r)
ids, r = search({"query": join(join_field="big", primary_field="company_big")})
check("limit: join keys over 32 bits are refused", ids is None, r)
ids, r = search({"query": join(query=BIG)}, index=f"{PEOPLE},{COMPANIES}")
check("limit: a joined search takes one index", ids is None, r)

req("DELETE", f"/{COMPANIES},{PEOPLE}")
print("all passed" if not failures else f"{failures} failed")
sys.exit(1 if failures else 0)
