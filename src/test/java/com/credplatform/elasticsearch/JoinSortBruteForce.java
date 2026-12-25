package com.credplatform.elasticsearch;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.sort.ScriptSortBuilder.ScriptSortType;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;

import com.carrotsearch.randomizedtesting.generators.RandomNumbers;
import com.credplatform.elasticsearch.action.joincache.JoinCacheAction;
import com.credplatform.elasticsearch.action.joincache.JoinCacheNodesRequest;
import com.credplatform.elasticsearch.join.AbstractBaseJoinFactory;
import com.credplatform.elasticsearch.join.JoinClause;
import com.credplatform.elasticsearch.join.JoinSortFactory;

/**
 * One randomized join-sort round against a brute-force sort of the joined rows.
 *
 * <p>Single node only: every shard request is local, so nothing here crosses the wire. An
 * in-JVM multi-node {@code ESIntegTestCase} cannot run this plugin — the static
 * {@code CrossIndexJoinPluginComponents} gives every in-JVM node the same thread pool, and
 * remote shards then lose their {@code QueryExecutionContext}. The same walk runs against a real
 * multi-node cluster with {@code scripts/join-sort-bruteforce.py}.
 *
 * <p>Randomized: shard counts, page size, sort direction, {@code disable_primary_filtering},
 * cluster vs shard-aligned (routed) path. The data is built to hit every defect found so far:
 * values from a tiny range (heavy ties), 1-3 join-index rows per key (the best one orders the
 * key), ~15% of rows without the sort value (they sort last), join-index rows and primaries
 * written in shuffled order (Lucene doc order != id order), primaries with nested documents
 * (sparse doc values), and — on the cluster path — primaries carrying a second, higher join key
 * (the lowest is the sort key, as on the People index's {@code currentCompanyIds}).
 *
 * <p>The expected order is: key's value (missing last), then join key, then primary id. Every
 * walk, with {@code search_after} and with {@code from}, must equal it exactly, and every page
 * must report the full total.
 */
final class JoinSortBruteForce {

    private JoinSortBruteForce() {
    }

    static void round(Client client, Random random, int round) {
        final boolean cluster = random.nextBoolean();
        final int joinShards = RandomNumbers.randomIntBetween(random, 1, 5);
        final int primaryShards = cluster ? RandomNumbers.randomIntBetween(random, 1, 5) : joinShards;
        final int keys = RandomNumbers.randomIntBetween(random, 20, 60);
        final int people = RandomNumbers.randomIntBetween(random, 60, 160);
        final boolean desc = random.nextBoolean();
        final boolean disableFiltering = random.nextBoolean();
        final int pageSize = RandomNumbers.randomIntBetween(random, 3, 11);
        final String label = "round " + round + " [cluster=" + cluster + ", shards=" + primaryShards + "/"
                + joinShards + ", keys=" + keys + ", people=" + people + ", desc=" + desc + ", dpf="
                + disableFiltering + ", page=" + pageSize + "]";

        client.admin().indices().prepareDelete("rprimary", "rjoin")
                .setIndicesOptions(IndicesOptions.lenientExpandOpen()).get();
        assertAcked(client.admin().indices().prepareCreate("rjoin")
                .setSettings(Settings.builder().put("index.number_of_shards", joinShards)
                        .put("index.number_of_replicas", 0))
                .setMapping("""
                        {"properties":{"key":{"type":"long"},"v":{"type":"long"}}}"""));
        assertAcked(client.admin().indices().prepareCreate("rprimary")
                .setSettings(Settings.builder().put("index.number_of_shards", primaryShards)
                        .put("index.number_of_replicas", 0))
                .setMapping("""
                        {"properties":{"id":{"type":"long"},"key":{"type":"long"},
                          "jobs":{"type":"nested","properties":{"title":{"type":"keyword"}}}}}"""));
        client.admin().cluster().prepareHealth("rprimary", "rjoin").setWaitForGreenStatus().get();

        Map<Integer, Long> best = new HashMap<>(); // key -> ordering value; absent = missing
        BulkRequestBuilder bulk = client.prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        int rowId = 0;
        List<Integer> keyOrder = new ArrayList<>();
        for (int k = 1; k <= keys; k++) {
            keyOrder.add(k);
        }
        Collections.shuffle(keyOrder, random);
        for (int k : keyOrder) {
            int rows = RandomNumbers.randomIntBetween(random, 1, 3);
            for (int r = 0; r < rows; r++) {
                Map<String, Object> doc = new HashMap<>();
                doc.put("key", k);
                if (RandomNumbers.randomIntBetween(random, 1, 100) > 15) {
                    long v = RandomNumbers.randomIntBetween(random, 0, 3);
                    doc.put("v", v);
                    Long prev = best.get(k);
                    best.put(k, prev == null ? v : desc ? Math.max(prev, v) : Math.min(prev, v));
                }
                IndexRequestBuilder index = client.prepareIndex("rjoin").setId(String.valueOf(++rowId)).setSource(doc);
                if (!cluster) {
                    index.setRouting(String.valueOf(k));
                }
                bulk.add(index);
            }
        }

        Map<Integer, Integer> sortKey = new HashMap<>();
        List<Integer> personOrder = new ArrayList<>();
        for (int p = 1; p <= people; p++) {
            personOrder.add(p);
        }
        Collections.shuffle(personOrder, random);
        for (int p : personOrder) {
            int k = p <= keys ? p : RandomNumbers.randomIntBetween(random, 1, keys);
            List<Integer> personKeys = new ArrayList<>(List.of(k));
            if (cluster && k < keys && RandomNumbers.randomIntBetween(random, 1, 100) <= 20) {
                personKeys.add(RandomNumbers.randomIntBetween(random, k + 1, keys));
            }
            sortKey.put(p, k);
            IndexRequestBuilder index = client.prepareIndex("rprimary").setId(String.valueOf(p)).setSource(Map.of(
                    "id", p, "key", personKeys, "jobs", List.of(Map.of("title", "a"), Map.of("title", "b"))));
            if (!cluster) {
                index.setRouting(String.valueOf(k));
            }
            bulk.add(index);
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        client.execute(JoinCacheAction.INSTANCE, new JoinCacheNodesRequest(true, null, null)).actionGet();

        List<Integer> expected = new ArrayList<>(personOrder);
        expected.sort((a, b) -> {
            Long va = best.get(sortKey.get(a));
            Long vb = best.get(sortKey.get(b));
            if (va == null || vb == null) {
                if (va != null || vb != null) {
                    return va == null ? 1 : -1;
                }
            } else if (!va.equals(vb)) {
                return desc ? Long.compare(vb, va) : Long.compare(va, vb);
            }
            int c = Integer.compare(sortKey.get(a), sortKey.get(b));
            return c != 0 ? c : Integer.compare(a, b);
        });

        Map<String, Object> p = new HashMap<>();
        p.put("alias", "rs" + round);
        p.put("index_name", "rjoin");
        p.put("join_field", "key");
        p.put("primary_field", "key");
        if (cluster) {
            p.put("cluster_collect", true);
        }
        p.put("sort", List.of(Map.of("v", desc ? "desc" : "asc")));
        if (disableFiltering) {
            p.put(JoinClause.PARAM_DISABLE_PRIMARY_FILTERING, true);
        }
        Script sort = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);

        assertEquals(label + " search_after walk", expected, walk(client, label + " search_after", sort, pageSize,
                false, people));
        assertEquals(label + " from walk", expected, walk(client, label + " from", sort, pageSize, true, people));
    }

    private static List<Integer> walk(Client client, String label, Script sort, int pageSize, boolean useFrom,
            int total) {
        List<Integer> out = new ArrayList<>();
        Object[] after = null;
        for (int page = 0; page < 2 * total; page++) {
            // QUERY_THEN_FETCH explicitly: test clients may randomize the search type, and this
            // walk compares orders, not search types (DFS has its own test)
            SearchRequestBuilder b = client.prepareSearch("rprimary").setQuery(QueryBuilders.matchAllQuery())
                    .setSearchType(SearchType.QUERY_THEN_FETCH)
                    .setSize(pageSize).setTrackTotalHits(true)
                    .addSort(SortBuilders.scriptSort(sort, ScriptSortType.NUMBER).order(SortOrder.ASC))
                    .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC));
            if (useFrom) {
                b.setFrom(page * pageSize);
            } else if (after != null) {
                b.searchAfter(after);
            }
            SearchResponse r = b.get();
            try {
                assertEquals(label + ": no shard may fail " + java.util.Arrays.toString(r.getShardFailures()), 0,
                        r.getFailedShards());
                assertEquals(label + ": page " + page + " reports the full total", total,
                        r.getHits().getTotalHits().value);
                SearchHit[] hits = r.getHits().getHits();
                if (hits.length == 0) {
                    break;
                }
                for (SearchHit h : hits) {
                    out.add(((Number) h.getSourceAsMap().get("id")).intValue());
                }
                after = hits[hits.length - 1].getSortValues();
            } finally {
                r.decRef();
            }
        }
        return out;
    }
}
