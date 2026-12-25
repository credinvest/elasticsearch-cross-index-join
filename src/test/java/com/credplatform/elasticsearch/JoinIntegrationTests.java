package com.credplatform.elasticsearch;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.profile.ProfileResult;
import org.elasticsearch.search.profile.SearchProfileShardResult;
import org.elasticsearch.search.profile.query.QueryProfileShardResult;
import org.elasticsearch.search.sort.ScriptSortBuilder.ScriptSortType;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.action.collect.CollectFieldTermsAction;
import com.credplatform.elasticsearch.action.collect.CollectFieldTermsRequest;
import com.credplatform.elasticsearch.action.collect.CollectFieldTermsResponse;
import com.credplatform.elasticsearch.action.joincache.JoinCacheAction;
import com.credplatform.elasticsearch.action.joincache.JoinCacheNodeResponse;
import com.credplatform.elasticsearch.action.joincache.JoinCacheNodesRequest;
import com.credplatform.elasticsearch.action.joincache.JoinCacheNodesResponse;
import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.join.AbstractBaseJoinFactory;
import com.credplatform.elasticsearch.join.JoinClause;
import com.credplatform.elasticsearch.join.JoinFilterFactory;
import com.credplatform.elasticsearch.join.JoinQueryBuilder;
import com.credplatform.elasticsearch.join.JoinSortFactory;
import com.credplatform.elasticsearch.util.QueryUtil;

/**
 * In-JVM, single-node exercise of the whole join path: coordinator filter and sort
 * collects, the native query's execution shape, the script rewrite, the cache action, and —
 * because it is easy to break — a cluster sort whose primary query also carries a plain join
 * clause.
 *
 * <p>The fixture is deliberately UNALIGNED (company: 3 shards, person: 5). One node, so the coordinator is the data node and the pull-from-
 * coordinator transport path is not exercised here.
 */
public class JoinIntegrationTests extends ESSingleNodeTestCase {

    private static final int PEOPLE = 200;
    private static final int COMPANIES = 40;

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(CrossIndexJoinPlugin.class);
    }

    // ---- fixture rules (mirrored by the smoke script) ----
    private static int cur(int p) {
        return (p % COMPANIES) + 1;
    }

    private static int past(int p) {
        return ((p * 7) % COMPANIES) + 1;
    }

    private static long rev(int c) {
        return c * 1_000_000L;
    }

    private static boolean pub(int c) {
        return c % 4 == 0;
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder().put(super.nodeSettings())
                .put("logger.com.credplatform.elasticsearch", "DEBUG").build();
    }

    private void createFixture() {
        // the single node outlives a failed test; start from a clean slate every time
        client().admin().indices().prepareDelete("company", "person")
                .setIndicesOptions(IndicesOptions.lenientExpandOpen()).get();
        assertAcked(client().admin().indices().prepareCreate("company")
                .setSettings(Settings.builder().put("index.number_of_shards", 3).put("index.number_of_replicas", 0))
                .setMapping("""
                        {"properties":{"id":{"type":"long"},"name":{"type":"keyword"},
                                       "revenue":{"type":"long"},"isPublic":{"type":"boolean"}}}"""));
        assertAcked(client().admin().indices().prepareCreate("person")
                .setSettings(Settings.builder().put("index.number_of_shards", 5).put("index.number_of_replicas", 0))
                .setMapping("""
                        {"properties":{"id":{"type":"long"},"name":{"type":"keyword"},"companyId":{"type":"long"},
                          "jobs":{"type":"nested","properties":{"companyId":{"type":"long"},
                                  "isCurrent":{"type":"boolean"},"title":{"type":"keyword"}}}}}"""));

        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int c = 1; c <= COMPANIES; c++) {
            bulk.add(client().prepareIndex("company").setId(String.valueOf(c))
                    .setSource(Map.of("id", c, "name", String.format(Locale.ROOT, "co-%02d", c), "revenue", rev(c), "isPublic", pub(c))));
        }
        for (int p = 1; p <= PEOPLE; p++) {
            bulk.add(client().prepareIndex("person").setId(String.valueOf(p)).setSource(Map.of(
                    "id", p, "name", String.format(Locale.ROOT, "person-%03d", p), "companyId", cur(p),
                    "jobs", List.of(
                            Map.of("companyId", cur(p), "isCurrent", true, "title", "eng"),
                            Map.of("companyId", past(p), "isCurrent", false, "title", "intern")))));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        invalidateCache();
    }

    /**
     * Index {@code n} extra people carrying NO {@code companyId} at all — the shape a real
     * primary index always has (a person between jobs, an employer that never resolved). They
     * are the documents a join sort cannot order, and the ones both defects below turned on.
     */
    private void addPeopleWithNoJoinKey(int n) {
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 1; i <= n; i++) {
            int id = PEOPLE + i;
            bulk.add(client().prepareIndex("person").setId(String.valueOf(id))
                    .setSource(Map.of("id", id, "name", String.format(Locale.ROOT, "person-%03d", id))));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        invalidateCache();
    }

    private static Map<String, Object> joinParams(String alias, String index, String joinField, String primaryField,
            Map<String, Object> query, boolean clusterCollect) {
        Map<String, Object> p = new HashMap<>();
        p.put("alias", alias);
        p.put("index_name", index);
        p.put("join_field", joinField);
        p.put("primary_field", primaryField);
        if (query != null) {
            p.put("query", query);
        }
        if (clusterCollect) {
            p.put("cluster_collect", true);
        }
        return p;
    }

    private static Script sortScript(String alias, boolean clusterCollect) {
        Map<String, Object> p = joinParams(alias, "company", "id", "companyId", null, clusterCollect);
        p.put("sort", List.of(Map.of("revenue", "desc")));
        return new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);
    }

    private long count(QueryBuilder query) {
        SearchResponse r = client().prepareSearch("person").setQuery(query).setSize(0).setTrackTotalHits(true).get();
        try {
            return r.getHits().getTotalHits().value;
        } finally {
            r.decRef();
        }
    }

    private static List<Integer> companyIds(SearchResponse r) {
        List<Integer> ids = new ArrayList<>();
        for (SearchHit h : r.getHits().getHits()) {
            ids.add(((Number) h.getSourceAsMap().get("companyId")).intValue());
        }
        return ids;
    }

    private JoinCacheNodesResponse cache(boolean invalidate, String index) {
        return client().execute(JoinCacheAction.INSTANCE, new JoinCacheNodesRequest(invalidate, index, null)).actionGet();
    }

    private void invalidateCache() {
        cache(true, null);
    }

    // ------------------------------------------------------------------ tests

    public void testNativeJoinOnNestedFieldAcrossUnalignedShards() {
        createFixture();
        QueryBuilder anyJob = new NestedQueryBuilder("jobs", new JoinQueryBuilder(joinParams("co", "company", "id",
                "jobs.companyId", Map.of("range", Map.of("revenue", Map.of("gte", 25_000_000))), true)),
                ScoreMode.None);
        long expectedAny = 0;
        long expectedCurrent = 0;
        for (int p = 1; p <= PEOPLE; p++) {
            if (rev(cur(p)) >= 25_000_000 || rev(past(p)) >= 25_000_000) {
                expectedAny++;
            }
            if (rev(cur(p)) >= 25_000_000) {
                expectedCurrent++;
            }
        }
        assertEquals(expectedAny, count(anyJob));

        QueryBuilder currentJob = new NestedQueryBuilder("jobs", QueryBuilders.boolQuery()
                .filter(QueryBuilders.termQuery("jobs.isCurrent", true))
                .filter(new JoinQueryBuilder(joinParams("co", "company", "id", "jobs.companyId",
                        Map.of("range", Map.of("revenue", Map.of("gte", 25_000_000))), true))),
                ScoreMode.None);
        assertEquals(expectedCurrent, count(currentJob));
    }

    public void testScriptJoinIsRewrittenAndAnswersLikeTheNativeQuery() {
        createFixture();
        Map<String, Object> params = joinParams("co2", "company", "id", "companyId",
                Map.of("term", Map.of("isPublic", true)), true);
        QueryBuilder script = QueryBuilders.scriptQuery(
                new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinFilterFactory.NAME, params));
        QueryBuilder nativeQuery = new JoinQueryBuilder(params);
        long expected = 0;
        for (int p = 1; p <= PEOPLE; p++) {
            if (pub(cur(p))) {
                expected++;
            }
        }
        assertEquals(expected, count(script));
        assertEquals(expected, count(nativeQuery));

        Map<String, Object> exclude = new HashMap<>(params);
        exclude.put("operation", "exclude");
        assertEquals(PEOPLE - expected, count(new JoinQueryBuilder(exclude)));
    }

    public void testNativeQueryLeadsWithThePointsIndexWhenSelective() {
        createFixture();
        SearchResponse r = client().prepareSearch("person")
                .setQuery(new JoinQueryBuilder(joinParams("co6", "company", "id", "companyId",
                        Map.of("term", Map.of("isPublic", true)), true)))
                .setSize(0).setProfile(true).get();
        try {
            Set<String> names = new HashSet<>();
            for (SearchProfileShardResult shard : r.getProfileResults().values()) {
                for (QueryProfileShardResult q : shard.getQueryProfileResults()) {
                    for (ProfileResult pr : q.getQueryResults()) {
                        collectNames(pr, names);
                    }
                }
            }
            assertTrue("expected IndexOrDocValuesQuery in " + names, names.contains("IndexOrDocValuesQuery"));
            assertFalse("the script should have been rewritten away: " + names, names.contains("ScriptQuery"));
        } finally {
            r.decRef();
        }
    }

    private static void collectNames(ProfileResult pr, Set<String> names) {
        names.add(pr.getQueryName());
        if (pr.getProfiledChildren() != null) {
            for (ProfileResult c : pr.getProfiledChildren()) {
                collectNames(c, names);
            }
        }
    }

    /**
     * The cluster sort's step-2 primary-key filter resolves its keys from a preset of the
     * collect. Without that preset it must fail, not collect its index locally:
     * that set is every primary key, and the sorted page would silently stop being restricted.
     */
    public void testPresetOnlyJoinClauseUsesItsPresetAndFailsWithoutIt() throws Exception {
        createFixture();
        Map<String, Object> keys = new HashMap<>();
        keys.put(JoinClause.PARAM_ALIAS, "s1:primary_filter");
        keys.put(JoinClause.PARAM_INDEX_NAME, "person");
        keys.put(JoinClause.PARAM_JOIN_FIELD, "companyId");
        keys.put(JoinClause.PARAM_PRIMARY_FIELD, "id");
        keys.put(JoinClause.PARAM_REQUIRE_PRESET, true);
        Map<String, Object> params = new HashMap<>();
        params.put(JoinClause.PARAM_ALIAS, "s1");
        params.put(JoinClause.PARAM_INDEX_NAME, "company");
        params.put(JoinClause.PARAM_JOIN_FIELD, "id");
        params.put(JoinClause.PARAM_QUERY, QueryUtil.queryBuilderToMap(new JoinQueryBuilder(keys)));

        RoaringBitmap three = RoaringBitmap.bitmapOf(3, 17, 29);
        CollectFieldTermsResponse withPreset = client().execute(CollectFieldTermsAction.INSTANCE,
                new CollectFieldTermsRequest(params, Map.of("s1:primary_filter", BitmapCollected.toBytes(three))))
                .actionGet();
        assertEquals(0, withPreset.getFailedShards());
        assertEquals(three, withPreset.getCollected().toBitmap());

        CollectFieldTermsResponse without = client().execute(CollectFieldTermsAction.INSTANCE,
                new CollectFieldTermsRequest(params)).actionGet();
        assertEquals(without.getTotalShards(), without.getFailedShards());
        assertTrue(without.getShardFailures()[0].reason(), without.getShardFailures()[0].reason().contains("preset"));
    }

    /**
     * A cluster sort whose sorted collect fails on every shard fails the search. It used to
     * read an empty page and answer with unsorted, unpruned hits and no error, which is what a
     * missing step-2 preset (require_preset) would also have produced.
     */
    public void testClusterSortFailsWhenItsSortedCollectFailsOnEveryShard() {
        createFixture();
        Map<String, Object> p = joinParams("badsort", "company", "id", "companyId", null, true);
        p.put("sort", List.of(Map.of("noSuchField", "desc")));
        Script script = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);
        Exception e = expectThrows(Exception.class, () -> client().prepareSearch("person")
                .setQuery(QueryBuilders.matchAllQuery()).setSize(10)
                .addSort(SortBuilders.scriptSort(script, ScriptSortType.NUMBER).order(SortOrder.ASC)).get().decRef());
        String trace = ExceptionsHelper.stackTrace(e);
        assertTrue(trace, trace.contains("cluster sort [badsort] step 2 collected from 0 of 3 shards of [company]"));
    }

    public void testClusterSortOrdersByJoinedFieldRestoresTotalsAndPages() {
        createFixture();
        SearchRequestBuilder page1 = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(sortScript("cosort", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC));
        SearchResponse r1 = page1.get();
        Object[] after;
        try {
            assertEquals(List.of(40, 40, 40, 40, 40, 39, 39, 39, 39, 39), companyIds(r1));
            assertEquals("total hits restored after pruning the primary to the sorted page", PEOPLE,
                    r1.getHits().getTotalHits().value);
            after = r1.getHits().getAt(9).getSortValues();
        } finally {
            r1.decRef();
        }
        SearchResponse r2 = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(sortScript("cosort", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .searchAfter(after).get();
        try {
            assertEquals(List.of(38, 38, 38, 38, 38, 37, 37, 37, 37, 37), companyIds(r2));
        } finally {
            r2.decRef();
        }
    }

    public void testClusterSortShipsJoinedSourceWithThePage() {
        createFixture();
        Map<String, Object> p = joinParams("cosrc", "company", "id", "companyId", null, true);
        p.put("sort", List.of(Map.of("revenue", "desc")));
        p.put("_source", List.of("name", "revenue"));
        Script script = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);
        SearchResponse r = client().prepareSearch("person").setQuery(QueryBuilders.termQuery("id", 1)).setSize(2)
                .addSort(SortBuilders.scriptSort(script, ScriptSortType.NUMBER).order(SortOrder.ASC)).get();
        try {
            assertEquals(1, r.getHits().getHits().length);
            SearchHit hit = r.getHits().getAt(0);
            @SuppressWarnings("unchecked")
            Map<String, Object> joined = (Map<String, Object>) hit.getFields().get("cosrc").getValues().get(0);
            assertEquals(true, joined.get("_sorted"));
            assertEquals(2, ((Number) joined.get("_primary_id")).intValue());
            @SuppressWarnings("unchecked")
            Map<String, Object> source = (Map<String, Object>) joined.get("_source");
            assertNotNull("joined _source should ride along with the page", source);
            assertEquals("co-02", source.get("name"));
            assertEquals(2_000_000, ((Number) source.get("revenue")).longValue());
            assertFalse("_source filter must apply", source.containsKey("isPublic"));
        } finally {
            r.decRef();
        }
    }

    /**
     * The cluster-sort primary collect runs the primary's own query
     * on the primary's shards; when that query carries a PLAIN join clause and no cluster
     * filter, no preset arrives, and the shard still needs a QueryExecutionContext. A self-join (id -> id, same index) is shard-aligned by
     * construction, so it is a legal plain clause on unaligned fixtures.
     */
    public void testClusterSortWithAPlainJoinClauseInThePrimaryQuery() {
        createFixture();
        QueryBuilder plainSelfJoin = new JoinQueryBuilder(joinParams("self", "person", "id", "id",
                Map.of("range", Map.of("id", Map.of("lte", 100))), false));
        SearchResponse r = client().prepareSearch("person").setQuery(plainSelfJoin)
                .setSize(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(sortScript("cosort9", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC)).get();
        try {
            assertEquals(100, r.getHits().getTotalHits().value);
            assertEquals(List.of(40, 40, 39, 39, 38, 38, 37, 37, 36, 36), companyIds(r));
        } finally {
            r.decRef();
        }
    }

    /** A plain (shard-local) clause on its own, on the shard search path — the building block of the test above. */
    public void testPlainSelfJoinCountsOnTheShardSearchPath() {
        createFixture();
        QueryBuilder plainSelfJoin = new JoinQueryBuilder(joinParams("self", "person", "id", "id",
                Map.of("range", Map.of("id", Map.of("lte", 100))), false));
        assertEquals(100, count(plainSelfJoin));
        // and combined with an ordinary clause
        assertEquals(50, count(QueryBuilders.boolQuery().filter(plainSelfJoin)
                .filter(QueryBuilders.rangeQuery("id").lte(50))));
    }

    /** Two join sorts in one request — cluster or not — are rejected at the coordinator before anything runs. */
    public void testTwoJoinSortsAreRejectedUpFront() {
        createFixture();
        Exception e = expectThrows(Exception.class, () -> client().prepareSearch("person")
                .setQuery(QueryBuilders.matchAllQuery()).setSize(5)
                .addSort(SortBuilders.scriptSort(sortScript("first", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.scriptSort(sortScript("second", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .get());
        assertTrue(e.toString(), e.toString().contains("Multiple join sorts are not supported"));
    }

    /**
     * A join index whose primaries are not active (their node restarting, no
     * replicas) fails the search with the reason, rather than answering from an incomplete set
     * and caching it.
     */
    public void testJoinOnAnIndexWithInactivePrimariesFailsAndCachesNothing() {
        createFixture();
        client().admin().indices().prepareDelete("gap")
                .setIndicesOptions(IndicesOptions.lenientExpandOpen()).get();
        assertAcked(client().admin().indices().prepareCreate("gap")
                .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0)
                        .put("index.routing.allocation.require._name", "no-such-node"))
                .setMapping("""
                        {"properties":{"id":{"type":"long"}}}""")
                .setWaitForActiveShards(ActiveShardCount.NONE));
        QueryBuilder q = new JoinQueryBuilder(joinParams("gap1", "gap", "id", "companyId", null, true));

        Exception e = expectThrows(Exception.class, () -> count(q));
        String trace = ExceptionsHelper.stackTrace(e);
        assertTrue(trace, trace.contains("collected from 0 of 2 shards of [gap]"));
        assertTrue("the failure names the shard whose primary is down: " + trace, trace.contains("[gap][0]"));
        for (JoinCacheNodeResponse n : cache(false, "gap").getNodes()) {
            assertEquals("an incomplete set must not be cached", 0, n.getEntries().size());
        }

        // A cluster sort whose PRIMARY index has such shards fails at step 1, whose keys and
        // per-shard doc counts would otherwise order the page and restore total hits.
        Map<String, Object> p = joinParams("gapsort", "company", "id", "id", null, true);
        p.put("sort", List.of(Map.of("revenue", "desc")));
        Script script = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);
        Exception sortFailure = expectThrows(Exception.class, () -> client().prepareSearch("gap")
                .setQuery(QueryBuilders.matchAllQuery()).setSize(10)
                .addSort(SortBuilders.scriptSort(script, ScriptSortType.NUMBER).order(SortOrder.ASC)).get().decRef());
        String sortTrace = ExceptionsHelper.stackTrace(sortFailure);
        assertTrue(sortTrace, sortTrace.contains("cluster sort [gapsort] step 1 collected from 0 of 2 shards of [gap]"));
    }

    public void testCacheIsPopulatedHitAndInvalidated() {
        createFixture();
        QueryBuilder q = new JoinQueryBuilder(joinParams("co4", "company", "id", "companyId",
                Map.of("term", Map.of("isPublic", true)), true));
        long first = count(q);
        long second = count(q);
        assertEquals(first, second);

        JoinCacheNodesResponse listed = cache(false, null);
        int entries = 0;
        long hits = 0;
        for (JoinCacheNodeResponse n : listed.getNodes()) {
            entries += n.getEntries().size();
            hits += ((Number) n.getStats().get("hits")).longValue();
            for (Map<String, Object> e : n.getEntries()) {
                assertEquals("company", e.get("index"));
                assertEquals("id", e.get("join_field"));
            }
        }
        assertTrue("expected a cached set, entries=" + entries, entries >= 1);
        assertTrue("second identical query should hit the cache, hits=" + hits, hits >= 1);

        // an in-place write is invisible until invalidated -- the documented contract
        client().prepareUpdate("company", "4").setDoc(Map.of("isPublic", false))
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        assertEquals("stale until invalidated", first, count(q));
        JoinCacheNodesResponse invalidated = cache(true, "company");
        int removed = 0;
        for (JoinCacheNodeResponse n : invalidated.getNodes()) {
            removed += n.getInvalidated();
        }
        assertTrue(removed >= 1);
        long fresh = count(q);
        assertTrue("company 4 no longer public -> fewer people, got " + fresh + " vs " + first, fresh < first);

        JoinCacheNodesResponse afterwards = cache(false, "company");
        for (JoinCacheNodeResponse n : afterwards.getNodes()) {
            // only the one entry the fresh count just re-collected may be present
            assertTrue(n.getEntries().size() <= 1);
        }
    }

    /**
     * A primary document with no join key must not blow the search up. The string half of the
     * expanded join sort used to return {@code null} for it, and Elasticsearch feeds string sort
     * values straight into Lucene's BytesRef comparator: every shard failed with
     * "Cannot invoke CharSequence.length() because text is null". It only stayed hidden because
     * the page-prune usually deleted those documents before the sort ran — here the primary has
     * no join keys at all, so the sorted page comes back empty, the prune is skipped, and the
     * script sees them.
     */
    public void testClusterSortDoesNotFailOnPrimariesWithNoJoinKey() {
        createFixture();
        addPeopleWithNoJoinKey(5);

        SearchResponse r = client().prepareSearch("person")
                .setQuery(QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("companyId")))
                .setSize(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(sortScript("cosort", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            assertEquals("no shard may fail on an unorderable document", 0, r.getFailedShards());
            assertEquals(5, r.getHits().getTotalHits().value);
            assertEquals(5, r.getHits().getHits().length);
        } finally {
            r.decRef();
        }
    }

    /**
     * {@code disable_primary_filtering} used to be read only on the shard-aligned path, so under
     * {@code cluster_collect} the coordinator pruned the primary to the sorted page regardless —
     * dropping every document with no join key from the hits AND from the total. A caller that
     * wants those kept last, the way a {@code missing: "_last"} field sort keeps them, opts out.
     */
    public void testClusterSortKeepsUnjoinablePrimariesWhenFilteringIsDisabled() {
        createFixture();
        addPeopleWithNoJoinKey(5);

        Map<String, Object> p = joinParams("cokeep", "company", "id", "companyId", null, true);
        p.put("sort", List.of(Map.of("revenue", "desc")));
        p.put(JoinClause.PARAM_DISABLE_PRIMARY_FILTERING, true);
        Script keep = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);

        SearchResponse r = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(keep, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            assertEquals("every matched person is still counted", PEOPLE + 5, r.getHits().getTotalHits().value);
            assertEquals("the ordered page is unchanged", List.of(40, 40, 40, 40, 40, 39, 39, 39, 39, 39),
                    companyIds(r));
        } finally {
            r.decRef();
        }

        // ... and the unorderable ones sort LAST, not first: NaN from the numeric half of the
        // sort compares greater than every real value under the ASC the plugin always uses.
        SearchResponse tail = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(5).setFrom(PEOPLE).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(keep, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            List<Integer> ids = new ArrayList<>();
            for (SearchHit h : tail.getHits().getHits()) {
                ids.add(((Number) h.getSourceAsMap().get("id")).intValue());
            }
            assertEquals(List.of(201, 202, 203, 204, 205), ids);
        } finally {
            tail.decRef();
        }
    }

    /**
     * {@code from}/{@code size} paging. The sort page is sized {@code sort_max_items = offset +
     * page size}, but the offset was only ever recovered from a {@code search_after} cursor, so
     * with {@code from} it stayed 0: only the top {@code size} join-index rows were collected and
     * every page after the first came back empty. Same slice as the {@code search_after} walk in
     * {@link #testClusterSortOrdersByJoinedFieldRestoresTotalsAndPages}.
     */
    public void testClusterSortPagesWithAFromOffset() {
        createFixture();
        SearchResponse r2 = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setFrom(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(sortScript("cosort", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            assertEquals(PEOPLE, r2.getHits().getTotalHits().value);
            assertEquals(List.of(38, 38, 38, 38, 38, 37, 37, 37, 37, 37), companyIds(r2));
        } finally {
            r2.decRef();
        }

        SearchResponse deep = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(5).setFrom(100).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(sortScript("cosort", true), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            assertEquals("a deep offset must still return its slice", 5, deep.getHits().getHits().length);
            assertEquals(List.of(20, 20, 20, 20, 20), companyIds(deep));
        } finally {
            deep.decRef();
        }
    }

    /**
     * The `sort_max_items_limit` cap is the safety valve against a runaway deep-page collect.
     * It was computed from a `sortMaxItems` read BEFORE the offset was known, so it was always
     * just the page size and never tripped however deep the page — and `_can_search_after`
     * promised a next page that the coordinator would then refuse. Unreachable through `from`
     * until `from` paging started working at all, which is why it is fixed alongside it.
     */
    public void testSortMaxItemsLimitTripsOnADeepFromOffset() {
        createFixture();
        Map<String, Object> p = joinParams("colimit", "company", "id", "companyId", null, true);
        p.put("sort", List.of(Map.of("revenue", "desc")));
        p.put("sort_max_items_limit", 50);
        Script capped = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);

        SearchRequestBuilder tooDeep = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setFrom(100)
                .addSort(SortBuilders.scriptSort(capped, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC));
        Exception e = expectThrows(Exception.class, tooDeep::get);
        assertTrue("expected the sort_max_items_limit guard, got: " + e,
                e.toString().contains("sort max items limit"));

        // ... and a page that fits still runs.
        SearchResponse ok = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setFrom(30)
                .addSort(SortBuilders.scriptSort(capped, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            assertEquals(10, ok.getHits().getHits().length);
        } finally {
            ok.decRef();
        }
    }

    // ------------------------------------------------------------------ ties

    /** Revenue in three buckets only, so ~13 companies tie on every value. */
    private static long tiedRev(int c) {
        return (c % 3) * 1_000_000L;
    }

    private void createTiedFixture() {
        createFixture();
        // Rewrite the companies in a shuffled order: an update re-adds the document, so Lucene
        // doc order stops matching id order. Each shard's top N breaks value ties by doc id, so
        // with doc order == id order a missing tiebreak would pick the lowest tied ids by luck.
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < COMPANIES; i++) {
            int c = ((i * 17) % COMPANIES) + 1;
            bulk.add(client().prepareUpdate("company", String.valueOf(c)).setDoc(Map.of("revenue", tiedRev(c))));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        invalidateCache();
    }

    private static List<Integer> ids(SearchResponse r) {
        List<Integer> ids = new ArrayList<>();
        for (SearchHit h : r.getHits().getHits()) {
            ids.add(((Number) h.getSourceAsMap().get("id")).intValue());
        }
        return ids;
    }

    /**
     * Walks every page of {@code sort} + {@code id asc} over all people, with {@code search_after}
     * or with {@code from}, and returns the concatenated person ids.
     */
    private List<Integer> walk(Script sort, int pageSize, boolean useFrom) {
        List<Integer> out = new ArrayList<>();
        Object[] after = null;
        for (int page = 0; page < 2 * PEOPLE; page++) {
            SearchRequestBuilder b = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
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
                assertEquals("no shard may fail", 0, r.getFailedShards());
                assertEquals("every page reports the full total", PEOPLE, r.getHits().getTotalHits().value);
                SearchHit[] hits = r.getHits().getHits();
                if (hits.length == 0) {
                    break;
                }
                out.addAll(ids(r));
                after = hits[hits.length - 1].getSortValues();
            } finally {
                r.decRef();
            }
        }
        return out;
    }

    /** People in the order a tied join sort must produce: joined value, then join key, then person id. */
    private static List<Integer> expectedOrder(java.util.function.ToLongFunction<Integer> value, boolean desc,
            java.util.function.ToIntFunction<Integer> key) {
        List<Integer> people = new ArrayList<>();
        for (int p = 1; p <= PEOPLE; p++) {
            people.add(p);
        }
        java.util.Comparator<Integer> byValue = java.util.Comparator.comparingLong(value);
        people.sort((desc ? byValue.reversed() : byValue).thenComparingInt(key).thenComparingInt(p -> p));
        return people;
    }

    /**
     * The walk visits every person exactly once, never steps backwards on the joined value, and
     * — checked last, because it pins the tiebreak — matches the brute-force order exactly.
     */
    private static void assertWalk(String label, List<Integer> expected, List<Integer> actual,
            java.util.function.ToLongFunction<Integer> value, boolean desc) {
        assertEquals(label + ": rows returned", expected.size(), actual.size());
        assertEquals(label + ": every person exactly once", new HashSet<>(expected), new HashSet<>(actual));
        for (int i = 1; i < actual.size(); i++) {
            long prev = value.applyAsLong(actual.get(i - 1));
            long curr = value.applyAsLong(actual.get(i));
            assertTrue(label + ": joined value out of order at row " + i + " in " + actual,
                    desc ? prev >= curr : prev <= curr);
        }
        assertEquals(label + ": exact order", expected, actual);
    }

    private static Script tiedCompanySort(String alias) {
        Map<String, Object> p = joinParams(alias, "company", "id", "companyId", null, true);
        p.put("sort", List.of(Map.of("revenue", "desc")));
        return new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);
    }

    /**
     * A cluster sort whose joined value ties across many join keys. The coordinator used to take
     * the top N join-index rows by value alone, so the page held an arbitrary subset of the tied
     * keys and the primary's tiebreaker never saw the rest: {@code search_after} pages shrank and
     * ended early, {@code from} pages repeated and skipped people.
     * Ties are now broken by the join key, so the walk is the brute-force order.
     */
    public void testClusterSortPagesCompletelyThroughTiedValues() {
        createTiedFixture();
        java.util.function.ToLongFunction<Integer> value = p -> tiedRev(cur(p));
        List<Integer> expected = expectedOrder(value, true, JoinIntegrationTests::cur);
        List<Integer> bySearchAfter = walk(tiedCompanySort("cotie"), 7, false);
        List<Integer> byFrom = walk(tiedCompanySort("cotie"), 7, true);
        assertWalk("from walk", expected, byFrom, value, true);
        assertWalk("search_after walk", expected, bySearchAfter, value, true);
    }

    /** Same defect on the shard-aligned path, which a self-join on person expresses. */
    public void testAlignedSortPagesCompletelyThroughTiedValues() {
        createFixture();
        Map<String, Object> p = joinParams("selftie", "person", "id", "id", null, false);
        p.put("sort", List.of(Map.of("companyId", "desc")));
        Script aligned = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);

        java.util.function.ToLongFunction<Integer> value = q -> cur(q);
        List<Integer> expected = expectedOrder(value, true, q -> q);
        List<Integer> bySearchAfter = walk(aligned, 7, false);
        List<Integer> byFrom = walk(aligned, 7, true);
        assertWalk("from walk", expected, byFrom, value, true);
        assertWalk("search_after walk", expected, bySearchAfter, value, true);
    }

    /**
     * A {@code search_after} cursor from before the join-key tiebreak carries one sort value
     * fewer. It must still page — not fail on a length mismatch — and must not step backwards
     * past its own tie group.
     */
    public void testLegacyCursorWithoutTheTiebreakStillPages() {
        createTiedFixture();
        SearchResponse r1 = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(7).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(tiedCompanySort("colegacy"), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC)).get();
        Object[] legacy;
        long cursorValue;
        try {
            Object[] current = r1.getHits().getAt(6).getSortValues();
            assertEquals("joined value, join-key tiebreak, id", 3, current.length);
            legacy = new Object[] { current[0], current[2] }; // drop the tiebreak, as a .032 cursor had
            cursorValue = tiedRev(cur(((Number) r1.getHits().getAt(6).getSourceAsMap().get("id")).intValue()));
        } finally {
            r1.decRef();
        }
        SearchResponse r2 = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(7).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(tiedCompanySort("colegacy"), ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .searchAfter(legacy).get();
        try {
            assertEquals(0, r2.getFailedShards());
            assertEquals(7, r2.getHits().getHits().length);
            for (int id : ids(r2)) {
                assertTrue("legacy page stepped past its tie group: " + id, tiedRev(cur(id)) <= cursorValue);
            }
        } finally {
            r2.decRef();
        }
    }

    /**
     * One key owns thousands of join-index rows that all sort ahead of every other key. The page
     * still needs the other keys, so the sorted collect must read far past that key's rows —
     * in a handful of geometrically growing batches, not thousands of small ones.
     */
    public void testSortedCollectReachesKeysBehindManyRowsOfOneKey() {
        client().admin().indices().prepareDelete("hprimary", "hjoin")
                .setIndicesOptions(IndicesOptions.lenientExpandOpen()).get();
        assertAcked(client().admin().indices().prepareCreate("hjoin")
                .setSettings(Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0))
                .setMapping("""
                        {"properties":{"key":{"type":"long"},"v":{"type":"long"}}}"""));
        assertAcked(client().admin().indices().prepareCreate("hprimary")
                .setSettings(Settings.builder().put("index.number_of_shards", 3).put("index.number_of_replicas", 0))
                .setMapping("""
                        {"properties":{"id":{"type":"long"},"key":{"type":"long"}}}"""));
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int r = 1; r <= 5000; r++) { // key 1: 5000 rows, all better than anyone else's
            bulk.add(client().prepareIndex("hjoin").setId("h" + r).setSource(Map.of("key", 1, "v", 0)));
        }
        for (int k = 2; k <= 30; k++) {
            bulk.add(client().prepareIndex("hjoin").setId("k" + k).setSource(Map.of("key", k, "v", k)));
        }
        for (int p = 1; p <= 30; p++) {
            bulk.add(client().prepareIndex("hprimary").setId(String.valueOf(p)).setSource(Map.of("id", p, "key", p)));
        }
        BulkResponse response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        invalidateCache();

        Map<String, Object> p = joinParams("heavy", "hjoin", "key", "key", null, true);
        p.put("sort", List.of(Map.of("v", "asc")));
        Script sort = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);
        SearchResponse r = client().prepareSearch("hprimary").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(sort, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC)).get();
        try {
            assertEquals(0, r.getFailedShards());
            assertEquals(30, r.getHits().getTotalHits().value);
            assertEquals(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), ids(r));
        } finally {
            r.decRef();
        }
    }

    /** Randomized rounds against a brute-force sort; see {@link JoinSortBruteForce} for what is varied. */
    public void testRandomizedJoinSortWalksMatchBruteForce() {
        for (int round = 0; round < 6; round++) {
            JoinSortBruteForce.round(client(), random(), round);
        }
    }

    /**
     * Both fixes live in code the shard-aligned path shares, but every other join-sort test
     * here runs under `cluster_collect` — this fixture is deliberately unaligned (3 vs 5
     * shards), so a cross-index aligned sort is not expressible on it. A SELF-join is: same
     * index, same shards, aligned by construction.
     *
     * <p>What is asserted is exactly what the `from` fix governs: page 2 comes back full and
     * shares no document with page 1. NOT the exact ordering — the aligned path collects a
     * per-shard top-N and its page 1 is already approximate on this fixture at {@code from=0},
     * where none of this PR's code runs. That is pre-existing and out of scope here.
     */
    public void testAlignedJoinSortAlsoPagesWithAFromOffset() {
        createFixture();
        Map<String, Object> p = joinParams("selfsort", "person", "id", "id", null, false);
        p.put("sort", List.of(Map.of("companyId", "desc")));
        Script aligned = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME, p);

        Set<Integer> firstPage = new HashSet<>();
        SearchResponse r1 = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(aligned, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            assertEquals(0, r1.getFailedShards());
            assertEquals(10, r1.getHits().getHits().length);
            for (SearchHit h : r1.getHits().getHits()) {
                firstPage.add(((Number) h.getSourceAsMap().get("id")).intValue());
            }
        } finally {
            r1.decRef();
        }

        SearchResponse r2 = client().prepareSearch("person").setQuery(QueryBuilders.matchAllQuery())
                .setSize(10).setFrom(10).setTrackTotalHits(true)
                .addSort(SortBuilders.scriptSort(aligned, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC))
                .get();
        try {
            assertEquals("page 2 of an aligned join sort must not be empty", 10, r2.getHits().getHits().length);
            for (SearchHit h : r2.getHits().getHits()) {
                int id = ((Number) h.getSourceAsMap().get("id")).intValue();
                assertFalse("page 2 repeated person " + id + " from page 1", firstPage.contains(id));
            }
        } finally {
            r2.decRef();
        }
    }

    /**
     * A client that sets {@code search_type=dfs_query_then_fetch} on a join search
     * used to fail every shard with "QueryExecutionContext is not set". The DFS search's query
     * phase arrives as a {@code QuerySearchRequest}, which the shard interceptor never gave an
     * execution context. A join filter, a cluster join sort and an aligned join sort must each
     * answer exactly as they do under the default search type.
     */
    public void testJoinSearchesAnswerTheSameUnderDfsQueryThenFetch() {
        createFixture();
        QueryBuilder filter = new JoinQueryBuilder(joinParams("codfs", "company", "id", "companyId",
                Map.of("term", Map.of("isPublic", true)), true));
        Map<String, Object> selfSortParams = joinParams("selfdfs", "person", "id", "id", null, false);
        selfSortParams.put("sort", List.of(Map.of("companyId", "desc")));
        Script alignedSort = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME,
                selfSortParams);

        Map<SearchType, List<Integer>> alignedPages = new HashMap<>();
        for (SearchType type : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            SearchResponse filtered = client().prepareSearch("person").setSearchType(type).setQuery(filter)
                    .setSize(0).setTrackTotalHits(true).get();
            try {
                assertEquals(type + ": failed shards", 0, filtered.getFailedShards());
                assertEquals(type + ": join filter count", PEOPLE / 4, filtered.getHits().getTotalHits().value);
            } finally {
                filtered.decRef();
            }

            SearchResponse clusterSorted = client().prepareSearch("person").setSearchType(type)
                    .setQuery(QueryBuilders.matchAllQuery()).setSize(10).setTrackTotalHits(true)
                    .addSort(SortBuilders.scriptSort(sortScript("cosortdfs", true), ScriptSortType.NUMBER)
                            .order(SortOrder.ASC))
                    .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC)).get();
            try {
                assertEquals(type + ": failed shards", 0, clusterSorted.getFailedShards());
                assertEquals(type + ": cluster sort order", List.of(40, 40, 40, 40, 40, 39, 39, 39, 39, 39),
                        companyIds(clusterSorted));
                assertEquals(type + ": cluster sort total", PEOPLE, clusterSorted.getHits().getTotalHits().value);
            } finally {
                clusterSorted.decRef();
            }

            SearchResponse alignedSorted = client().prepareSearch("person").setSearchType(type)
                    .setQuery(QueryBuilders.matchAllQuery()).setSize(10).setTrackTotalHits(true)
                    .addSort(SortBuilders.scriptSort(alignedSort, ScriptSortType.NUMBER).order(SortOrder.ASC))
                    .addSort(SortBuilders.fieldSort("id").order(SortOrder.ASC)).get();
            try {
                assertEquals(type + ": failed shards", 0, alignedSorted.getFailedShards());
                assertEquals(type + ": aligned sort page size", 10, alignedSorted.getHits().getHits().length);
                alignedPages.put(type, ids(alignedSorted));
            } finally {
                alignedSorted.decRef();
            }
        }
        assertEquals("aligned sort page under DFS", alignedPages.get(SearchType.QUERY_THEN_FETCH),
                alignedPages.get(SearchType.DFS_QUERY_THEN_FETCH));
    }

    /**
     * Join keys are 32-bit. A larger one must fail the search: cut down to 32 bits, the company
     * indexed here would become company 1 and return the wrong people.
     */
    public void testJoinKeysOver32BitsAreRefused() {
        createFixture();
        long wrapsToOne = (1L << 32) + 1;
        client().prepareIndex("company").setId("big").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .setSource(Map.of("id", wrapsToOne, "name", "co-big", "revenue", 1L, "isPublic", true)).get();
        client().prepareIndex("person").setId("big").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .setSource(Map.of("id", 9_999, "name", "person-big", "companyId", wrapsToOne)).get();

        for (boolean clusterCollect : new boolean[] { true, false }) {
            Map<String, Object> params = new HashMap<>(Map.of("alias", "big" + clusterCollect, "index_name", "company",
                    "join_field", "id", "primary_field", "companyId", "cluster_collect", clusterCollect,
                    "query", Map.of("term", Map.of("name", "co-big"))));
            assertRefusesBigKey(client().prepareSearch("person").setQuery(new JoinQueryBuilder(params)));
        }
        assertRefusesBigKey(client().prepareSearch("person").setQuery(QueryBuilders.termQuery("name", "person-big"))
                .addSort(SortBuilders.scriptSort(sortScript("bigsort", true), ScriptSortType.NUMBER)
                        .order(SortOrder.ASC)));
    }

    private static void assertRefusesBigKey(SearchRequestBuilder search) {
        Exception e = expectThrows(Exception.class, () -> {
            SearchResponse r = search.setAllowPartialSearchResults(false).get();
            r.decRef();
        });
        assertTrue(ExceptionsHelper.stackTrace(e), ExceptionsHelper.stackTrace(e).contains("does not fit in 32 bits"));
    }
}
