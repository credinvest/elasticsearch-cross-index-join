package com.credplatform.elasticsearch.join;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.elasticsearch.search.sort.ScriptSortBuilder.ScriptSortType;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESTestCase;

public class JoinSortTiebreakTests extends ESTestCase {

    private static SearchSourceBuilder source(Map<String, Object> params) {
        Script script = new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG, JoinSortFactory.NAME,
                params);
        return new SearchSourceBuilder()
                .sort(SortBuilders.scriptSort(script, ScriptSortType.NUMBER).order(SortOrder.ASC))
                .sort(SortBuilders.fieldSort("id").order(SortOrder.ASC));
    }

    private static Map<String, Object> params(String joinField, List<Map<String, Object>> sort) {
        Map<String, Object> p = new HashMap<>();
        p.put("alias", "s");
        p.put("index_name", "company");
        if (joinField != null) {
            p.put("join_field", joinField);
        }
        p.put("sort", sort);
        return p;
    }

    private static Map<String, Object> joinSortParams(SearchSourceBuilder source) {
        return ((ScriptSortBuilder) source.sorts().get(0)).script().getParams();
    }

    public void testAppendsTheJoinKeyAscendingAndMarksIt() {
        SearchSourceBuilder source = source(params("id", List.of(Map.of("score", "desc"))));
        JoinSortTiebreak.apply(source);
        Map<String, Object> p = joinSortParams(source);
        assertEquals(List.of(Map.of("score", "desc"), Map.of("id", "asc")), p.get("sort"));
        assertTrue(JoinSortTiebreak.wasAdded(p));
        assertEquals("the other sorts are untouched", 2, source.sorts().size());
        assertEquals(SortOrder.ASC, source.sorts().get(0).order());
    }

    public void testDefaultJoinFieldIsId() {
        SearchSourceBuilder source = source(params(null, List.of(Map.of("revenue", "desc"))));
        JoinSortTiebreak.apply(source);
        assertEquals(Map.of("id", "asc"), ((List<?>) joinSortParams(source).get("sort")).get(1));
    }

    public void testIsIdempotent() {
        SearchSourceBuilder source = source(params("id", List.of(Map.of("revenue", "desc"))));
        JoinSortTiebreak.apply(source);
        JoinSortTiebreak.apply(source);
        assertEquals(2, ((List<?>) joinSortParams(source).get("sort")).size());
    }

    public void testLeavesASortThatAlreadyEndsOnTheJoinKey() {
        SearchSourceBuilder source = source(params("id", List.of(Map.of("revenue", "desc"), Map.of("id", "desc"))));
        JoinSortTiebreak.apply(source);
        Map<String, Object> p = joinSortParams(source);
        assertEquals(2, ((List<?>) p.get("sort")).size());
        assertFalse(JoinSortTiebreak.wasAdded(p));
    }

    public void testAForgedMarkerDoesNotSkipTheTiebreak() {
        Map<String, Object> p = params("id", List.of(Map.of("revenue", "desc")));
        p.put(JoinSortTiebreak.PARAM_ADDED, true); // copied from an earlier request's params
        SearchSourceBuilder source = source(p);
        JoinSortTiebreak.apply(source);
        Map<String, Object> out = joinSortParams(source);
        assertEquals(List.of(Map.of("revenue", "desc"), Map.of("id", "asc")), out.get("sort"));
        assertTrue(JoinSortTiebreak.wasAdded(out));
    }

    public void testAMarkerOnACallerSuppliedKeySortIsDropped() {
        Map<String, Object> p = params("id", List.of(Map.of("revenue", "desc"), Map.of("id", "desc")));
        p.put(JoinSortTiebreak.PARAM_ADDED, true);
        SearchSourceBuilder source = source(p);
        JoinSortTiebreak.apply(source);
        Map<String, Object> out = joinSortParams(source);
        assertEquals(2, ((List<?>) out.get("sort")).size());
        assertFalse("no cursor slot is synthetic, so padding must not apply", JoinSortTiebreak.wasAdded(out));
    }

    public void testOptOut() {
        Map<String, Object> p = params("id", List.of(Map.of("revenue", "desc")));
        p.put(JoinSortTiebreak.PARAM_TIEBREAK, false);
        SearchSourceBuilder source = source(p);
        JoinSortTiebreak.apply(source);
        assertEquals(1, ((List<?>) joinSortParams(source).get("sort")).size());
    }

    public void testSourceWithoutSortsIsANoOp() {
        SearchSourceBuilder source = new SearchSourceBuilder();
        JoinSortTiebreak.apply(source);
        assertNull(source.sorts());
    }
}
