package com.credplatform.elasticsearch;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.sort.ScriptSortBuilder.ScriptSortType;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.test.ESTestCase;

import com.credplatform.elasticsearch.join.AbstractBaseJoinFactory;
import com.credplatform.elasticsearch.join.JoinSortFactory;
import com.credplatform.elasticsearch.join.JoinSortTiebreak;

/** The slot arithmetic of {@link SearchInterceptor#padLegacyCursor}. */
public class SearchInterceptorLegacyCursorTests extends ESTestCase {

    private static SortBuilder<?> joinSort(List<Map<String, Object>> sort, boolean tiebreakAdded) {
        Map<String, Object> p = new HashMap<>(Map.of("alias", "s", "index_name", "company", "sort", sort));
        if (tiebreakAdded) {
            p.put(JoinSortTiebreak.PARAM_ADDED, true);
        }
        return SortBuilders.scriptSort(new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG,
                JoinSortFactory.NAME, p), ScriptSortType.NUMBER);
    }

    public void testPadsTheTiebreakSlotAfterSeveralUserSortFieldsAndBeforeRegularSorts() {
        List<SortBuilder<?>> sorts = List.of(
                joinSort(List.of(Map.of("revenue", "desc"), Map.of("name", "asc"), Map.of("id", "asc")), true),
                SortBuilders.fieldSort("id"), SortBuilders.fieldSort("name"));
        Object[] legacy = { "L:9:3:10", "S:acme:3:10", 7L, "p" };
        assertArrayEquals(new Object[] { "L:9:3:10", "S:acme:3:10", "", 7L, "p" },
                SearchInterceptor.padLegacyCursor(legacy, sorts));
    }

    public void testPadsACursorInTheMissingValueGroup() {
        List<SortBuilder<?>> sorts = List.of(joinSort(List.of(Map.of("v", "desc"), Map.of("key", "asc")), true),
                SortBuilders.fieldSort("id"));
        Object[] legacy = { "-:40:200", 12L };
        assertArrayEquals(new Object[] { "-:40:200", "", 12L }, SearchInterceptor.padLegacyCursor(legacy, sorts));
    }

    public void testLeavesAFullLengthCursorUnchanged() {
        List<SortBuilder<?>> sorts = List.of(joinSort(List.of(Map.of("v", "desc"), Map.of("key", "asc")), true),
                SortBuilders.fieldSort("id"));
        Object[] current = { "L:9:3:10", "L:5:3:10", 7L };
        assertSame(current, SearchInterceptor.padLegacyCursor(current, sorts));
    }

    public void testLeavesAWrongLengthCursorForElasticsearchToReject() {
        List<SortBuilder<?>> sorts = List.of(joinSort(List.of(Map.of("v", "desc"), Map.of("key", "asc")), true),
                SortBuilders.fieldSort("id"));
        Object[] tooShort = { 7L };
        assertSame(tooShort, SearchInterceptor.padLegacyCursor(tooShort, sorts));
    }

    public void testNoTiebreakNoPadding() {
        List<SortBuilder<?>> sorts = List.of(joinSort(List.of(Map.of("v", "desc")), false),
                SortBuilders.fieldSort("id"));
        Object[] cursor = { "L:9:3:10" };
        assertSame(cursor, SearchInterceptor.padLegacyCursor(cursor, sorts));
    }
}
