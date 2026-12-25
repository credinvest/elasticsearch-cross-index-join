package com.credplatform.elasticsearch.join;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.ScriptSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;

import com.credplatform.elasticsearch.util.QueryUtil;

/**
 * Makes every join sort a strict total order over join keys by appending
 * {@code {<join_field>: "asc"}} to its {@code sort} parameter.
 *
 * <p>A join sort picks the top {@code sort_max_items} join-index rows and orders the primary by
 * their values. When that value ties across join keys, "the top N" is ambiguous: each shard of
 * the join index breaks the tie by Lucene doc id, so the page would hold an arbitrary subset of
 * the tied keys, a different one for every page size: {@code search_after} pages would shrink
 * and end early, and {@code from} pages would repeat and skip rows.
 *
 * <p>With the join key as the last sort, the top N keys are the same prefix for every N, the
 * coordinator's merge (which already breaks ties by key) agrees with the shards, and the
 * primary gets one more encoded string sort for it from {@code expandJoinSortFields} — so the
 * primary order is: joined value, then join key, then the request's remaining sorts.
 *
 * <p>Applied once, at the coordinator, before anything reads the script: the shard requests,
 * the coordinator collects and the cursor handling all see the same {@code sort}. A request can
 * opt out with {@code "tiebreak_by_join_key": false}.
 */
public final class JoinSortTiebreak {

    /** Request parameter: {@code false} keeps the sort exactly as given. */
    public static final String PARAM_TIEBREAK = "tiebreak_by_join_key";

    /** Set on a script whose {@code sort} got the tiebreak appended here. */
    public static final String PARAM_ADDED = "_join_key_tiebreak";

    private JoinSortTiebreak() {
    }

    /** Whether this script's last {@code sort} entry was appended by {@link #apply}. */
    public static boolean wasAdded(Map<String, Object> params) {
        return Boolean.TRUE.equals(params.get(PARAM_ADDED));
    }

    @SuppressWarnings("unchecked")
    public static void apply(SearchSourceBuilder source) {
        if (source == null || source.sorts() == null || source.sorts().isEmpty()) {
            return;
        }
        List<SortBuilder<?>> sorts = new ArrayList<>(source.sorts());
        boolean changed = false;
        for (int i = 0; i < sorts.size(); i++) {
            if (!QueryUtil.isScriptSort(sorts.get(i))) {
                continue;
            }
            ScriptSortBuilder sort = (ScriptSortBuilder) sorts.get(i);
            Map<String, Object> params = sort.script().getParams();
            if (Boolean.FALSE.equals(params.get(PARAM_TIEBREAK)) || !(params.get("sort") instanceof List)) {
                continue;
            }
            List<Map<String, Object>> requested = (List<Map<String, Object>>) params.get("sort");
            if (requested.isEmpty()) {
                continue; // JoinSortFactory rejects it with the proper message
            }
            String joinField = params.get(JoinClause.PARAM_JOIN_FIELD) != null
                    ? params.get(JoinClause.PARAM_JOIN_FIELD).toString()
                    : CollectIndexContext.DEFAULT_JOIN_FIELD;
            Map<String, Object> last = requested.get(requested.size() - 1);
            boolean endsOnKey = last != null && last.containsKey(joinField);
            if (endsOnKey) {
                // already a total order over join keys — appended here before (the marker is
                // set), or by the caller (then no cursor slot is synthetic: drop a stray marker)
                if (wasAdded(params) && !Map.of(joinField, "asc").equals(last)) {
                    sorts.set(i, QueryUtil.enrichScriptSortBuilder(sort, m -> {
                        m.remove(PARAM_ADDED);
                        return m;
                    }));
                    changed = true;
                }
                continue;
            }
            // The marker is ours: one arriving on a sort that does not end on the key came from
            // the client (copied params) and would make padLegacyCursor pad the wrong slot.
            List<Map<String, Object>> withTiebreak = new ArrayList<>(requested);
            withTiebreak.add(Map.of(joinField, "asc"));
            sorts.set(i, QueryUtil.enrichScriptSortBuilder(sort, m -> {
                m.put("sort", withTiebreak);
                m.put(PARAM_ADDED, true);
                return m;
            }));
            changed = true;
        }
        if (changed) {
            source.sort(sorts);
        }
    }
}
