package com.credplatform.elasticsearch.util;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.ScriptQueryBuilder;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.test.ESTestCase;

import com.credplatform.elasticsearch.join.AbstractBaseJoinFactory;
import com.credplatform.elasticsearch.join.JoinClause;
import com.credplatform.elasticsearch.join.JoinFilterFactory;
import com.credplatform.elasticsearch.join.JoinQueryBuilder;

public class QueryUtilRewriteTests extends ESTestCase {

    private static Map<String, Object> params(String alias) {
        Map<String, Object> p = new HashMap<>();
        p.put("alias", alias);
        p.put("index_name", "companies");
        p.put("join_field", "id");
        p.put("primary_field", "jobs.companyId");
        p.put("cluster_collect", true);
        p.put("query", Map.of("range", Map.of("revenue", Map.of("gte", 10_000_000))));
        return p;
    }

    private static ScriptQueryBuilder joinScript(String alias) {
        return QueryBuilders.scriptQuery(new Script(ScriptType.INLINE, AbstractBaseJoinFactory.SCRIPT_LANG,
                JoinFilterFactory.NAME, params(alias)));
    }

    public void testFindsBothSyntaxesAndReadsTheSameParams() {
        QueryBuilder q = QueryBuilders.boolQuery()
                .filter(joinScript("a"))
                .filter(new NestedQueryBuilder("jobs", new JoinQueryBuilder(params("b")), ScoreMode.None))
                .must(QueryBuilders.termQuery("x", 1));
        List<JoinClause> clauses = QueryUtil.findJoinClauses(q);
        assertEquals(2, clauses.size());
        assertEquals("a", clauses.get(0).alias());
        assertFalse(clauses.get(0).isNative());
        assertEquals("b", clauses.get(1).alias());
        assertTrue(clauses.get(1).isNative());
        for (JoinClause c : clauses) {
            assertEquals("jobs.companyId", c.primaryField());
            assertEquals("id", c.joinField());
            assertTrue(c.isClusterCollect());
        }
        assertTrue(QueryUtil.isScriptJoin(q));
        assertFalse(QueryUtil.isScriptJoin(QueryBuilders.termQuery("x", 1)));
    }

    public void testRewriteReplacesScriptsInsideBoolAndNested() {
        ScriptQueryBuilder script = joinScript("a");
        script.boost(2f);
        script.queryName("named");
        BoolQueryBuilder q = QueryBuilders.boolQuery()
                .filter(new NestedQueryBuilder("jobs", QueryBuilders.boolQuery().filter(script), ScoreMode.None))
                .must(QueryBuilders.termQuery("x", 1));

        QueryBuilder rewritten = QueryUtil.rewriteJoinScriptsToNative(q);

        List<JoinClause> clauses = QueryUtil.findJoinClauses(rewritten);
        assertEquals(1, clauses.size());
        assertTrue("script should have become index_join", clauses.get(0).isNative());
        assertEquals("a", clauses.get(0).alias());
        assertEquals(2f, clauses.get(0).builder.boost(), 0f);
        assertEquals("named", clauses.get(0).builder.queryName());
        // the non-join clause and the nested wrapper survived
        assertTrue(rewritten instanceof BoolQueryBuilder);
        assertEquals(1, ((BoolQueryBuilder) rewritten).must().size());
        QueryBuilder nested = ((BoolQueryBuilder) rewritten).filter().get(0);
        assertTrue(nested instanceof NestedQueryBuilder);
        assertTrue(QueryUtil.queryBuilderToMap(nested).toString().contains("jobs"));
    }

    public void testRewriteLeavesNonJoinScriptsAlone() {
        ScriptQueryBuilder painless = QueryBuilders.scriptQuery(
                new Script(ScriptType.INLINE, "painless", "doc['x'].size() > 0", Map.of()));
        QueryBuilder q = QueryBuilders.boolQuery().filter(painless);
        QueryBuilder rewritten = QueryUtil.rewriteJoinScriptsToNative(q);
        assertSame(painless, ((BoolQueryBuilder) rewritten).filter().get(0));
    }

    public void testParseJoinQueryFallsBackToMatchAll() {
        Map<String, Object> p = params("a");
        p.remove("query");
        assertEquals(QueryBuilders.matchAllQuery(), QueryUtil.parseJoinQuery(p));
        p.put("query", QueryBuilders.termQuery("y", 2));
        assertEquals(QueryBuilders.termQuery("y", 2), QueryUtil.parseJoinQuery(p));
    }
}
