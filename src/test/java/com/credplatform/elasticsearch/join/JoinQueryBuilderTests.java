package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.roaringbitmap.RoaringBitmap;

import com.credplatform.elasticsearch.CrossIndexJoinPlugin;
import com.credplatform.elasticsearch.collector.BitmapCollected;

public class JoinQueryBuilderTests extends ESTestCase {

    private static Map<String, Object> params() {
        Map<String, Object> p = new HashMap<>();
        p.put("alias", "companies");
        p.put("index_name", "companies");
        p.put("join_field", "id");
        p.put("primary_field", "jobs.companyId");
        p.put("cluster_collect", true);
        p.put("query", Map.of("term", Map.of("isPublic", true)));
        return p;
    }

    public void testXContentRoundTrip() throws IOException {
        RoaringBitmap bitmap = new RoaringBitmap();
        bitmap.add(5);
        JoinQueryBuilder original = new JoinQueryBuilder(params(), new BytesArray(BitmapCollected.toBytes(bitmap)));
        original.boost(1.5f);
        original.queryName("q");

        String json = org.elasticsearch.common.Strings.toString(original);
        assertTrue(json, json.contains("\"index_join\""));
        assertTrue(json, json.contains("\"terms_bitmap\""));

        SearchModule searchModule = new SearchModule(org.elasticsearch.common.settings.Settings.EMPTY,
                java.util.List.of(new CrossIndexJoinPlugin()));
        NamedXContentRegistry registry = new NamedXContentRegistry(searchModule.getNamedXContents());
        try (XContentParser parser = XContentType.JSON.xContent().createParser(
                org.elasticsearch.xcontent.XContentParserConfiguration.EMPTY.withRegistry(registry), json)) {
            QueryBuilder parsed = org.elasticsearch.index.query.AbstractQueryBuilder.parseTopLevelQuery(parser);
            assertTrue(parsed instanceof JoinQueryBuilder);
            JoinQueryBuilder j = (JoinQueryBuilder) parsed;
            assertEquals(original, j);
            assertEquals(1.5f, j.boost(), 0f);
            assertEquals("q", j.queryName());
            assertEquals("jobs.companyId", JoinClause.fromNative(j).primaryField());
            assertTrue(BitmapCollected.fromBytes(j.inlineTerms()).contains(5));
        }
    }

    public void testWireRoundTrip() throws IOException {
        JoinQueryBuilder original = new JoinQueryBuilder(params());
        SearchModule searchModule = new SearchModule(org.elasticsearch.common.settings.Settings.EMPTY,
                java.util.List.of(new CrossIndexJoinPlugin()));
        NamedWriteableRegistry registry = new NamedWriteableRegistry(searchModule.getNamedWriteables());
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeNamedWriteable(original);
        try (StreamInput in = new NamedWriteableAwareStreamInput(
                StreamInput.wrap(BytesReference.toBytes(out.bytes())), registry)) {
            QueryBuilder read = in.readNamedWriteable(QueryBuilder.class);
            assertEquals(original, read);
        }
    }

    public void testRejectsUnserialisableParams() {
        Map<String, Object> p = params();
        p.put("parent_context", (java.util.function.Supplier<Object>) () -> null);
        expectThrows(IllegalArgumentException.class, () -> new JoinQueryBuilder(p));
    }

    public void testClauseSemantics() {
        Map<String, Object> p = params();
        JoinClause include = JoinClause.fromNative(new JoinQueryBuilder(p));
        assertFalse(include.isExclude());
        assertTrue(include.useCache());
        assertTrue(include.requireFieldExists());
        p.put("operation", "exclude");
        p.put("cache", false);
        p.put("require_field_exists", false);
        JoinClause exclude = JoinClause.fromNative(new JoinQueryBuilder(p));
        assertTrue(exclude.isExclude());
        assertFalse(exclude.useCache());
        assertFalse(exclude.requireFieldExists());
    }

}
