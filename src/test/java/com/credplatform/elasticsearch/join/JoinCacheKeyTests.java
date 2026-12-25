package com.credplatform.elasticsearch.join;

import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.ESTestCase;

public class JoinCacheKeyTests extends ESTestCase {

    private static Metadata metadataWith(String index, String uuid, String alias) {
        IndexMetadata.Builder im = IndexMetadata.builder(index)
                .settings(Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0))
                .putAlias(AliasMetadata.builder(alias));
        return Metadata.builder().put(im).build();
    }

    public void testKeyFollowsTheConcreteIndexUuidBehindAnAlias() {
        Metadata before = metadataWith("companies-v1", "uuid-v1", "companies");
        Metadata after = metadataWith("companies-v2", "uuid-v2", "companies");

        JoinCacheKey k1 = JoinCacheKey.compute(before, "companies", "id", QueryBuilders.termQuery("isPublic", true),
                true);
        JoinCacheKey k2 = JoinCacheKey.compute(after, "companies", "id", QueryBuilders.termQuery("isPublic", true),
                true);

        assertEquals("companies", k1.indexName);
        assertEquals(java.util.List.of("uuid-v1"), k1.indexUuids);
        assertNotEquals("a rebuilt index must yield a new key", k1.key, k2.key);
    }

    public void testKeyIsStableAndIgnoresAliasAndOperation() {
        Metadata md = metadataWith("companies-v1", "uuid-v1", "companies");
        JoinCacheKey a = JoinCacheKey.compute(md, "companies", "id", QueryBuilders.rangeQuery("revenue").gte(10), true);
        JoinCacheKey b = JoinCacheKey.compute(md, "companies", "id", QueryBuilders.rangeQuery("revenue").gte(10), true);
        assertEquals(a.key, b.key);
        assertNotEquals(a.key,
                JoinCacheKey.compute(md, "companies", "id", QueryBuilders.rangeQuery("revenue").gte(11), true).key);
        assertNotEquals(a.key,
                JoinCacheKey.compute(md, "companies", "parentId", QueryBuilders.rangeQuery("revenue").gte(10), true).key);
        assertNotEquals(a.key,
                JoinCacheKey.compute(md, "companies", "id", QueryBuilders.rangeQuery("revenue").gte(10), false).key);
    }

    public void testUnknownIndexStillProducesADeterministicKey() {
        Metadata md = Metadata.builder().build();
        JoinCacheKey a = JoinCacheKey.compute(md, "nope", "id", null, true);
        JoinCacheKey b = JoinCacheKey.compute(md, "nope", "id", null, true);
        assertEquals(a.key, b.key);
        assertEquals(java.util.List.of("?nope"), a.indexUuids);
    }
}
