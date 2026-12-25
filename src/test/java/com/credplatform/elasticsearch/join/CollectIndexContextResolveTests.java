package com.credplatform.elasticsearch.join;

import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;

/** A shard op given an alias must find the concrete index behind it. */
public class CollectIndexContextResolveTests extends ESTestCase {

    private static IndexMetadata.Builder index(String name, String uuid, String alias) {
        return IndexMetadata.builder(name)
                .settings(Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0))
                .putAlias(AliasMetadata.builder(alias));
    }

    public void testAliasOverOneIndexResolvesToThatIndex() {
        Metadata metadata = Metadata.builder()
                .put(index("companies-v2", "u1", "companies"))
                .build();

        Index resolved = CollectIndexContext.resolveConcreteIndex(metadata, "companies", null);

        assertEquals(new Index("companies-v2", "u1"), resolved);
    }

    public void testAliasOverSeveralIndicesResolvesToThisShardsIndexOrNothing() {
        Metadata metadata = Metadata.builder()
                .put(index("people-a", "ua", "people"))
                .put(index("people-b", "ub", "people"))
                .build();
        ShardId shardOfB = new ShardId(new Index("people-b", "ub"), 0);

        assertEquals(new Index("people-b", "ub"), CollectIndexContext.resolveConcreteIndex(metadata, "people", shardOfB));
        assertNull(CollectIndexContext.resolveConcreteIndex(metadata, "people", null));
    }
}
