package com.credplatform.elasticsearch.join;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.stream.Collectors;

import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.hash.MessageDigests;
import org.elasticsearch.index.query.QueryBuilder;

/**
 * Identity of a collected join-key set: WHICH concrete indices were read (by UUID, so an alias
 * moved to a rebuilt index yields a new key and the old entry simply ages out),
 * which field was collected, and the canonical form of the query that selected the documents.
 *
 * <p>Deliberately excludes the caller's {@code alias} (callers may randomise it per request) and
 * {@code operation} (include/exclude is applied at match time, the set is the same).
 */
public final class JoinCacheKey {

    public final String key;
    public final String indexName;
    public final List<String> indexUuids;
    public final String joinField;
    public final String queryJson;

    private JoinCacheKey(String key, String indexName, List<String> indexUuids, String joinField, String queryJson) {
        this.key = key;
        this.indexName = indexName;
        this.indexUuids = indexUuids;
        this.joinField = joinField;
        this.queryJson = queryJson;
    }

    /** Rebuild a key whose material was computed elsewhere (it travelled in a TermsRef). */
    public static JoinCacheKey of(String key, String indexName, List<String> indexUuids, String joinField,
            String queryJson) {
        return new JoinCacheKey(key, indexName, indexUuids, joinField, queryJson);
    }

    public static JoinCacheKey compute(Metadata metadata, String indexName, String joinField, QueryBuilder query,
            boolean requireFieldExists) {
        List<String> uuids = resolveUuids(metadata, indexName);
        String queryJson = query == null ? "{\"match_all\":{}}" : Strings.toString(query);
        String material = String.join(",", uuids) + "|" + joinField + "|" + requireFieldExists + "|" + queryJson;
        MessageDigest sha = MessageDigests.sha256();
        sha.update(material.getBytes(StandardCharsets.UTF_8));
        String key = MessageDigests.toHexString(sha.digest());
        return new JoinCacheKey(key, indexName, uuids, joinField, queryJson);
    }

    /**
     * Concrete index UUIDs behind a name or alias, sorted. An unknown name resolves to a
     * placeholder so the key is still deterministic; the collect itself will fail loudly.
     */
    public static List<String> resolveUuids(Metadata metadata, String indexName) {
        if (metadata == null) {
            return List.of("?" + indexName);
        }
        IndexAbstraction abstraction = metadata.getIndicesLookup().get(indexName);
        if (abstraction == null) {
            return List.of("?" + indexName);
        }
        return abstraction.getIndices().stream()
                .map(idx -> {
                    IndexMetadata im = metadata.index(idx);
                    return im != null ? im.getIndexUUID() : idx.getUUID();
                })
                .sorted()
                .collect(Collectors.toList());
    }

    @Override
    public String toString() {
        return "JoinCacheKey[" + key.substring(0, 12) + "… index=" + indexName + " uuids=" + indexUuids + " field="
                + joinField + "]";
    }
}
