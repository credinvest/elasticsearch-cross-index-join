package com.credplatform.elasticsearch.action.fetchterms;

import java.io.IOException;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

/**
 * Fetch one cached join-key set from the node that collected it.
 *
 * <p><b>Implements {@link IndicesRequest}, and must.</b> The action is named
 * {@code indices:data/read/…}, and with security enabled Elasticsearch authorises anything under
 * {@code indices:} by resolving the request's indices — a request that is not an
 * {@link IndicesRequest} is rejected outright, for every user including a superuser, as a
 * programming error rather than a logged denial. That is invisible on a cluster running
 * {@code xpack.security.enabled=false}, and fails on every secured one.
 *
 * <p>Naming the join index here is also the honest authorisation model: you may pull the cached
 * key-set for an index exactly when you may read that index — which the requesting user can, since
 * the collect that produced the set ran under the same user against the same index.
 */
public class FetchCollectedTermsRequest extends ActionRequest implements IndicesRequest {

    private final String cacheKey;
    private final String indexName;

    public FetchCollectedTermsRequest(String cacheKey, String indexName) {
        this.cacheKey = cacheKey;
        this.indexName = indexName;
    }

    public FetchCollectedTermsRequest(StreamInput in) throws IOException {
        super(in);
        this.cacheKey = in.readString();
        this.indexName = in.readString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(cacheKey);
        out.writeString(indexName);
    }

    public String getCacheKey() {
        return cacheKey;
    }

    public String getIndexName() {
        return indexName;
    }

    @Override
    public String[] indices() {
        return new String[] { indexName };
    }

    @Override
    public IndicesOptions indicesOptions() {
        return IndicesOptions.lenientExpandOpen();
    }

    @Override
    public ActionRequestValidationException validate() {
        return null;
    }
}
