package com.credplatform.elasticsearch;

import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.env.Environment;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;

import com.credplatform.elasticsearch.join.JoinSettings;
import com.credplatform.elasticsearch.join.JoinSegmentCache;
import com.credplatform.elasticsearch.join.JoinTermsCache;

public class CrossIndexJoinPluginComponents {
    public final Client client;
    public final ClusterService clusterService;
    public final NamedXContentRegistry xContentRegistry;
    public final ThreadPool threadPool;
    public final Environment environment;
    public final IndicesService indicesService;

    /** Cross-index join settings and the per-node collected-terms cache. */
    public final JoinSettings joinSettings;
    public final JoinTermsCache joinTermsCache;
    public final JoinSegmentCache joinSegmentCache;

    /**
     * Set by {@code TransportFetchCollectedTermsAction} once injected — {@code createComponents}
     * does not receive a TransportService. Needed to pull a collected set from the coordinator.
     */
    public volatile TransportService transportService;

    private static volatile CrossIndexJoinPluginComponents INSTANCE;

    CrossIndexJoinPluginComponents(Client client, ClusterService clusterService,
            NamedXContentRegistry xContentRegistry, ThreadPool threadPool, Environment environment,
            IndicesService indicesService, JoinSettings joinSettings, JoinTermsCache joinTermsCache,
            JoinSegmentCache joinSegmentCache) {
        this.client = client;
        this.clusterService = clusterService;
        this.xContentRegistry = xContentRegistry;
        this.threadPool = threadPool;
        this.environment = environment;
        this.indicesService = indicesService;
        this.joinSettings = joinSettings;
        this.joinTermsCache = joinTermsCache;
        this.joinSegmentCache = joinSegmentCache;

        INSTANCE = this;
    }

    public static CrossIndexJoinPluginComponents getInstance() {
        CrossIndexJoinPluginComponents instance = INSTANCE;
        if (instance == null) {
            throw new IllegalStateException(
                    "CrossIndexJoinPluginComponents has not been initialized. " +
                    "Ensure createComponents() has been called before accessing the singleton.");
        }
        return instance;
    }
}