package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.QueryInfoExtBuilder.TermsRef;
import com.credplatform.elasticsearch.action.collect.CollectFieldTermsAction;
import com.credplatform.elasticsearch.action.collect.CollectFieldTermsRequest;
import com.credplatform.elasticsearch.action.fetchterms.FetchCollectedTermsAction;
import com.credplatform.elasticsearch.action.fetchterms.FetchCollectedTermsRequest;
import com.credplatform.elasticsearch.action.fetchterms.FetchCollectedTermsResponse;
import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.collector.Collected;

/**
 * Turns a {@link TermsRef} into the actual join-key set on a data node, cheapest
 * source first:
 * <ol>
 * <li>inline bytes on the ref (small sets travel with the request);</li>
 * <li>this node's {@link JoinTermsCache};</li>
 * <li>a pull from the coordinator node that collected it — once per node per key, concurrent
 * shards on this node wait on the same in-flight future;</li>
 * <li>a local re-collect through {@link CollectFieldTermsAction}, if the coordinator no longer
 * has it (evicted, restarted) or pulling is disabled.</li>
 * </ol>
 * Whatever it obtains is cached, so the next request with the same key resolves at step 2.
 */
public final class JoinTermsResolver {

    private static final Logger logger = LogManager.getLogger(JoinTermsResolver.class);

    private JoinTermsResolver() {
    }

    public static Collected resolve(TermsRef ref, JoinClause clause) {
        CrossIndexJoinPluginComponents components = CrossIndexJoinPluginComponents.getInstance();
        JoinTermsCache cache = components.joinTermsCache;
        JoinSettings settings = components.joinSettings;

        if (ref.inline != null) {
            try {
                Collected inline = Collected.from(BitmapCollected.fromBytes(ref.inline));
                cache.put(ref.key(), inline, "inline");
                return inline;
            } catch (IOException e) {
                throw new IllegalStateException("Corrupt inline join terms for alias key " + ref.cacheKey, e);
            }
        }

        Collected cached = cache.get(ref.cacheKey);
        if (cached != null) {
            return cached;
        }

        TimeValue timeout = settings.pullTimeout();
        CompletableFuture<Collected> future = cache.loadOnce(ref.cacheKey,
                () -> pullOrRecollect(ref, clause, components));
        try {
            return future.get(timeout.millis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted resolving join terms " + ref, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new IllegalStateException("Failed resolving join terms " + ref + ": " + cause.getMessage(), cause);
        } catch (TimeoutException e) {
            throw new IllegalStateException("Timed out after " + timeout + " resolving join terms " + ref
                    + " (index_join.pull_timeout)", e);
        }
    }

    private static CompletableFuture<Collected> pullOrRecollect(TermsRef ref, JoinClause clause,
            CrossIndexJoinPluginComponents components) {
        CompletableFuture<Collected> result = new CompletableFuture<>();
        JoinSettings settings = components.joinSettings;
        TransportService transportService = components.transportService;
        DiscoveryNode local = components.clusterService.localNode();
        DiscoveryNode coordinator = ref.coordinatorNodeId != null
                ? components.clusterService.state().nodes().get(ref.coordinatorNodeId)
                : null;

        boolean canPull = settings.pullOnMiss() && transportService != null && coordinator != null
                && !coordinator.getId().equals(local.getId());

        if (!canPull) {
            String why;
            if (!settings.pullOnMiss()) {
                why = "index_join.pull_on_miss is false";
            } else if (transportService == null) {
                why = "no TransportService on this node yet";
            } else if (coordinator == null) {
                why = "coordinator node " + ref.coordinatorNodeId + " has left the cluster";
            } else {
                why = "this node IS the coordinator";
            }
            recollect(ref, clause, components, result, why, null);
            return result;
        }

        final long start = System.currentTimeMillis();
        ActionListener<FetchCollectedTermsResponse> listener = ActionListener.wrap(response -> {
            if (response.isFound()) {
                Collected terms = response.getTerms();
                components.joinTermsCache.put(ref.key(), terms, "coordinator");
                if (logger.isDebugEnabled()) {
                    logger.debug("Pulled join terms {} ({} ids, {} bytes) from {} in {} ms", ref.cacheKey,
                            terms.size(), terms.sizeInBytes(), coordinator.getName(),
                            System.currentTimeMillis() - start);
                }
                result.complete(terms);
            } else {
                recollect(ref, clause, components, result, "coordinator " + coordinator.getName() + " no longer has it",
                        null);
            }
        }, e -> recollect(ref, clause, components, result, "pull from " + coordinator.getName() + " failed", e));

        transportService.sendRequest(coordinator, FetchCollectedTermsAction.NAME,
                new FetchCollectedTermsRequest(ref.cacheKey, ref.indexName),
                TransportRequestOptions.timeout(settings.pullTimeout()),
                new ActionListenerResponseHandler<>(listener, FetchCollectedTermsResponse::new,
                        components.threadPool.generic()));
        return result;
    }

    /**
     * @param cause the failure that forced the fallback, or {@code null}. Logged as a THROWABLE, not
     *              concatenated into the message: a {@code RemoteTransportException}'s
     *              {@code toString()} is just node + action and drops the cause entirely.
     */
    private static void recollect(TermsRef ref, JoinClause clause, CrossIndexJoinPluginComponents components,
            CompletableFuture<Collected> result, String why, Throwable cause) {
        if (clause == null) {
            IllegalStateException e = new IllegalStateException(
                    "Cannot obtain join terms " + ref + " (" + why + ") and no clause is available to re-collect");
            if (cause != null) {
                e.initCause(cause);
            }
            result.completeExceptionally(e);
            return;
        }
        String node = components.clusterService.localNode().getName();
        if (cause != null) {
            logger.warn(() -> "Re-collecting join terms for alias [" + clause.alias() + "] on " + node
                    + " locally: " + why, cause);
        } else {
            logger.warn("Re-collecting join terms for alias [{}] on {} locally: {}", clause.alias(), node, why);
        }
        components.client.execute(CollectFieldTermsAction.INSTANCE, new CollectFieldTermsRequest(clause.params),
                ActionListener.wrap(response -> {
                    ElasticsearchException incomplete = response
                            .incompleteReason("index_join [" + clause.alias() + "] re-collect");
                    if (incomplete != null) {
                        result.completeExceptionally(incomplete);
                        return;
                    }
                    Collected terms = response.getCollected();
                    components.joinTermsCache.put(ref.key(), terms, "recollect");
                    result.complete(terms);
                }, result::completeExceptionally));
    }
}
