package com.credplatform.elasticsearch.action.fetchterms;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.common.inject.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.collector.Collected;

/**
 * Serves this node's {@code JoinTermsCache} to other nodes. A data node that receives a
 * {@code TermsRef} by key and misses its own cache calls this on the coordinator that
 * collected the set, so a set crosses the network once per node instead of once per shard.
 */
public class TransportFetchCollectedTermsAction
        extends HandledTransportAction<FetchCollectedTermsRequest, FetchCollectedTermsResponse> {

    @Inject
    public TransportFetchCollectedTermsAction(TransportService transportService, ActionFilters actionFilters) {
        super(FetchCollectedTermsAction.NAME, transportService, actionFilters, FetchCollectedTermsRequest::new,
                transportService.getThreadPool().generic());
        // createComponents() is not handed a TransportService; the resolver needs one to send.
        CrossIndexJoinPluginComponents.getInstance().transportService = transportService;
    }

    /**
     * Reads this node's cache only — no index access, despite the {@code indices:} action name.
     * The name and {@link FetchCollectedTermsRequest}'s {@code indices()} exist so security
     * authorises the pull as "may read the join index"; see that class for why the request must be
     * an {@code IndicesRequest}.
     */
    @Override
    protected void doExecute(Task task, FetchCollectedTermsRequest request,
            ActionListener<FetchCollectedTermsResponse> listener) {
        Collected terms = CrossIndexJoinPluginComponents.getInstance().joinTermsCache.get(request.getCacheKey());
        listener.onResponse(new FetchCollectedTermsResponse(terms != null, terms));
    }
}
