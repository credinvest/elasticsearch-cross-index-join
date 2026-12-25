package com.credplatform.elasticsearch;

import static com.credplatform.elasticsearch.join.AbstractBaseJoinFactory.SCRIPT_LANG;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.settings.SettingsFilter;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.NetworkPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.ScriptPlugin;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.script.FilterScript;
import org.elasticsearch.script.NumberSortScript;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.script.ScriptEngine;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.StringSortScript;
import org.elasticsearch.search.fetch.FetchSubPhase;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportInterceptor;
import org.elasticsearch.watcher.ResourceWatcherService;
import org.elasticsearch.xcontent.NamedXContentRegistry;

import com.credplatform.elasticsearch.action.collect.CollectFieldTermsAction;
import com.credplatform.elasticsearch.action.collect.TransportCollectFieldTermsAction;
import com.credplatform.elasticsearch.action.fetchterms.FetchCollectedTermsAction;
import com.credplatform.elasticsearch.action.fetchterms.TransportFetchCollectedTermsAction;
import com.credplatform.elasticsearch.action.joincache.JoinCacheAction;
import com.credplatform.elasticsearch.action.joincache.TransportJoinCacheAction;
import com.credplatform.elasticsearch.join.JoinFilterFactory;
import com.credplatform.elasticsearch.join.JoinQueryBuilder;
import com.credplatform.elasticsearch.join.JoinSettings;
import com.credplatform.elasticsearch.join.JoinSortFactory;
import com.credplatform.elasticsearch.join.JoinSegmentCache;
import com.credplatform.elasticsearch.join.JoinTermsCache;
import com.credplatform.elasticsearch.rest.RestJoinCacheAction;

public class CrossIndexJoinPlugin extends Plugin implements SearchPlugin, ScriptPlugin, ActionPlugin, NetworkPlugin {

    private static final Set<ScriptContext<?>> SUPPORTED_CONTEXTS = Set.of(FilterScript.CONTEXT,
            NumberSortScript.CONTEXT, StringSortScript.CONTEXT);

    private CrossIndexJoinPluginComponents components;

    private SearchInterceptor searchInterceptor;

    public CrossIndexJoinPlugin() {
        this.searchInterceptor = new SearchInterceptor(this);
    }

    public CrossIndexJoinPluginComponents getComponents() {
        return this.components;
    }

    @Override
    public Collection<Object> createComponents(Client client, ClusterService clusterService, ThreadPool threadPool,
            ResourceWatcherService resourceWatcherService, ScriptService scriptService,
            NamedXContentRegistry xContentRegistry, Environment environment, NodeEnvironment nodeEnvironment,
            NamedWriteableRegistry namedWriteableRegistry, IndexNameExpressionResolver indexNameExpressionResolver,
            Supplier<RepositoriesService> repositoriesServiceSupplier, TelemetryProvider telemetryProvider,
            AllocationService allocationService, IndicesService indicesService) {
        JoinSettings joinSettings = new JoinSettings(environment.settings(), clusterService.getClusterSettings());
        JoinTermsCache joinTermsCache = new JoinTermsCache(joinSettings, threadPool::absoluteTimeInMillis);
        clusterService.addListener(joinTermsCache);
        JoinSegmentCache joinSegmentCache = new JoinSegmentCache(joinSettings);
        this.components = new CrossIndexJoinPluginComponents(client, clusterService, xContentRegistry, threadPool,
                environment, indicesService, joinSettings, joinTermsCache, joinSegmentCache);
        return Collections.singletonList(this.components);
    }

    @Override
    public List<ActionHandler<? extends ActionRequest, ? extends ActionResponse>> getActions() {
        return List.of(
                new ActionHandler<>(CollectFieldTermsAction.INSTANCE, TransportCollectFieldTermsAction.class),
                new ActionHandler<>(FetchCollectedTermsAction.INSTANCE, TransportFetchCollectedTermsAction.class),
                new ActionHandler<>(JoinCacheAction.INSTANCE, TransportJoinCacheAction.class));
    }

    @Override
    public List<RestHandler> getRestHandlers(Settings settings, RestController restController,
            ClusterSettings clusterSettings, IndexScopedSettings indexScopedSettings, SettingsFilter settingsFilter,
            IndexNameExpressionResolver indexNameExpressionResolver, Supplier<DiscoveryNodes> nodesInCluster) {
        return List.of(new RestJoinCacheAction());
    }

    @Override
    public List<Setting<?>> getSettings() {
        return JoinSettings.all();
    }

    @Override
    public List<QuerySpec<?>> getQueries() {
        return List.of(new QuerySpec<>(JoinQueryBuilder.NAME, JoinQueryBuilder::new, JoinQueryBuilder::fromXContent));
    }

    @Override
    public List<ActionFilter> getActionFilters() {
        return List.of(searchInterceptor);
    }

    @Override
    public List<SearchExtSpec<?>> getSearchExts() {
        return List.of(
                new SearchExtSpec<QueryInfoExtBuilder>(
                        QueryInfoExtBuilder.NAME,
                        QueryInfoExtBuilder::new,
                        null));
    }

    @Override
    public List<FetchSubPhase> getFetchSubPhases(FetchPhaseConstructionContext context) {
        return List.of(new JoinSortFetchSubPhase(this));
    }

    @Override
    public List<TransportInterceptor> getTransportInterceptors(NamedWriteableRegistry namedWriteableRegistry,
            ThreadContext threadContext) {
        return List.of(searchInterceptor);
    }

    @Override
    public ScriptEngine getScriptEngine(
            Settings settings,
            Collection<ScriptContext<?>> contexts) {
        return new JoinScriptEngine();
    }

    private class JoinScriptEngine implements ScriptEngine {

        @Override
        public String getType() {
            return SCRIPT_LANG;
        }

        @Override
        public <T> T compile(
                String scriptName,
                String scriptSource,
                ScriptContext<T> context,
                Map<String, String> params) {
            if (!SUPPORTED_CONTEXTS.contains(context)) {
                throw new IllegalArgumentException(
                        getType() + " scripts cannot be used for context [" + context.name + "]");
            }
            if (JoinFilterFactory.NAME.equals(scriptSource)) {
                FilterScript.Factory factory = new JoinFilterFactory(CrossIndexJoinPlugin.this);
                return context.factoryClazz.cast(factory);
            }
            if (JoinSortFactory.NAME.equals(scriptSource)) {
                NumberSortScript.Factory factory = new JoinSortFactory(CrossIndexJoinPlugin.this);
                return context.factoryClazz.cast(factory);
            }
            throw new IllegalArgumentException("Unknown script name " + scriptSource);
        }

        @Override
        public void close() {
        }

        @Override
        public Set<ScriptContext<?>> getSupportedContexts() {
            return SUPPORTED_CONTEXTS;
        }
    }
}
