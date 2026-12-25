package com.credplatform.elasticsearch.join;

import java.io.IOException;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import org.apache.lucene.search.Query;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.TransportVersions;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import com.credplatform.elasticsearch.CrossIndexJoinPluginComponents;
import com.credplatform.elasticsearch.QueryExecutionContext;
import com.credplatform.elasticsearch.collector.BitmapCollected;
import com.credplatform.elasticsearch.collector.Collected;

/**
 * Native cross-index join query: {@code {"index_join": { ...same params as the
 * join_filter script... }}}.
 *
 * <p>Same parameter map as {@code join_filter} ({@code index_name}, {@code join_field},
 * {@code primary_field}, {@code query}, {@code alias}, {@code cluster_collect},
 * {@code operation}, ...), same collect machinery behind it. What changes is the EXECUTION: the
 * script could only confirm candidates one doc at a time; this compiles to
 * {@link BitmapTermsQuery#build}, which lets Lucene lead with the points index when the join
 * set is selective. The coordinator rewrites incoming {@code join_filter} scripts to this query
 * (see {@code index_join.rewrite_script_filters}), so callers need not change.
 *
 * <p>May also carry an inline Roaring bitmap ({@code terms_bitmap}, base64). That form needs
 * no {@link QueryExecutionContext} and no collect — the coordinator uses it for a
 * {@code cluster_collect} sort's page pruning, a set of at most one page. The sort's
 * primary-key filter can be the whole primary key set, so it travels as a preset of the step-2
 * collect instead and resolves by alias ({@code require_preset}).
 */
public class JoinQueryBuilder extends AbstractQueryBuilder<JoinQueryBuilder> {

    public static final String NAME = "index_join";

    public static final String PARAM_TERMS_BITMAP = "terms_bitmap";

    private final Map<String, Object> params;
    private final BytesReference inlineTerms;

    public JoinQueryBuilder(Map<String, Object> params) {
        this(params, null);
    }

    public JoinQueryBuilder(Map<String, Object> params, BytesReference inlineTerms) {
        this.params = new HashMap<>(Objects.requireNonNull(params));
        this.inlineTerms = inlineTerms;
        for (Object v : this.params.values()) {
            if (v instanceof Supplier) {
                throw new IllegalArgumentException("index_join parameters must be serialisable (got a Supplier)");
            }
        }
    }

    public JoinQueryBuilder(StreamInput in) throws IOException {
        super(in);
        this.params = in.readMap();
        this.inlineTerms = in.readOptionalBytesReference();
    }

    public Map<String, Object> params() {
        return params;
    }

    public BytesReference inlineTerms() {
        return inlineTerms;
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeGenericMap(params);
        out.writeOptionalBytesReference(inlineTerms);
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params xcontentParams) throws IOException {
        builder.startObject(NAME);
        for (Map.Entry<String, Object> e : params.entrySet()) {
            builder.field(e.getKey(), e.getValue());
        }
        if (inlineTerms != null) {
            builder.field(PARAM_TERMS_BITMAP, Base64.getEncoder().encodeToString(BytesReference.toBytes(inlineTerms)));
        }
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    public static JoinQueryBuilder fromXContent(XContentParser parser) throws IOException {
        Map<String, Object> map = parser.map();
        float boost = DEFAULT_BOOST;
        Object b = map.remove(BOOST_FIELD.getPreferredName());
        if (b instanceof Number) {
            boost = ((Number) b).floatValue();
        }
        Object name = map.remove(NAME_FIELD.getPreferredName());
        Object bitmap = map.remove(PARAM_TERMS_BITMAP);
        BytesReference inline = bitmap instanceof String
                ? new BytesArray(Base64.getDecoder().decode((String) bitmap))
                : null;
        JoinQueryBuilder q = new JoinQueryBuilder(map, inline);
        q.boost(boost);
        if (name instanceof String) {
            q.queryName((String) name);
        }
        return q;
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context) throws IOException {
        JoinClause clause = JoinClause.fromNative(this);
        String primaryField = clause.primaryField();
        boolean include = !clause.isExclude();
        int pointsLeadMaxTerms = pointsLeadMaxTerms();

        Collected terms;
        if (inlineTerms != null) {
            terms = Collected.from(BitmapCollected.fromBytes(inlineTerms));
        } else {
            // No fallback by design: the context is how a clause finds its collected set (or is
            // told to collect). Every code path that turns a search source containing this query
            // into a Lucene query must have stashed one first — the search interceptor does for
            // shard requests, TransportCollectFieldTermsAction does for broadcast collects.
            QueryExecutionContext queryExecutionContext = QueryExecutionContext.get();
            if (queryExecutionContext == null) {
                throw new IllegalStateException("index_join [" + clause.alias()
                        + "] can only run inside a search request (no QueryExecutionContext on this thread)");
            }
            JoinIndexContext joinIndexContext = (JoinIndexContext) new CollectIndexContextFactory(params, false,
                    queryExecutionContext).createAndRegister();
            joinIndexContext.collect();
            terms = joinIndexContext.asCollected();
        }
        return BitmapTermsQuery.build(context, primaryField, terms, include, pointsLeadMaxTerms,
                clause.useSegmentCache());
    }

    private static int pointsLeadMaxTerms() {
        try {
            return CrossIndexJoinPluginComponents.getInstance().joinSettings.pointsLeadMaxTerms();
        } catch (IllegalStateException e) {
            return JoinSettings.POINTS_LEAD_MAX_TERMS.getDefault(org.elasticsearch.common.settings.Settings.EMPTY);
        }
    }

    @Override
    protected boolean doEquals(JoinQueryBuilder other) {
        return Objects.equals(params, other.params) && Objects.equals(inlineTerms, other.inlineTerms);
    }

    @Override
    protected int doHashCode() {
        return Objects.hash(params, inlineTerms);
    }

    @Override
    public String getWriteableName() {
        return NAME;
    }

    /**
     * ZERO on purpose. This gate exists so a coordinator can refuse to send a query type to a
     * node whose ELASTICSEARCH transport version predates it; it knows nothing about plugin
     * builds. The real compatibility boundary here is the plugin version on every node, and
     * that is enforced by the explicit version byte in {@code QueryInfoExtBuilder}, which
     * fails loudly with a message naming the problem. A mixed-plugin-version cluster is not a
     * supported state (see docs/join-queries.md); upgrade all nodes together.
     */
    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersions.ZERO;
    }
}
