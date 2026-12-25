package com.credplatform.elasticsearch.action.fetchterms;

import java.io.IOException;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

import com.credplatform.elasticsearch.collector.Collected;

public class FetchCollectedTermsResponse extends ActionResponse {

    private final boolean found;
    private final Collected terms;

    public FetchCollectedTermsResponse(boolean found, Collected terms) {
        this.found = found;
        this.terms = terms;
    }

    public FetchCollectedTermsResponse(StreamInput in) throws IOException {
        super(in);
        this.found = in.readBoolean();
        this.terms = found ? Collected.readFrom(in) : null;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeBoolean(found);
        if (found) {
            terms.writeTo(out);
        }
    }

    public boolean isFound() {
        return found;
    }

    public Collected getTerms() {
        return terms;
    }
}
