CREATE TEMP TABLE IF NOT EXISTS billing_runtime_v1(id BLOB NOT NULL);
INSERT INTO temp.billing_runtime_v1 SELECT randomblob(16)
    WHERE NOT EXISTS(SELECT 1 FROM temp.billing_runtime_v1);

CREATE TABLE IF NOT EXISTS billing_summary_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, account TEXT NOT NULL,
    database_id TEXT NOT NULL, cache INTEGER NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 0 CHECK(typeof(epoch)='integer' AND epoch>=0),
    version INTEGER NOT NULL DEFAULT 0 CHECK(typeof(version)='integer' AND version>=0),
    observed INTEGER NOT NULL DEFAULT 0,
    runtime BLOB CHECK(length(runtime)=16), session BLOB CHECK(length(session)=16),
    generation BLOB CHECK(length(generation)=8),
    sources INTEGER CHECK(sources BETWEEN 0 AND 100),
    payments INTEGER CHECK(payments BETWEEN 0 AND 1000),
    expires INTEGER CHECK(expires>0),
    PRIMARY KEY(principal,deployment)
);
CREATE TABLE IF NOT EXISTS billing_identity_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    selector BLOB NOT NULL CHECK(length(selector)=32),
    coverage INTEGER NOT NULL CHECK(coverage IN (0,1)),
    revision BLOB NOT NULL CHECK(length(revision)=8),
    digest BLOB NOT NULL CHECK(length(digest)=32),
    PRIMARY KEY(principal,deployment,selector),
    FOREIGN KEY(principal,deployment) REFERENCES billing_summary_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS billing_coverage_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    revision BLOB NOT NULL CHECK(length(revision)=8),
    premium_until INTEGER, unresolved INTEGER NOT NULL CHECK(unresolved IN (0,1)),
    store INTEGER, reservation_end INTEGER, eligible INTEGER NOT NULL CHECK(eligible IN (0,1)),
    PRIMARY KEY(principal,deployment),
    FOREIGN KEY(principal,deployment) REFERENCES billing_summary_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS billing_sources_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 99),
    origin INTEGER NOT NULL, product TEXT NOT NULL, state INTEGER NOT NULL,
    covered_until INTEGER, renews INTEGER CHECK(renews IN (0,1)),
    PRIMARY KEY(principal,deployment,ordinal),
    FOREIGN KEY(principal,deployment) REFERENCES billing_coverage_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS billing_payments_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 999),
    payment TEXT NOT NULL, revision BLOB NOT NULL CHECK(length(revision)=8),
    origin INTEGER NOT NULL, product TEXT NOT NULL, state INTEGER NOT NULL,
    currency TEXT, units INTEGER, invoice TEXT, source TEXT, refund TEXT,
    PRIMARY KEY(principal,deployment,ordinal),
    UNIQUE(principal,deployment,payment),
    FOREIGN KEY(principal,deployment) REFERENCES billing_summary_v1 ON DELETE CASCADE
);

-- Older displays have no receipt. Never synthesize settlement from state.
-- Keep only comparison digests after withdrawal, not a displayable timestamp.
CREATE TABLE IF NOT EXISTS billing_occurrences_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    selector BLOB NOT NULL CHECK(length(selector)=32),
    digest BLOB NOT NULL CHECK(length(digest)=32),
    PRIMARY KEY(principal,deployment,selector),
    FOREIGN KEY(principal,deployment,selector) REFERENCES billing_identity_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS billing_receipts_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, payment TEXT NOT NULL,
    settled INTEGER NOT NULL CHECK(settled>0),
    PRIMARY KEY(principal,deployment,payment),
    FOREIGN KEY(principal,deployment,payment) REFERENCES billing_payments_v1(principal,deployment,payment)
        ON DELETE CASCADE
);
-- Current exact refund observations disappear with the displayed payments.
CREATE TABLE IF NOT EXISTS billing_refunds_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, payment TEXT NOT NULL,
    revision BLOB NOT NULL CHECK(length(revision)=8), state INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,payment),
    FOREIGN KEY(principal,deployment,payment) REFERENCES billing_payments_v1(principal,deployment,payment)
        ON DELETE CASCADE
);
-- Only verified neutral request IDs are retained for another exact read.
CREATE TABLE IF NOT EXISTS billing_watches_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    payment TEXT NOT NULL CHECK(length(CAST(payment AS BLOB)) BETWEEN 1 AND 256),
    PRIMARY KEY(principal,deployment,payment),
    FOREIGN KEY(principal,deployment) REFERENCES billing_summary_v1 ON DELETE CASCADE
);
-- A refund cannot move to a different payment, even at a higher revision.
-- Keep selector pairs, not raw IDs, after an exact watch is retired.
CREATE TABLE IF NOT EXISTS billing_links_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    payment BLOB NOT NULL CHECK(length(payment)=32),
    refund BLOB NOT NULL CHECK(length(refund)=32),
    PRIMARY KEY(principal,deployment,payment),
    UNIQUE(principal,deployment,refund),
    FOREIGN KEY(principal,deployment,payment) REFERENCES billing_identity_v1 ON DELETE CASCADE,
    FOREIGN KEY(principal,deployment,refund) REFERENCES billing_identity_v1 ON DELETE CASCADE
);

-- This clock participates in observation only, never in dialog pagination.
CREATE TRIGGER IF NOT EXISTS billing_notify_v1 AFTER UPDATE OF version ON billing_summary_v1
WHEN OLD.version<>NEW.version BEGIN
    INSERT INTO display_revisions_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS billing_hide_v1 AFTER UPDATE OF sources,payments ON billing_summary_v1
WHEN NEW.sources IS NULL OR NEW.payments IS NULL BEGIN
    DELETE FROM billing_coverage_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment
        AND NEW.sources IS NULL;
    DELETE FROM billing_payments_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment
        AND NEW.payments IS NULL;
    UPDATE billing_summary_v1 SET runtime=NULL,session=NULL,generation=NULL
        WHERE principal=NEW.principal AND deployment=NEW.deployment
        AND NEW.sources IS NULL AND NEW.payments IS NULL;
END;
CREATE TRIGGER IF NOT EXISTS billing_cut_v1 AFTER INSERT ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE billing_summary_v1 SET epoch=epoch+1,
        version=version+(sources IS NOT NULL OR payments IS NOT NULL),
        sources=NULL,payments=NULL,expires=NULL
        WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS billing_reset_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE billing_summary_v1 SET epoch=epoch+1,
        version=version+(OLD.pending<>1 AND (sources IS NOT NULL OR payments IS NOT NULL)),
        sources=NULL,payments=NULL,expires=NULL
        WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS billing_release_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN OLD.pending=1 AND NEW.pending<>1 BEGIN
    UPDATE billing_summary_v1 SET version=version+1
        WHERE principal=NEW.principal AND deployment=NEW.deployment
        AND (sources IS NOT NULL OR payments IS NOT NULL);
END;
