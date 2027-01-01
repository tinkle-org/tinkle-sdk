-- Only this open connection can use its session's observation. A checkpoint
-- or a reopened database never grants a fresh viewer lease.
CREATE TEMP TABLE IF NOT EXISTS daily_runtime_v1(id BLOB NOT NULL);
INSERT INTO temp.daily_runtime_v1 SELECT randomblob(16)
    WHERE NOT EXISTS(SELECT 1 FROM temp.daily_runtime_v1);

CREATE TABLE IF NOT EXISTS daily_tray_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, account TEXT NOT NULL,
    database_id TEXT NOT NULL, cache INTEGER NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 0 CHECK(typeof(epoch)='integer' AND epoch>=0),
    version INTEGER NOT NULL DEFAULT 0 CHECK(typeof(version)='integer' AND version>=0),
    observed_ms INTEGER NOT NULL DEFAULT 0,
    runtime BLOB CHECK(length(runtime)=16), session BLOB CHECK(length(session)=16),
    size INTEGER CHECK(size BETWEEN 0 AND 1000),
    CHECK((session IS NULL)=(size IS NULL) AND (runtime IS NULL)=(size IS NULL)),
    PRIMARY KEY(principal,deployment)
);
CREATE TABLE IF NOT EXISTS daily_badges_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 999),
    author INTEGER NOT NULL CHECK(author>0), unseen INTEGER NOT NULL CHECK(unseen IN (0,1)),
    expires INTEGER NOT NULL CHECK(expires>0),
    PRIMARY KEY(principal,deployment,ordinal),
    UNIQUE(principal,deployment,author),
    FOREIGN KEY(principal,deployment) REFERENCES daily_tray_v1 ON DELETE CASCADE
);

-- The chat clock may have been renamed during a legacy migration.
DROP TRIGGER IF EXISTS daily_tray_revision_v1;
DROP TRIGGER IF EXISTS daily_tray_logout_v1;
CREATE TRIGGER daily_tray_revision_v1 AFTER UPDATE OF version ON daily_tray_v1
WHEN OLD.version<>NEW.version BEGIN
    INSERT INTO display_revisions_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER daily_tray_logout_v1 BEFORE DELETE ON daily_tray_v1
WHEN OLD.size IS NOT NULL BEGIN
    INSERT INTO display_revisions_v1 VALUES(OLD.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS daily_tray_hidden_v1 AFTER UPDATE OF size ON daily_tray_v1
WHEN NEW.size IS NULL BEGIN
    DELETE FROM daily_badges_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS daily_tray_cut_v1 AFTER INSERT ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE daily_tray_v1 SET epoch=epoch+1,version=version+(size IS NOT NULL),
        session=NULL,runtime=NULL,size=NULL
        WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS daily_tray_reset_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE daily_tray_v1 SET epoch=epoch+1,version=version+(size IS NOT NULL AND OLD.pending<>1),
        session=NULL,runtime=NULL,size=NULL
        WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS daily_tray_ready_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN OLD.pending=1 AND NEW.pending<>1 BEGIN
    UPDATE daily_tray_v1 SET version=version+1 WHERE principal=NEW.principal
        AND deployment=NEW.deployment AND size IS NOT NULL;
END;

-- Complete traversals only. A profile and the contact feed may reference
-- the same exact body but never share membership or a continuation.
CREATE TABLE IF NOT EXISTS social_lists_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, collection TEXT NOT NULL,
    size INTEGER NOT NULL CHECK(size BETWEEN 0 AND 1000),
    runtime BLOB NOT NULL CHECK(length(runtime)=16), session BLOB NOT NULL CHECK(length(session)=16),
    post INTEGER NOT NULL CHECK(post IN (0,1)),
    PRIMARY KEY(principal,deployment,collection),
    FOREIGN KEY(principal,deployment) REFERENCES daily_tray_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS social_rows_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, collection TEXT NOT NULL,
    ordinal INTEGER NOT NULL, kind INTEGER NOT NULL, item INTEGER NOT NULL,
    revision BLOB NOT NULL CHECK(length(revision)=8), digest BLOB NOT NULL CHECK(length(digest)=32),
    body BLOB NOT NULL CHECK(length(body) BETWEEN 1 AND 262144),
    PRIMARY KEY(principal,deployment,collection,ordinal),
    UNIQUE(principal,deployment,collection,kind,item),
    FOREIGN KEY(principal,deployment,collection) REFERENCES social_lists_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS social_seen_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, item INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,item),
    FOREIGN KEY(principal,deployment) REFERENCES daily_tray_v1 ON DELETE CASCADE
);
CREATE TRIGGER IF NOT EXISTS social_session_v1 AFTER UPDATE OF session ON daily_tray_v1
WHEN NEW.session IS NULL OR NEW.session IS NOT OLD.session BEGIN
    -- Expiry advances observed_ms while withdrawing the tray. A saved Post
    -- does not expire with its Daily. Reset, logout and access loss clear both.
    DELETE FROM social_lists_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment
        AND NOT (post=1 AND NEW.session IS NULL AND NEW.observed_ms>OLD.observed_ms);
END;
