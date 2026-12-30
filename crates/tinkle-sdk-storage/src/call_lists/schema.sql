CREATE TABLE IF NOT EXISTS call_lists_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, account TEXT NOT NULL,
    database_id TEXT NOT NULL, cache INTEGER NOT NULL,
    history_epoch INTEGER NOT NULL DEFAULT 0 CHECK(typeof(history_epoch)='integer'),
    active_epoch INTEGER NOT NULL DEFAULT 0 CHECK(typeof(active_epoch)='integer'),
    version INTEGER NOT NULL DEFAULT 0 CHECK(typeof(version)='integer'),
    history_count INTEGER CHECK(history_count BETWEEN 0 AND 1000),
    active_count INTEGER CHECK(active_count BETWEEN 0 AND 100),
    session BLOB CHECK(length(session)=16),
    observed_ms INTEGER NOT NULL DEFAULT 0,
    CHECK((session IS NULL)=(active_count IS NULL)),
    PRIMARY KEY(principal,deployment)
);
CREATE TABLE IF NOT EXISTS call_history_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, ordinal INTEGER NOT NULL,
    grouped INTEGER NOT NULL, id INTEGER NOT NULL, peer INTEGER NOT NULL,
    event TEXT NOT NULL, ended INTEGER NOT NULL, duration INTEGER,
    PRIMARY KEY(principal,deployment,grouped,id),
    UNIQUE(principal,deployment,ordinal),
    FOREIGN KEY(principal,deployment) REFERENCES call_lists_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS call_active_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, ordinal INTEGER NOT NULL,
    id INTEGER NOT NULL, peer INTEGER NOT NULL, incoming INTEGER NOT NULL,
    state TEXT NOT NULL, expires INTEGER, video INTEGER NOT NULL, relay INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,id),
    UNIQUE(principal,deployment,ordinal),
    FOREIGN KEY(principal,deployment) REFERENCES call_lists_v1 ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS call_removed_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, grouped INTEGER NOT NULL, id INTEGER NOT NULL,
    PRIMARY KEY(principal,deployment,grouped,id),
    FOREIGN KEY(principal,deployment) REFERENCES call_lists_v1 ON DELETE CASCADE
);
-- Recipient reads can precede the first display sweep. Neither reset nor
-- retirement of a session may discard their unsigned comparison floors.
CREATE TABLE IF NOT EXISTS call_direct_floors_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, id INTEGER NOT NULL CHECK(id>0),
    revision BLOB, binding BLOB, digest BLOB, phase INTEGER,
    ended INTEGER NOT NULL CHECK(ended IN (0,1)),
    CHECK((revision IS NULL AND ended=1 AND phase IS NULL AND binding IS NULL AND digest IS NULL)
          OR (typeof(revision)='blob' AND length(revision)=8 AND revision<>zeroblob(8)
              AND length(binding)=32 AND length(digest)=32 AND phase BETWEEN 1 AND 4)),
    PRIMARY KEY(principal,deployment,id)
);

-- Recreate the revision writer after a legacy chat-clock rename.
DROP TRIGGER IF EXISTS call_list_revision_v1;
DROP TRIGGER IF EXISTS call_list_logout_v1;
CREATE TRIGGER call_list_revision_v1 AFTER UPDATE OF version ON call_lists_v1
WHEN OLD.version<>NEW.version BEGIN
    INSERT INTO display_revisions_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS call_list_logout_v1 BEFORE DELETE ON call_lists_v1
WHEN OLD.history_count IS NOT NULL OR OLD.active_count IS NOT NULL BEGIN
    INSERT INTO display_revisions_v1 VALUES(OLD.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS call_list_hidden_v1 AFTER UPDATE OF history_count,active_count ON call_lists_v1
BEGIN
    DELETE FROM call_history_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment
        AND NEW.history_count IS NULL;
    DELETE FROM call_active_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment
        AND NEW.active_count IS NULL;
END;
CREATE TRIGGER IF NOT EXISTS call_list_cut_v1 AFTER INSERT ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE call_lists_v1 SET history_epoch=history_epoch+1,active_epoch=active_epoch+1,
        version=version+(history_count IS NOT NULL OR active_count IS NOT NULL),
        history_count=NULL,active_count=NULL,session=NULL
        WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS call_list_reset_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 AND OLD.pending<>1 BEGIN
    UPDATE call_lists_v1 SET history_epoch=history_epoch+1,active_epoch=active_epoch+1,
        version=version+(history_count IS NOT NULL OR active_count IS NOT NULL),
        history_count=NULL,active_count=NULL,session=NULL
        WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;
CREATE TRIGGER IF NOT EXISTS call_list_rebuilt_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN OLD.pending=1 AND NEW.pending<>1 BEGIN
    UPDATE call_lists_v1 SET version=version+1 WHERE principal=NEW.principal
        AND deployment=NEW.deployment AND (history_count IS NOT NULL OR active_count IS NOT NULL);
END;
