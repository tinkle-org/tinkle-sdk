-- Keep the original five-column intent and its scoped erasure. Existing
-- history intents predate progress tracking and have no known count.
CREATE TABLE IF NOT EXISTS history_deletion_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL, slot TEXT NOT NULL,
    processed BLOB CHECK(processed IS NULL OR (typeof(processed)='blob' AND length(processed)=8)),
    state TEXT NOT NULL CHECK(state IN ('pending','completed','rejected')),
    CHECK(state <> 'completed' OR processed IS NOT NULL),
    PRIMARY KEY(principal,source,slot),
    FOREIGN KEY(principal,source,slot) REFERENCES community_intent_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS history_deletion_started AFTER INSERT ON community_intent_v1
WHEN NEW.slot GLOB 'history/*' BEGIN
    INSERT INTO history_deletion_v1 VALUES(NEW.principal,NEW.source,NEW.slot,NULL,'pending');
END;
CREATE TRIGGER IF NOT EXISTS history_deletion_insert AFTER INSERT ON history_deletion_v1 BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS history_deletion_progress AFTER UPDATE ON history_deletion_v1
WHEN OLD.state <> NEW.state OR OLD.processed IS NOT NEW.processed BEGIN
    INSERT INTO chat_revisions VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
INSERT INTO history_deletion_v1
    SELECT principal,source,slot,NULL,'pending' FROM community_intent_v1 WHERE slot GLOB 'history/*'
    ON CONFLICT(principal,source,slot) DO NOTHING;
