-- A missing projection for a winning body is durable repair demand. A NULL
-- projection records a checked but undisclosed list, never a known empty list.
CREATE TABLE IF NOT EXISTS participant_pages(
    principal TEXT NOT NULL, target TEXT NOT NULL, message_id INTEGER NOT NULL,
    deployment TEXT NOT NULL, body_revision INTEGER NOT NULL CHECK(body_revision>0),
    checked INTEGER NOT NULL, projection BLOB CHECK(length(projection)<=2097152),
    PRIMARY KEY(principal,target,message_id,deployment),
    FOREIGN KEY(principal,target,message_id) REFERENCES messages ON DELETE CASCADE
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS participants_changed AFTER UPDATE ON messages
WHEN OLD.proto IS NOT NEW.proto OR OLD.body_revision IS NOT NEW.body_revision
    OR OLD.from_id IS NOT NEW.from_id OR OLD.accept_seq IS NOT NEW.accept_seq BEGIN
    DELETE FROM participant_pages WHERE principal=OLD.principal AND target=OLD.conversation_key
        AND message_id=OLD.message_id;
END;
CREATE TRIGGER IF NOT EXISTS participants_lost AFTER INSERT ON conversation_quarantine BEGIN
    DELETE FROM participant_pages WHERE principal=NEW.principal AND target=NEW.target;
END;
CREATE TRIGGER IF NOT EXISTS participants_retired AFTER UPDATE OF valid,generation ON stream_state
WHEN NEW.valid=0 OR OLD.generation IS NOT NEW.generation BEGIN
    DELETE FROM participant_pages WHERE principal=OLD.principal AND target=OLD.stream;
END;
CREATE TRIGGER IF NOT EXISTS participants_removed AFTER DELETE ON stream_state BEGIN
    DELETE FROM participant_pages WHERE principal=OLD.principal AND target=OLD.stream;
END;
CREATE TRIGGER IF NOT EXISTS participants_tombstoned AFTER INSERT ON message_tombstones BEGIN
    DELETE FROM participant_pages WHERE principal=NEW.principal AND target=NEW.conversation_key
        AND message_id=NEW.message_id;
END;
