-- A reply can arrive before its root. Only the reply itself is a required parent.
CREATE TABLE IF NOT EXISTS message_facts (
    principal TEXT NOT NULL,
    conversation_key TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    thread_root_id INTEGER CHECK(thread_root_id > 0),
    sent_secs INTEGER,
    sent_nanos INTEGER CHECK(sent_nanos BETWEEN 0 AND 999999999),
    CHECK ((sent_secs IS NULL) = (sent_nanos IS NULL)),
    PRIMARY KEY (principal, conversation_key, message_id),
    FOREIGN KEY (principal, conversation_key, message_id)
        REFERENCES messages(principal, conversation_key, message_id) ON DELETE CASCADE
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS thread_members
    ON message_facts(principal, conversation_key, thread_root_id)
    WHERE thread_root_id IS NOT NULL;

CREATE TRIGGER IF NOT EXISTS recipient_thread_membership AFTER UPDATE OF thread_root_id ON message_facts
WHEN OLD.thread_root_id IS NOT NEW.thread_root_id BEGIN
    DELETE FROM recipient_threads_v1 WHERE principal=OLD.principal AND target=OLD.conversation_key
        AND (root=OLD.message_id OR inbox=OLD.message_id OR outbox=OLD.message_id);
END;

CREATE TRIGGER IF NOT EXISTS thread_unread_membership AFTER UPDATE OF thread_root_id ON message_facts
WHEN OLD.thread_root_id IS NOT NEW.thread_root_id BEGIN
    DELETE FROM recipient_thread_unread_v1 WHERE (principal,deployment,target,root,kind) IN (
        SELECT principal,deployment,target,root,kind FROM recipient_thread_unread_items_v1
        WHERE principal=OLD.principal AND target=OLD.conversation_key AND message_id=OLD.message_id);
END;

-- Bounds and terminal describe one response, not the interval between its endpoints.
-- Only the head (anchor zero) carries a verified prefix, extended one page at a time.
CREATE TABLE IF NOT EXISTS history_pages (
    principal TEXT NOT NULL,
    conversation_key TEXT NOT NULL,
    anchor INTEGER NOT NULL CHECK(anchor >= 0),
    oldest INTEGER,
    newest INTEGER,
    terminal INTEGER NOT NULL CHECK(terminal IN (0,1)),
    scan INTEGER NOT NULL,
    covered_oldest INTEGER CHECK(covered_oldest > 0 AND covered_oldest <= oldest),
    next_anchor INTEGER CHECK(next_anchor > 0),
    complete INTEGER NOT NULL DEFAULT 0 CHECK(complete IN (0,1)),
    reported_count INTEGER CHECK(reported_count > 0),
    CHECK (anchor = 0 OR (covered_oldest IS NULL AND next_anchor IS NULL AND complete = 0)),
    CHECK (next_anchor IS NULL OR (covered_oldest IS NOT NULL AND complete = 0)),
    CHECK (complete = 0 OR covered_oldest IS NOT NULL OR (terminal = 1 AND oldest IS NULL)),
    CHECK ((oldest IS NULL) = (newest IS NULL)),
    CHECK (oldest > 0 AND newest >= oldest),
    PRIMARY KEY (principal, conversation_key, anchor),
    FOREIGN KEY (principal, conversation_key)
        REFERENCES stream_state(principal, stream) ON DELETE CASCADE
) WITHOUT ROWID;

-- Complement the positive-position search index for legacy rows without an order.
CREATE INDEX IF NOT EXISTS history_unordered ON messages(principal, conversation_key)
    WHERE accept_seq IS NULL OR accept_seq <= 0 OR message_id <= 0;

CREATE TRIGGER IF NOT EXISTS history_retired AFTER UPDATE OF generation, valid ON stream_state
WHEN OLD.generation <> NEW.generation OR NEW.valid = 0 BEGIN
    DELETE FROM history_pages WHERE principal = NEW.principal AND conversation_key = NEW.stream;
END;

CREATE TRIGGER IF NOT EXISTS history_evicted AFTER DELETE ON messages BEGIN
    DELETE FROM history_pages WHERE principal = OLD.principal AND conversation_key = OLD.conversation_key;
END;

CREATE TRIGGER IF NOT EXISTS history_new_head AFTER INSERT ON messages BEGIN
    DELETE FROM history_pages WHERE principal = NEW.principal AND conversation_key = NEW.conversation_key
        AND anchor = 0 AND (complete OR newest IS NULL OR NEW.accept_seq IS NULL
            OR NEW.accept_seq <= 0 OR NEW.accept_seq >= coalesce(covered_oldest,oldest));
END;

-- An authoritative head can arrive without a body. Compare exact identity at
-- the verified newest position, not numeric ID order. Zero agrees only with empty.
CREATE TRIGGER IF NOT EXISTS history_dialog_insert AFTER INSERT ON dialogs
WHEN NEW.origin_stream = '' BEGIN
    DELETE FROM history_pages WHERE principal = NEW.principal AND anchor = 0
        AND conversation_key = 'target:' || CASE NEW.peer_kind WHEN 'chat' THEN 'room' ELSE NEW.peer_kind END || ':' || NEW.peer_id
        AND NEW.top_message IS NOT coalesce((SELECT m.message_id FROM messages m
            WHERE m.principal = NEW.principal AND m.conversation_key = history_pages.conversation_key
            AND m.accept_seq = history_pages.newest AND m.accept_seq > 0 AND m.message_id > 0), 0);
END;

CREATE TRIGGER IF NOT EXISTS history_dialog_update AFTER UPDATE OF top_message, origin_stream ON dialogs
WHEN NEW.origin_stream = '' BEGIN
    DELETE FROM history_pages WHERE principal = NEW.principal AND anchor = 0
        AND conversation_key = 'target:' || CASE NEW.peer_kind WHEN 'chat' THEN 'room' ELSE NEW.peer_kind END || ':' || NEW.peer_id
        AND NEW.top_message IS NOT coalesce((SELECT m.message_id FROM messages m
            WHERE m.principal = NEW.principal AND m.conversation_key = history_pages.conversation_key
            AND m.accept_seq = history_pages.newest AND m.accept_seq > 0 AND m.message_id > 0), 0);
END;

CREATE TRIGGER IF NOT EXISTS history_ineligible AFTER UPDATE OF sent_secs ON message_facts
WHEN OLD.sent_secs IS NOT NULL AND NEW.sent_secs IS NULL BEGIN
    DELETE FROM history_pages WHERE principal = OLD.principal AND conversation_key = OLD.conversation_key;
END;

CREATE TRIGGER IF NOT EXISTS history_repositioned AFTER UPDATE OF accept_seq ON messages
WHEN OLD.accept_seq IS NOT NEW.accept_seq BEGIN
    DELETE FROM history_pages WHERE principal = OLD.principal AND conversation_key = OLD.conversation_key;
END;

-- Keep heads with undisclosed previews. A canonical room shadows its alias before LIMIT.
CREATE VIEW IF NOT EXISTS visible_dialog_heads AS
WITH heads AS (
    SELECT rowid AS rid, *, CASE peer_kind WHEN 'chat' THEN 'room' ELSE peer_kind END AS kind
    FROM dialogs
)
SELECT d.*, 'target:' || d.kind || ':' || d.peer_id AS target, f.sent_secs, f.sent_nanos
FROM heads d LEFT JOIN message_facts f ON f.principal = d.principal
    AND f.conversation_key = 'target:' || d.kind || ':' || d.peer_id AND f.message_id = d.top_message
WHERE NOT EXISTS (SELECT 1 FROM dialog_absences a WHERE a.principal = d.principal
    AND a.peer_id = d.peer_id AND (a.peer_kind = d.kind OR (d.kind = 'room' AND a.peer_kind = 'chat')))
AND NOT (d.peer_kind = 'chat' AND EXISTS (SELECT 1 FROM dialogs r
    WHERE r.principal = d.principal AND r.peer_kind = 'room' AND r.peer_id = d.peer_id))
AND NOT EXISTS (SELECT 1 FROM message_tombstones t WHERE t.principal = d.principal
    AND t.conversation_key = 'target:' || d.kind || ':' || d.peer_id AND t.message_id = d.top_message)
AND NOT EXISTS (SELECT 1 FROM conversation_quarantine q WHERE q.principal = d.principal
    AND q.target = 'target:' || d.kind || ':' || d.peer_id);
