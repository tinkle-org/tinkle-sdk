-- A new request replaces the claim, not the obligation. Never replay an acknowledgment.
CREATE TABLE IF NOT EXISTS unread_work(
    id INTEGER PRIMARY KEY AUTOINCREMENT, principal TEXT NOT NULL, deployment TEXT NOT NULL,
    target TEXT NOT NULL, root INTEGER NOT NULL CHECK(root>=0),
    kind TEXT NOT NULL CHECK(kind IN ('markers','mentions','reactions')),
    UNIQUE(principal,deployment,target,root,kind));
CREATE INDEX IF NOT EXISTS unread_next ON unread_work(principal,deployment,id);

CREATE TABLE IF NOT EXISTS chat_unread(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('mentions','reactions')),
    total INTEGER NOT NULL CHECK(total BETWEEN 0 AND 8192),
    PRIMARY KEY(principal,deployment,target,kind));
CREATE TABLE IF NOT EXISTS chat_unread_items(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, target TEXT NOT NULL,
    kind TEXT NOT NULL, message_id INTEGER NOT NULL CHECK(message_id>0),
    PRIMARY KEY(principal,deployment,target,kind,message_id),
    FOREIGN KEY(principal,deployment,target,kind) REFERENCES chat_unread ON DELETE CASCADE);
CREATE INDEX IF NOT EXISTS chat_unread_member ON chat_unread_items(principal,target,message_id);
CREATE TRIGGER IF NOT EXISTS chat_unread_eviction AFTER DELETE ON messages BEGIN
    DELETE FROM chat_unread WHERE (principal,deployment,target,kind) IN (
        SELECT principal,deployment,target,kind FROM chat_unread_items
        WHERE principal=OLD.principal AND target=OLD.conversation_key AND message_id=OLD.message_id);
END;
CREATE TRIGGER IF NOT EXISTS unread_withdrawal AFTER INSERT ON conversation_quarantine BEGIN
    DELETE FROM chat_unread WHERE principal=NEW.principal AND target=NEW.target;
    DELETE FROM recipient_threads_v1 WHERE principal=NEW.principal AND target=NEW.target;
END;
CREATE TRIGGER IF NOT EXISTS unread_generation AFTER UPDATE OF valid,generation ON stream_state
WHEN OLD.generation IS NOT NEW.generation OR NEW.valid=0 BEGIN
    DELETE FROM chat_unread WHERE principal=OLD.principal AND target=OLD.stream;
    DELETE FROM recipient_threads_v1 WHERE principal=OLD.principal AND target=OLD.stream;
END;
