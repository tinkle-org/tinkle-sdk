-- Changes during discovery are checked against the disclosed set at exhaustion.
-- Retire completed evidence on membership, head, space or visibility changes.
CREATE TRIGGER IF NOT EXISTS dialog_added AFTER INSERT ON dialogs BEGIN
    DELETE FROM dialog_coverage WHERE principal=NEW.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_removed AFTER DELETE ON dialogs BEGIN
    DELETE FROM dialog_coverage WHERE principal=OLD.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_changed AFTER UPDATE ON dialogs
WHEN OLD.proto IS NOT NEW.proto OR OLD.top_message<>NEW.top_message OR OLD.space_id IS NOT NEW.space_id BEGIN
    DELETE FROM dialog_coverage WHERE principal=OLD.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_absent AFTER INSERT ON dialog_absences BEGIN
    DELETE FROM dialog_coverage WHERE principal=NEW.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_restored AFTER DELETE ON dialog_absences BEGIN
    DELETE FROM dialog_coverage WHERE principal=OLD.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_quarantined AFTER INSERT ON conversation_quarantine BEGIN
    DELETE FROM dialog_coverage WHERE principal=NEW.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_released AFTER DELETE ON conversation_quarantine BEGIN
    DELETE FROM dialog_coverage WHERE principal=OLD.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_retired AFTER UPDATE OF valid,generation ON stream_state
WHEN OLD.valid<>NEW.valid OR OLD.generation<>NEW.generation BEGIN
    DELETE FROM dialog_coverage WHERE principal=OLD.principal AND complete;
END;
CREATE TRIGGER IF NOT EXISTS dialog_tombstoned AFTER INSERT ON message_tombstones BEGIN
    DELETE FROM dialog_coverage WHERE principal=NEW.principal AND complete;
END;
