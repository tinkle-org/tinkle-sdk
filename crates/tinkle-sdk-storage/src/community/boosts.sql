-- Pending changes share the boost display clock, not dialog pagination.
CREATE TRIGGER IF NOT EXISTS boost_started AFTER INSERT ON community_intent_v1
WHEN NEW.slot='boost' BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS boost_settled AFTER DELETE ON community_intent_v1
WHEN OLD.slot='boost' BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(OLD.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
-- Only the pre-dispatch inventory can identify the old room. Older pending
-- commands have no origin; never backfill them from a later inventory.
CREATE TABLE IF NOT EXISTS boost_origin_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL, slot TEXT NOT NULL CHECK(slot='boost'),
    channel INTEGER NOT NULL CHECK(channel IN (0,1)), room INTEGER CHECK(room>0),
    expires INTEGER NOT NULL CHECK(expires>0),
    PRIMARY KEY(principal,source,slot),
    FOREIGN KEY(principal,source,slot) REFERENCES community_intent_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS boost_repair_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL,
    channel INTEGER NOT NULL CHECK(channel IN (0,1)), room INTEGER NOT NULL CHECK(room>0),
    uuid TEXT NOT NULL, turn INTEGER NOT NULL DEFAULT 0, sweep INTEGER,
    PRIMARY KEY(principal,source,channel,room));
CREATE INDEX IF NOT EXISTS boost_repair_order_v1 ON boost_repair_v1(principal,source,turn,channel,room);
-- Keep only comparison evidence after an authorized read, never an access grant.
CREATE TABLE IF NOT EXISTS boost_evidence_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL,
    selector BLOB NOT NULL CHECK(length(selector)=32),
    revision BLOB NOT NULL CHECK(length(revision)=8),
    digest BLOB NOT NULL CHECK(length(digest)=32),
    PRIMARY KEY(principal,source,selector));

-- Hints can raise either floor without identifying the corresponding snapshot.
-- Keep the last verified pair and its identity even when it is no longer visible.
CREATE TABLE IF NOT EXISTS boost_inventory_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL,
    generation INTEGER NOT NULL DEFAULT 1 CHECK(typeof(generation)='integer' AND generation>0),
    floor BLOB NOT NULL CHECK(typeof(floor)='blob' AND length(floor)=8),
    coverage_floor BLOB NOT NULL CHECK(typeof(coverage_floor)='blob' AND length(coverage_floor)=8),
    revision BLOB CHECK(revision IS NULL OR (typeof(revision)='blob' AND length(revision)=8 AND revision>zeroblob(8))),
    coverage BLOB CHECK(coverage IS NULL OR (typeof(coverage)='blob' AND length(coverage)=8 AND coverage>zeroblob(8))),
    expires INTEGER CHECK(expires IS NULL OR (typeof(expires)='integer' AND expires>0)),
    channel INTEGER NOT NULL DEFAULT 0 CHECK(channel IN (0,1)),
    room INTEGER CHECK(room IS NULL OR (typeof(room)='integer' AND room>0)),
    visible INTEGER NOT NULL DEFAULT 0 CHECK(visible IN (0,1)),
    CHECK((revision IS NULL)=(coverage IS NULL)),
    CHECK(revision<=floor AND coverage<=coverage_floor),
    CHECK(expires IS NULL OR revision IS NOT NULL),
    CHECK(room IS NULL OR expires IS NOT NULL),
    CHECK(channel=0 OR room IS NOT NULL),
    CHECK(visible=0 OR (revision IS NOT NULL AND revision=floor AND coverage=coverage_floor)),
    PRIMARY KEY(principal,source));
CREATE INDEX IF NOT EXISTS boost_inventory_expiry ON boost_inventory_v1(principal,expires)
    WHERE visible=1 AND expires IS NOT NULL;
CREATE TRIGGER IF NOT EXISTS boost_inventory_publish AFTER INSERT ON boost_inventory_v1
WHEN NEW.visible=1 BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS boost_inventory_change AFTER UPDATE ON boost_inventory_v1
WHEN OLD.visible<>NEW.visible OR (NEW.visible=1 AND
    (OLD.revision IS NOT NEW.revision OR OLD.coverage IS NOT NEW.coverage)) BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
-- A connection predating this projection can still reset or clear the owner.
CREATE TRIGGER IF NOT EXISTS boost_inventory_reset_insert AFTER INSERT ON projection_generations
BEGIN UPDATE boost_inventory_v1 SET visible=0 WHERE principal=NEW.principal AND visible=1; END;
CREATE TRIGGER IF NOT EXISTS boost_inventory_reset_update AFTER UPDATE OF generation ON projection_generations
WHEN OLD.generation<>NEW.generation
BEGIN UPDATE boost_inventory_v1 SET visible=0 WHERE principal=NEW.principal AND visible=1; END;
CREATE TRIGGER IF NOT EXISTS boost_inventory_clear_insert AFTER INSERT ON cache_incarnations
BEGIN DELETE FROM boost_inventory_v1 WHERE principal=NEW.principal; END;
CREATE TRIGGER IF NOT EXISTS boost_inventory_clear_update AFTER UPDATE OF incarnation ON cache_incarnations
WHEN OLD.incarnation<>NEW.incarnation
BEGIN DELETE FROM boost_inventory_v1 WHERE principal=NEW.principal; END;

-- A source-wide withdrawal also fences reads for rooms that have no row yet.
CREATE TABLE IF NOT EXISTS boost_status_epoch_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0),
    PRIMARY KEY(principal,source));
-- A NULL lease hides the snapshot, not its comparison evidence. Hints may
-- establish a floor before the first read or advance it past the last read.
CREATE TABLE IF NOT EXISTS boost_status_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL,
    channel INTEGER NOT NULL CHECK(channel IN (0,1)),
    room INTEGER NOT NULL CHECK(typeof(room)='integer' AND room>0),
    generation INTEGER NOT NULL DEFAULT 1 CHECK(typeof(generation)='integer' AND generation>0),
    floor BLOB NOT NULL CHECK(typeof(floor)='blob' AND length(floor)=8),
    revision BLOB CHECK(revision IS NULL OR (typeof(revision)='blob' AND length(revision)=8 AND revision>zeroblob(8))),
    active_count BLOB CHECK(active_count IS NULL OR (typeof(active_count)='blob' AND length(active_count)=8)),
    pin_limit INTEGER CHECK(pin_limit IS NULL OR (typeof(pin_limit)='integer' AND pin_limit BETWEEN 1 AND 4294967295)),
    stream_generation BLOB CHECK(stream_generation IS NULL OR (typeof(stream_generation)='blob' AND length(stream_generation)=8)),
    expires INTEGER CHECK(expires IS NULL OR (typeof(expires)='integer' AND expires>0)),
    lease BLOB CHECK(lease IS NULL OR (typeof(lease)='blob' AND length(lease)=16)),
    CHECK((revision IS NULL)=(active_count IS NULL)),
    CHECK((revision IS NULL)=(pin_limit IS NULL)),
    CHECK((revision IS NULL)=(stream_generation IS NULL)),
    CHECK((revision IS NULL)=(expires IS NULL)),
    CHECK(revision<=floor),
    CHECK(lease IS NULL OR (revision IS NOT NULL AND revision=floor)),
    PRIMARY KEY(principal,source,channel,room));
CREATE INDEX IF NOT EXISTS boost_status_expiry ON boost_status_v1(principal,expires)
    WHERE lease IS NOT NULL;
CREATE TRIGGER IF NOT EXISTS boost_status_publish AFTER INSERT ON boost_status_v1
WHEN NEW.lease IS NOT NULL BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS boost_status_change AFTER UPDATE ON boost_status_v1
WHEN OLD.lease IS NOT NEW.lease OR (NEW.lease IS NOT NULL AND
    (OLD.revision IS NOT NEW.revision OR OLD.stream_generation IS NOT NEW.stream_generation
     OR (OLD.expires<=unixepoch() AND NEW.expires>unixepoch()))) BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS boost_status_reset_insert AFTER INSERT ON projection_generations
BEGIN UPDATE boost_status_v1 SET lease=NULL WHERE principal=NEW.principal AND lease IS NOT NULL; END;
CREATE TRIGGER IF NOT EXISTS boost_status_reset_update AFTER UPDATE OF generation ON projection_generations
WHEN OLD.generation<>NEW.generation
BEGIN UPDATE boost_status_v1 SET lease=NULL WHERE principal=NEW.principal AND lease IS NOT NULL; END;
CREATE TRIGGER IF NOT EXISTS boost_status_clear_insert AFTER INSERT ON cache_incarnations
BEGIN
    DELETE FROM boost_status_v1 WHERE principal=NEW.principal;
    DELETE FROM boost_status_epoch_v1 WHERE principal=NEW.principal;
END;
CREATE TRIGGER IF NOT EXISTS boost_status_clear_update AFTER UPDATE OF incarnation ON cache_incarnations
WHEN OLD.incarnation<>NEW.incarnation
BEGIN
    DELETE FROM boost_status_v1 WHERE principal=NEW.principal;
    DELETE FROM boost_status_epoch_v1 WHERE principal=NEW.principal;
END;

-- Register the pending socket even before the first result. A different
-- socket can start a read without inheriting or clearing the published grant.
-- The page, opaque token and exact lookup live only in the owning Storage.
CREATE TABLE IF NOT EXISTS boost_contributors_v1(
    principal TEXT NOT NULL, source TEXT NOT NULL,
    channel INTEGER NOT NULL CHECK(channel IN (0,1)), room INTEGER NOT NULL CHECK(room>0),
    generation INTEGER NOT NULL DEFAULT 1 CHECK(typeof(generation)='integer' AND generation>0),
    pending BLOB CHECK(pending IS NULL OR length(pending)=16),
    published INTEGER CHECK(published IS NULL OR published BETWEEN 1 AND generation),
    lease BLOB CHECK(lease IS NULL OR length(lease)=16),
    revision BLOB CHECK(revision IS NULL OR (typeof(revision)='blob' AND length(revision)=8 AND revision>zeroblob(8))),
    expires INTEGER CHECK(expires IS NULL OR (typeof(expires)='integer' AND expires>0)),
    CHECK((lease IS NULL)=(published IS NULL)),
    CHECK((lease IS NULL)=(expires IS NULL)),
    CHECK(lease IS NULL OR revision IS NOT NULL),
    PRIMARY KEY(principal,source,channel,room));
CREATE INDEX IF NOT EXISTS boost_contributors_expiry ON boost_contributors_v1(principal,expires)
    WHERE lease IS NOT NULL;
CREATE TRIGGER IF NOT EXISTS boost_contributors_change AFTER UPDATE OF published ON boost_contributors_v1
WHEN OLD.published IS NOT NEW.published BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
-- Higher room evidence invalidates identities even if no total was visible.
-- A same-revision repair does not renew either grant. Passive expiry of a
-- total (lease -> NULL) is not a denial of independently authorized reads.
CREATE TRIGGER IF NOT EXISTS boost_contributors_status AFTER UPDATE OF floor,lease ON boost_status_v1
WHEN NEW.floor>OLD.floor OR
    (OLD.lease IS NOT NULL AND NEW.lease IS NOT NULL AND OLD.lease<>NEW.lease) BEGIN
    UPDATE boost_contributors_v1 SET published=NULL,lease=NULL,expires=NULL
    WHERE principal=NEW.principal AND source=NEW.source AND channel=NEW.channel AND room=NEW.room
      AND lease IS NOT NULL AND (revision<NEW.floor OR
        (lease=OLD.lease AND OLD.lease<>NEW.lease));
END;
-- Invalidate the grant and outstanding reads even if a previously invalid
-- stream is reinstalled before the next local query.
CREATE TRIGGER IF NOT EXISTS boost_contributors_stream_insert AFTER INSERT ON stream_state
WHEN NEW.valid=0 AND NEW.stream GLOB 'target:room:*' BEGIN
    UPDATE boost_contributors_v1 SET generation=generation+1,pending=NULL,published=NULL,lease=NULL,expires=NULL
    WHERE principal=NEW.principal AND 'target:room:'||room=NEW.stream;
END;
CREATE TRIGGER IF NOT EXISTS boost_contributors_stream_update AFTER UPDATE OF valid,generation ON stream_state
WHEN (NEW.valid=0 OR OLD.generation<>NEW.generation) AND NEW.stream GLOB 'target:room:*' BEGIN
    UPDATE boost_contributors_v1 SET generation=generation+1,pending=NULL,published=NULL,lease=NULL,expires=NULL
    WHERE principal=NEW.principal AND 'target:room:'||room=NEW.stream;
END;
CREATE TRIGGER IF NOT EXISTS boost_contributors_reset_insert AFTER INSERT ON projection_generations
BEGIN DELETE FROM boost_contributors_v1 WHERE principal=NEW.principal; END;
CREATE TRIGGER IF NOT EXISTS boost_contributors_reset_update AFTER UPDATE OF generation ON projection_generations
WHEN OLD.generation<>NEW.generation
BEGIN DELETE FROM boost_contributors_v1 WHERE principal=NEW.principal; END;
CREATE TRIGGER IF NOT EXISTS boost_contributors_clear_insert AFTER INSERT ON cache_incarnations
BEGIN DELETE FROM boost_contributors_v1 WHERE principal=NEW.principal; END;
CREATE TRIGGER IF NOT EXISTS boost_contributors_clear_update AFTER UPDATE OF incarnation ON cache_incarnations
WHEN OLD.incarnation<>NEW.incarnation
BEGIN DELETE FROM boost_contributors_v1 WHERE principal=NEW.principal; END;
