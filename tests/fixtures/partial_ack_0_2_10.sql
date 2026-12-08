BEGIN TRANSACTION;
CREATE TABLE activity (
    ref TEXT PRIMARY KEY,
    turn_started_at REAL,
    turn_ended_at REAL,
    last_activity_at REAL,
    last_tool TEXT NOT NULL DEFAULT '',
    tool_calls INTEGER NOT NULL DEFAULT 0,
    cleaned_at REAL,
    pending_notice TEXT NOT NULL DEFAULT ''
);
CREATE TABLE deliveries (
    id TEXT PRIMARY KEY,
    text TEXT NOT NULL
);
INSERT INTO "deliveries" VALUES('fixture-batch','');
CREATE TABLE launch (
    ref TEXT PRIMARY KEY,
    provider TEXT NOT NULL DEFAULT '',
    reasoning TEXT NOT NULL DEFAULT '',
    skills TEXT NOT NULL DEFAULT '[]'
);
INSERT INTO "launch" VALUES('W1','','','[]');
INSERT INTO "launch" VALUES('W2','','','[]');
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
INSERT INTO "meta" VALUES('schema_version','5');
CREATE TABLE outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    coordinator_sid TEXT NOT NULL,
    ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    due_at REAL NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    delivered_at REAL,
    dropped_at REAL,
    last_error TEXT NOT NULL DEFAULT ''
, report TEXT, resend_of INTEGER, delivery_id TEXT);
INSERT INTO "outbox" VALUES(1,'fixture-coordinator','W1','waiting','notice 0',1795015063.5588269,0.0,0,1795015063.5640829,NULL,'',NULL,NULL,'fixture-batch');
INSERT INTO "outbox" VALUES(2,'fixture-coordinator','W2','waiting','notice 1',1795015063.561482,1795015063.561482,0,NULL,NULL,'',NULL,NULL,'fixture-batch');
CREATE TABLE reports (
    ref TEXT PRIMARY KEY,
    settled TEXT,
    reply_pending INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE seen (
    coordinator_sid TEXT PRIMARY KEY,
    digest TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
CREATE TABLE test_cleanup (
    coordinator_sid TEXT PRIMARY KEY NOT NULL
);
CREATE TABLE trust (
    ref TEXT PRIMARY KEY,
    entry TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
CREATE TABLE workstreams (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ref TEXT UNIQUE,
    coordinator_sid TEXT NOT NULL,
    session_id TEXT,
    title TEXT NOT NULL,
    instructions TEXT NOT NULL DEFAULT '',
    cwd TEXT NOT NULL,
    git_root TEXT NOT NULL DEFAULT '',
    worktree TEXT NOT NULL DEFAULT '',
    branch TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    notify TEXT NOT NULL DEFAULT 'wake',
    status TEXT NOT NULL DEFAULT 'starting',
    waiting_on TEXT NOT NULL DEFAULT '',
    reported_status TEXT NOT NULL DEFAULT '',
    last_report TEXT NOT NULL DEFAULT '',
    turns INTEGER NOT NULL DEFAULT 0,
    expect_turn INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    closed_at REAL
);
INSERT INTO "workstreams" VALUES(1,'W1','fixture-coordinator','fixture-child-0','fixture-0','fixture','/fixture','','','','','wake','starting','','','',0,1,'',1795015063.556473,1795015063.557744,NULL);
INSERT INTO "workstreams" VALUES(2,'W2','fixture-coordinator','fixture-child-1','fixture-1','fixture','/fixture','','','','','wake','starting','','','',0,1,'',1795015063.5594611,1795015063.560509,NULL);
CREATE INDEX ws_coordinator ON workstreams(coordinator_sid);
CREATE INDEX ws_session ON workstreams(session_id);
CREATE INDEX outbox_pending ON outbox(delivered_at, dropped_at, due_at);
CREATE UNIQUE INDEX outbox_resend ON outbox(resend_of) WHERE resend_of IS NOT NULL;
CREATE INDEX outbox_delivery ON outbox(delivery_id);
DELETE FROM "sqlite_sequence";
INSERT INTO "sqlite_sequence" VALUES('workstreams',2);
INSERT INTO "sqlite_sequence" VALUES('outbox',2);
COMMIT;
