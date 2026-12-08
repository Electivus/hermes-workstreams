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
CREATE TABLE aliases (
    session_id TEXT PRIMARY KEY,
    previous TEXT NOT NULL,
    created_at REAL NOT NULL
);
INSERT INTO "aliases" VALUES('fixture-coordinator-compacted','fixture-coordinator',1796551185.1048052);
CREATE TABLE deliveries (
    id TEXT PRIMARY KEY,
    text TEXT NOT NULL
);
INSERT INTO "deliveries" VALUES('fixture-delivery','fixture payload');
CREATE TABLE forwards (
    key TEXT PRIMARY KEY,
    ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    asks TEXT NOT NULL,
    turn TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    claimed_at REAL,
    outcome TEXT NOT NULL DEFAULT ''
);
CREATE TABLE launch (
    ref TEXT PRIMARY KEY,
    provider TEXT NOT NULL DEFAULT '',
    reasoning TEXT NOT NULL DEFAULT '',
    skills TEXT NOT NULL DEFAULT '[]'
);
INSERT INTO "launch" VALUES('W1','','','[]');
INSERT INTO "launch" VALUES('W2','','','[]');
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
INSERT INTO "meta" VALUES('schema_version','7');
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
INSERT INTO "outbox" VALUES(1,'fixture-coordinator','W1','done','delivered',1796551185.0907121,1796551185.0907121,0,1796551185.0923209,NULL,'',NULL,NULL,NULL);
INSERT INTO "outbox" VALUES(2,'fixture-coordinator','W1','done','dropped',1796551185.0940139,1796551185.0956831,1,NULL,1796551185.0956831,'fixture: refused',NULL,NULL,NULL);
INSERT INTO "outbox" VALUES(3,'fixture-coordinator','W1','done','pinned',1796551185.0973389,1796551185.101383,1,NULL,NULL,'fixture: acknowledgement lost',NULL,NULL,'fixture-delivery');
INSERT INTO "outbox" VALUES(4,'fixture-coordinator','W2','waiting','fresh',1796551185.1027441,1796551185.1027441,0,NULL,NULL,'',NULL,NULL,NULL);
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
INSERT INTO "workstreams" VALUES(1,'W1','fixture-coordinator','fixture-worker-1','First fixture','fixture','/fixture','','','','','wake','idle','','','',0,1,'',1796551185.068146,1796551185.0749,NULL);
INSERT INTO "workstreams" VALUES(2,'W2','fixture-coordinator','fixture-worker-2','Second fixture','fixture','/fixture','','','','','wake','waiting','','','',0,1,'',1796551185.0796218,1796551185.0839579,NULL);
CREATE INDEX ws_coordinator ON workstreams(coordinator_sid);
CREATE INDEX ws_session ON workstreams(session_id);
CREATE INDEX outbox_pending ON outbox(delivered_at, dropped_at, due_at);
CREATE UNIQUE INDEX outbox_resend ON outbox(resend_of) WHERE resend_of IS NOT NULL;
CREATE INDEX outbox_delivery ON outbox(delivery_id);
DELETE FROM "sqlite_sequence";
INSERT INTO "sqlite_sequence" VALUES('workstreams',2);
INSERT INTO "sqlite_sequence" VALUES('outbox',4);
COMMIT;
