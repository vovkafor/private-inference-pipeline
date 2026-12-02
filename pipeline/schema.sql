CREATE TABLE IF NOT EXISTS budget (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cap INTEGER NOT NULL,
    price INTEGER NOT NULL CHECK (price > 0),
    worker_profile TEXT,
    reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    spent INTEGER NOT NULL DEFAULT 0 CHECK (spent >= 0),
    CHECK (reserved + spent <= cap)
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    idem TEXT NOT NULL UNIQUE,
    privacy TEXT NOT NULL CHECK (privacy IN ('local-only', 'external-ok')),
    prompt TEXT NOT NULL,
    route TEXT NOT NULL CHECK (route IN ('local', 'external')),
    reason TEXT NOT NULL,
    cost INTEGER NOT NULL CHECK (cost >= 0),
    hold INTEGER NOT NULL CHECK (hold IN (0, cost)),
    state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'dead', 'uncertain')),
    attempt INTEGER NOT NULL DEFAULT 0,
    cycle INTEGER NOT NULL DEFAULT 0,
    available REAL NOT NULL,
    lease_until REAL,
    lease_token TEXT,
    dispatched INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    result TEXT,
    created REAL NOT NULL,
    finished REAL,
    CHECK (privacy != 'local-only' OR route = 'local'),
    CHECK (state NOT IN ('succeeded', 'dead') OR hold = 0)
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, available);
CREATE INDEX IF NOT EXISTS jobs_expired ON jobs(state, lease_until);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(id),
    time REAL NOT NULL,
    kind TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    cycle INTEGER NOT NULL,
    code TEXT
);
CREATE INDEX IF NOT EXISTS events_by_job ON events(job_id, seq);
