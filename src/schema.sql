PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS import_runs(
 id INTEGER PRIMARY KEY, started TEXT DEFAULT CURRENT_TIMESTAMP,
 status TEXT, details TEXT);
CREATE TABLE IF NOT EXISTS source_files(
 id INTEGER PRIMARY KEY, url TEXT NOT NULL, sha256 TEXT NOT NULL,
 imported TEXT DEFAULT CURRENT_TIMESTAMP, UNIQUE(url,sha256));
CREATE TABLE IF NOT EXISTS candles(
 source TEXT, market TEXT, symbol TEXT, interval_seconds INTEGER,
 open_time_utc INTEGER, close_time_utc INTEGER NOT NULL,
 open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL,
 close TEXT NOT NULL, volume TEXT NOT NULL,
 source_file_id INTEGER NOT NULL REFERENCES source_files(id),
 PRIMARY KEY(source,market,symbol,interval_seconds,open_time_utc)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS data_issues(
 run_id INTEGER REFERENCES import_runs(id), kind TEXT, detail TEXT);
