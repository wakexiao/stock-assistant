ALTER TABLE stocks ADD COLUMN is_holding INTEGER NOT NULL DEFAULT 0;
--> statement-breakpoint
ALTER TABLE stocks ADD COLUMN holding_sort INTEGER NOT NULL DEFAULT 0;
--> statement-breakpoint
ALTER TABLE stocks ADD COLUMN asset_type TEXT NOT NULL DEFAULT 'a-share';
--> statement-breakpoint
CREATE TABLE analyses (
  thscode TEXT PRIMARY KEY,
  payload TEXT NOT NULL,
  generated_at INTEGER NOT NULL
);
--> statement-breakpoint
CREATE TABLE briefings (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  title TEXT NOT NULL,
  summary TEXT NOT NULL,
  body TEXT NOT NULL,
  source TEXT NOT NULL DEFAULT 'manual',
  generated_at INTEGER NOT NULL
);
--> statement-breakpoint
CREATE TABLE meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
