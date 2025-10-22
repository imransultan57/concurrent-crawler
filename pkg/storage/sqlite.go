package storage

import (
	"database/sql"
)

func InitDB(db *sql.DB) error {
	q := `
CREATE TABLE IF NOT EXISTS pages (
id INTEGER PRIMARY KEY AUTOINCREMENT,
url TEXT UNIQUE,
title TEXT,
word_count INTEGER,
crawled_at DATETIME
);
`
	_, err := db.Exec(q)
	return err
}
