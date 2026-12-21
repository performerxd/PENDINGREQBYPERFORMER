package main

import (
	"context"
	"database/sql"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// PostgreSQL-backed storage for verified users and admins (self-hosted, replaces Supabase).

var (
	pgDB       *sql.DB
	pgEnabled  bool

	storeMutex sync.Mutex
	adminUsers map[int64]struct{}
)

func initPGStore() bool {
	dsn := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dsn == "" {
		return false
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Printf("Postgres open failed: %v", err)
		return false
	}
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(time.Hour)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		log.Printf("Postgres ping failed: %v", err)
		_ = db.Close()
		return false
	}
	const schema = `
CREATE TABLE IF NOT EXISTS bot_users (
    user_id BIGINT PRIMARY KEY,
    is_admin BOOLEAN NOT NULL DEFAULT FALSE,
    verified_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`
	if _, err := db.ExecContext(ctx, schema); err != nil {
		log.Printf("Postgres schema init failed: %v", err)
		_ = db.Close()
		return false
	}
	pgDB = db
	pgEnabled = true
	return true
}

// loadPGStore pulls all users and admins into memory. Called once at startup;
// message handling then works off the in-memory maps.
func loadPGStore(ctx context.Context) {
	storeMutex.Lock()
	defer storeMutex.Unlock()

	newVerified := make(map[int64]struct{})
	newAdmins := make(map[int64]struct{})

	rows, err := pgDB.QueryContext(ctx, `SELECT user_id, is_admin, verified_at FROM bot_users ORDER BY user_id`)
	if err != nil {
		log.Printf("Postgres load failed: %v (keeping previous in-memory state)", err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var (
			userID     int64
			isAdmin    bool
			verifiedAt sql.NullTime
		)
		if err := rows.Scan(&userID, &isAdmin, &verifiedAt); err != nil {
			log.Printf("Postgres scan failed: %v", err)
			return
		}
		if verifiedAt.Valid {
			newVerified[userID] = struct{}{}
		}
		if isAdmin {
			newAdmins[userID] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		log.Printf("Postgres rows error: %v (keeping previous in-memory state)", err)
		return
	}
	verifiedUsers = newVerified
	adminUsers = newAdmins

	// Ensure configured admins (ADMIN_USER_IDS env + legacy data/admins.txt)
	// always exist in Postgres. Runs on every startup so a lost admin flag is
	// restored automatically.
	seedSeen := make(map[int64]struct{})
	for _, id := range append(readEnvAdminIDs(), readLegacyAdminIDs()...) {
		if id == 0 {
			continue
		}
		if _, dup := seedSeen[id]; dup {
			continue
		}
		seedSeen[id] = struct{}{}
		if _, ok := adminUsers[id]; ok {
			continue
		}
		if _, err := pgDB.ExecContext(ctx,
			`INSERT INTO bot_users (user_id, is_admin) VALUES ($1, TRUE)
			 ON CONFLICT (user_id) DO UPDATE SET is_admin = TRUE`, id); err != nil {
			log.Printf("Postgres admin seed failed for %d: %v", id, err)
			continue
		}
		adminUsers[id] = struct{}{}
		log.Printf("Seeded admin %d into Postgres", id)
	}

	log.Printf("Postgres store loaded: %d verified users, %d admins", len(verifiedUsers), len(adminUsers))
}

// readEnvAdminIDs returns admin IDs from the ADMIN_USER_IDS env var
// (comma-separated Telegram user IDs).
func readEnvAdminIDs() []int64 {
	raw := strings.TrimSpace(os.Getenv("ADMIN_USER_IDS"))
	if raw == "" {
		return nil
	}
	var ids []int64
	for _, part := range strings.Split(raw, ",") {
		if id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64); err == nil && id != 0 {
			ids = append(ids, id)
		}
	}
	return ids
}

func readLegacyAdminIDs() []int64 {
	content, err := os.ReadFile("data/admins.txt")
	if err != nil {
		return nil
	}
	var ids []int64
	for _, line := range strings.Split(string(content), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if id, err := strconv.ParseInt(line, 10, 64); err == nil {
			ids = append(ids, id)
		}
	}
	return ids
}

func pgMarkVerified(userID int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := pgDB.ExecContext(ctx,
		`INSERT INTO bot_users (user_id, verified_at) VALUES ($1, NOW())
		 ON CONFLICT (user_id) DO UPDATE SET verified_at = EXCLUDED.verified_at`, userID); err != nil {
		log.Printf("Postgres mark verified failed for %d: %v", userID, err)
	}
}

func pgSetAdmin(userID int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := pgDB.ExecContext(ctx,
		`INSERT INTO bot_users (user_id, is_admin) VALUES ($1, TRUE)
		 ON CONFLICT (user_id) DO UPDATE SET is_admin = TRUE`, userID); err != nil {
		log.Printf("Postgres set admin failed for %d: %v", userID, err)
	}
}
