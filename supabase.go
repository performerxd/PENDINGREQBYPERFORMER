package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Supabase-backed storage for verified users and admins.
//
// Table (create once in the Supabase SQL editor):
//
//	create table if not exists public.bot_users (
//	  user_id bigint primary key,
//	  is_admin boolean not null default false,
//	  verified_at timestamptz,
//	  created_at timestamptz not null default now()
//	);
//	alter table public.bot_users enable row level security;

const (
	supabaseTable  = "bot_users"
	supabasePageSz = 1000
)

var (
	supabaseURL     string
	supabaseKey     string
	supabaseEnabled bool
	supabaseClient  = &http.Client{Timeout: 20 * time.Second}

	storeMutex sync.Mutex
	adminUsers map[int64]struct{}
)

type botUserRow struct {
	UserID     int64      `json:"user_id"`
	IsAdmin    bool       `json:"is_admin,omitempty"`
	VerifiedAt *time.Time `json:"verified_at,omitempty"`
}

func initSupabaseStore() bool {
	supabaseURL = strings.TrimRight(strings.TrimSpace(os.Getenv("SUPABASE_URL")), "/")
	supabaseKey = strings.TrimSpace(os.Getenv("SUPABASE_SERVICE_KEY"))
	if supabaseKey == "" {
		supabaseKey = strings.TrimSpace(os.Getenv("SUPABASE_KEY"))
	}
	if supabaseURL == "" || supabaseKey == "" {
		return false
	}
	supabaseEnabled = true
	return true
}

func supabaseRequest(ctx context.Context, method, path string, body interface{}, out interface{}) error {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal body: %w", err)
		}
		reader = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, supabaseURL+path, reader)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("apikey", supabaseKey)
	req.Header.Set("Authorization", "Bearer "+supabaseKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Prefer", "resolution=merge-duplicates,return=minimal")
	}

	resp, err := supabaseClient.Do(req)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("supabase %s %s: status %d: %s", method, path, resp.StatusCode, string(snippet))
	}

	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
	}
	return nil
}

// loadSupabaseStore pulls all users and admins into memory. Called once at
// startup; message handling then works off the in-memory maps.
func loadSupabaseStore(ctx context.Context) {
	storeMutex.Lock()
	defer storeMutex.Unlock()

	newVerified := make(map[int64]struct{})
	newAdmins := make(map[int64]struct{})

	lastID := int64(0)
	for {
		var rows []botUserRow
		path := fmt.Sprintf("/rest/v1/%s?select=user_id,is_admin,verified_at&order=user_id.asc&user_id=gt.%d&limit=%d",
			supabaseTable, lastID, supabasePageSz)
		if err := supabaseRequest(ctx, http.MethodGet, path, nil, &rows); err != nil {
			// Keep the previously loaded maps intact - never leave the bot
			// with zero users/admins because of a transient failure.
			log.Printf("Supabase load failed at user_id>%d: %v (keeping previous in-memory state)", lastID, err)
			return
		}
		for _, r := range rows {
			if r.VerifiedAt != nil {
				newVerified[r.UserID] = struct{}{}
			}
			if r.IsAdmin {
				newAdmins[r.UserID] = struct{}{}
			}
			if r.UserID > lastID {
				lastID = r.UserID
			}
		}
		if len(rows) < supabasePageSz {
			break
		}
	}
	verifiedUsers = newVerified
	adminUsers = newAdmins

	// Ensure configured admins (ADMIN_USER_IDS env + legacy data/admins.txt)
	// always exist in Supabase. Runs on every startup so a lost admin flag
	// is restored automatically.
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
		if err := supabaseRequest(ctx, http.MethodPost, "/rest/v1/"+supabaseTable,
			[]botUserRow{{UserID: id, IsAdmin: true}}, nil); err != nil {
			log.Printf("Supabase admin seed failed for %d: %v", id, err)
			continue
		}
		adminUsers[id] = struct{}{}
		log.Printf("Seeded admin %d into Supabase", id)
	}

	log.Printf("Supabase store loaded: %d verified users, %d admins", len(verifiedUsers), len(adminUsers))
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

func supabaseMarkVerified(userID int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	now := time.Now().UTC().Format(time.RFC3339)
	err := supabaseRequest(ctx, http.MethodPost, "/rest/v1/"+supabaseTable,
		[]botUserRow{{UserID: userID, VerifiedAt: parseTimePtr(now)}}, nil)
	if err != nil {
		log.Printf("Supabase mark verified failed for %d: %v", userID, err)
	}
}

func supabaseSetAdmin(userID int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	err := supabaseRequest(ctx, http.MethodPost, "/rest/v1/"+supabaseTable,
		[]botUserRow{{UserID: userID, IsAdmin: true}}, nil)
	if err != nil {
		log.Printf("Supabase set admin failed for %d: %v", userID, err)
	}
}

func parseTimePtr(s string) *time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil
	}
	return &t
}
