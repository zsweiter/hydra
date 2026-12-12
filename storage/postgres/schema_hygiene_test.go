package postgres

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/storage"
)

// TestSchemaHygiene pins what the build carries: the whole
// schema for the embedded library, and only what a
// scheduler-only deployment uses when built with the
// hydra_scheduler tag — no worker tables that would read as
// dead weight in its schema.
func TestSchemaHygiene(t *testing.T) {
	s := newDB(t)
	rows, err := s.pool.Query(context.Background(), `
		SELECT tablename FROM pg_tables
		WHERE schemaname = ANY (current_schemas(true))
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	// Each test runs in its own schema (search_path), so the
	// tables of the connection are the schema under test;
	// filtering the prefix here keeps the query free of LIKE
	// escaping.
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(name, "ha_") {
			tables = append(tables, name)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	core := []string{"ha_schedules", "ha_jobs", "ha_leases", "ha_instances", "ha_schema"}
	worker := []string{"ha_paused_queues", "ha_dead_letters"}

	for _, table := range core {
		if !slices.Contains(tables, table) {
			t.Errorf("%s missing: the scheduler cannot work without it", table)
		}
	}
	if schedulerOnly {
		for _, table := range worker {
			if slices.Contains(tables, table) {
				t.Errorf("%s created in scheduler-only mode: the scheduler never reads or writes it", table)
			}
		}
	} else {
		for _, table := range worker {
			if !slices.Contains(tables, table) {
				t.Errorf("%s missing in the full schema: the embedded library needs it", table)
			}
		}
	}
}

// A database at schema version 3, from before groups, gets the
// group columns and their indexes on the next start, keeping
// its rows.
func TestMigrate_AddsGroups(t *testing.T) {
	s := newDB(t)
	ctx := context.Background()

	old := domain.NewJobSchedule("old", "old", nil, domain.NewIntervalScheduleRule(time.Minute))
	old.Queue = "q"
	if err := s.SaveSchedule(ctx, &old); err != nil {
		t.Fatal(err)
	}

	// Back to version 3: no group columns (their indexes go
	// with them).
	v3 := 3
	if schedulerOnly {
		v3 = -3
	}
	if _, err := s.pool.Exec(ctx, `
		ALTER TABLE ha_schedules DROP COLUMN group_name;
		ALTER TABLE ha_jobs DROP COLUMN group_name;
		UPDATE ha_schema SET version = `+strconv.Itoa(v3)); err != nil {
		t.Fatal(err)
	}

	upgraded, err := Use(s.pool)
	if err != nil {
		t.Fatal(err)
	}

	rows, err := s.pool.Query(ctx, `SELECT indexname FROM pg_indexes
		WHERE schemaname = current_schema() AND indexname LIKE 'idx\_%group%' ORDER BY indexname`)
	if err != nil {
		t.Fatal(err)
	}
	indexes, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"idx_jobs_group_status", "idx_jobs_group_updated", "idx_schedules_group"}; !slices.Equal(indexes, want) {
		t.Fatalf("indexes = %v, want %v", indexes, want)
	}

	var version int
	if err := s.pool.QueryRow(ctx, `SELECT version FROM ha_schema`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != recordVersion() {
		t.Fatalf("version = %d, want %d", version, recordVersion())
	}

	// The old row reads as ungrouped; new ones keep their group.
	loaded, err := upgraded.LoadSchedule(ctx, "old")
	if err != nil || loaded.Group != "" {
		t.Fatalf("old schedule = %v, %v", loaded, err)
	}
	loaded.Group = "g"
	if err := upgraded.SaveSchedule(ctx, loaded); err != nil {
		t.Fatal(err)
	}
	if got, err := upgraded.GroupMembers(ctx, storage.MemberQuery{Group: "g"}); err != nil || !slices.Equal(got, []string{"old"}) {
		t.Fatalf("members = %v, %v", got, err)
	}
}
