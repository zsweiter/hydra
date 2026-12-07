package postgres

import (
	"context"
	"slices"
	"strings"
	"testing"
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
