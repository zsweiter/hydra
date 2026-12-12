package sqlite

import (
	"testing"
)

// TestSchemaHygiene pins what the build carries: the whole
// schema for the embedded library, and only what a
// scheduler-only deployment uses when built with the
// hydra_scheduler tag — no worker tables that would read as
// dead weight in its schema.
func TestSchemaHygiene(t *testing.T) {
	s, err := New("file:testdb-hygiene?mode=memory")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	tables := map[string]bool{}
	rows, err := s.db.Query(`SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
	}()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables[name] = true
	}

	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
	}()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	core := []string{"ha_schedules", "ha_jobs", "ha_leases", "ha_instances"}
	worker := []string{"ha_paused_queues", "ha_dead_letters"}

	for _, table := range core {
		if !tables[table] {
			t.Errorf("%s missing: the scheduler cannot work without it", table)
		}
	}
	if schedulerOnly {
		for _, table := range worker {
			if tables[table] {
				t.Errorf("%s created in scheduler-only mode: the scheduler never reads or writes it", table)
			}
		}
	} else {
		for _, table := range worker {
			if !tables[table] {
				t.Errorf("%s missing in the full schema: the embedded library needs it", table)
			}
		}
	}
}
