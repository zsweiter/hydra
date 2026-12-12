package httpgateway

import (
	"encoding/json"
	"testing"
)

func TestSubjectMatches(t *testing.T) {
	cases := []struct {
		pattern, subject string
		want             bool
	}{
		{"a", "a", true},
		{"a", "b", false},
		{"a.b", "a.b", true},
		{"a.b", "a", false},
		{"a", "a.b", false},
		{"a.*", "a.b", true},
		{"a.*", "a", false},
		{"a.*", "a.b.c", false},
		{"*.b", "a.b", true},
		{"*.b", "a.c", false},
		{"*", "a", true},
		{"*", "a.b", false},
		{"a.>", "a.b", true},
		{"a.>", "a.b.c", true},
		{"a.>", "a", false},
		{">", "a", true},
		{">", "a.b.c", true},
		{"a.*.c", "a.b.c", true},
		{"a.*.c", "a.b.d", false},
		{"*.>", "a.b", true},
		{"*.>", "a", false},
		{"a.b*", "a.bc", false}, // '*' inside a token is literal
		{"a.b*", "a.b*", true},
	}
	for _, c := range cases {
		if got := authSubjectMatches(c.pattern, c.subject); got != c.want {
			t.Errorf("match(%q, %q) = %v, want %v", c.pattern, c.subject, got, c.want)
		}
	}
}

func TestCanPublish(t *testing.T) {
	var nilID *Identity
	if nilID.CanPublish("a") {
		t.Fatal("nil identity may publish")
	}
	all := &Identity{Name: "x"}
	if !all.CanPublish("any.thing") {
		t.Fatal("nil permissions must allow all")
	}
	for _, bad := range []string{"", "a..b", ".a", "a.", "a.*", "a.>", "*", ">", "a b"} {
		if all.CanPublish(bad) {
			t.Errorf("CanPublish(%q) = true for an invalid subject", bad)
		}
	}

	subOnly := &Identity{Permissions: &Permissions{Subscribe: &SubjectPermission{Allow: []string{"x"}}}}
	if !subOnly.CanPublish("a.b") {
		t.Fatal("nil Publish must allow all")
	}
	empty := &Identity{Permissions: &Permissions{Publish: &SubjectPermission{}}}
	if !empty.CanPublish("a.b") {
		t.Fatal("empty publish permission must allow all")
	}

	id := &Identity{Permissions: &Permissions{Publish: &SubjectPermission{
		Allow: []string{"orders.>", "billing.*"},
		Deny:  []string{"orders.secret.>", "billing.refund"},
	}}}
	for subj, want := range map[string]bool{
		"orders.new":           true,
		"orders.eu.new":        true,
		"orders":               false,
		"orders.secret.x":      false,
		"orders.secret":        true, // '>' needs at least one token
		"billing.charge":       true,
		"billing.refund":       false,
		"billing.charge.extra": false,
		"other":                false,
	} {
		if got := id.CanPublish(subj); got != want {
			t.Errorf("CanPublish(%q) = %v, want %v", subj, got, want)
		}
	}

	denyOnly := &Identity{Permissions: &Permissions{Publish: &SubjectPermission{Deny: []string{"admin.>"}}}}
	if !denyOnly.CanPublish("orders.x") || denyOnly.CanPublish("admin.x") {
		t.Fatal("deny-only permission wrong")
	}
	denyWins := &Identity{Permissions: &Permissions{Publish: &SubjectPermission{Allow: []string{">"}, Deny: []string{">"}}}}
	if denyWins.CanPublish("a") {
		t.Fatal("deny must win over allow")
	}
}

func TestPermissionsJSON(t *testing.T) {
	var p Permissions
	if err := json.Unmarshal([]byte(`{"publish":{"allow":["a.>"],"deny":["a.b"]},"subscribe":{"allow":["c q"]}}`), &p); err != nil {
		t.Fatal(err)
	}
	if p.Publish == nil || len(p.Publish.Allow) != 1 || p.Publish.Deny[0] != "a.b" || p.Subscribe.Allow[0] != "c q" {
		t.Fatalf("decoded %+v", p)
	}
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
}

func TestPermissionsValidate(t *testing.T) {
	bad := []*Permissions{
		{Publish: &SubjectPermission{Allow: []string{""}}},
		{Publish: &SubjectPermission{Allow: []string{"a..b"}}},
		{Publish: &SubjectPermission{Deny: []string{"a.>.b"}}},
		{Publish: &SubjectPermission{Allow: []string{"a q"}}}, // queue only for subscribe
		{Subscribe: &SubjectPermission{Allow: []string{"a q r"}}},
		{Subscribe: &SubjectPermission{Allow: []string{"a "}}},
	}
	for i, p := range bad {
		if err := p.validate(); err == nil {
			t.Errorf("case %d: invalid permissions accepted", i)
		}
	}
	good := &Permissions{
		Publish:   &SubjectPermission{Allow: []string{"a.*.c", ">"}},
		Subscribe: &SubjectPermission{Allow: []string{"a.> workers"}},
	}
	if err := good.validate(); err != nil {
		t.Fatal(err)
	}
}
