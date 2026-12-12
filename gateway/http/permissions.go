package httpgateway

import (
	"fmt"
	"strings"
)

// Permissions restrict the subjects an identity may use. It has the
// same JSON field names and semantics as the permissions block of
// nats-server: a nil Publish allows publishing everywhere.
type Permissions struct {
	Publish   *SubjectPermission `json:"publish,omitempty"`
	Subscribe *SubjectPermission `json:"subscribe,omitempty"`
}

// SubjectPermission lists the subjects allowed and denied. As in
// NATS, a non-empty Allow admits only subjects matching one of its
// entries, an empty Allow admits every subject, and Deny always wins.
// Entries may use the wildcards '*' (exactly one token) and '>' (one
// or more trailing tokens); tokens are separated by '.'.
type SubjectPermission struct {
	Allow []string `json:"allow,omitempty"`
	Deny  []string `json:"deny,omitempty"`
}

// Identity is who sent a request and what it may do.
type Identity struct {
	// Name is the user name, the NKey or JWT user public key, the
	// name a TLS certificate mapped to, or "token".
	Name string
	// Account is the JWT account public key; "" outside JWT mode.
	Account string
	// Permissions restrict the identity; nil allows everything. It
	// may be shared between requests and must not be modified.
	Permissions *Permissions
}

// CanPublish reports whether id may publish to subject, a literal
// subject (no wildcards, no empty tokens). A nil id may do nothing;
// nil Permissions allow everything.
func (id *Identity) CanPublish(subject string) bool {
	if id == nil || !authValidLiteralSubject(subject) {
		return false
	}

	if id.Permissions == nil {
		return true
	}

	return id.Permissions.Publish.allows(subject)
}

// allows applies the NATS rules for one direction: nil allows all,
// a non-empty Allow must match, a matching Deny rejects.
func (p *SubjectPermission) allows(subject string) bool {
	if p == nil {
		return true
	}

	if len(p.Allow) > 0 && !authMatchesAny(p.Allow, subject) {
		return false
	}

	return !authMatchesAny(p.Deny, subject)
}

func authMatchesAny(patterns []string, subject string) bool {
	for _, p := range patterns {
		if authSubjectMatches(p, subject) {
			return true
		}
	}

	return false
}

// authSubjectMatches reports whether the literal subject matches
// pattern, which may hold the wildcards '*' and '>'.
func authSubjectMatches(pattern, subject string) bool {
	for {
		pt, prest, pmore := strings.Cut(pattern, ".")
		st, srest, smore := strings.Cut(subject, ".")
		switch pt {
		case ">":
			// '>' matches one or more tokens; subject has at least st.
			return !pmore
		case "*":
		default:
			if pt != st {
				return false
			}
		}
		if !pmore || !smore {
			return pmore == smore
		}
		pattern, subject = prest, srest
	}
}

// authValidLiteralSubject reports whether s is a subject one can
// publish to: non-empty tokens, no wildcard tokens, no whitespace.
func authValidLiteralSubject(s string) bool {
	if s == "" || strings.ContainsAny(s, " \t\r\n") {
		return false
	}

	for tok := range strings.SplitSeq(s, ".") {
		if tok == "" || tok == "*" || tok == ">" {
			return false
		}
	}

	return true
}

// authValidPattern reports whether s is a valid permission subject:
// non-empty tokens, '>' only as the last token, no whitespace.
func authValidPattern(s string) bool {
	if s == "" || strings.ContainsAny(s, " \t\r\n") {
		return false
	}

	toks := strings.Split(s, ".")
	for i, tok := range toks {
		if tok == "" || (tok == ">" && i != len(toks)-1) {
			return false
		}
	}

	return true
}

// validate checks every subject of p. Subscribe entries may name a
// queue group after a space ("subject queue"), as in NATS.
func (p *Permissions) validate() error {
	if p == nil {
		return nil
	}

	check := func(dir string, sp *SubjectPermission, queue bool) error {
		if sp == nil {
			return nil
		}
		for _, list := range [][]string{sp.Allow, sp.Deny} {
			for _, s := range list {
				subj, q, hasQ := strings.Cut(s, " ")
				ok := authValidPattern(subj)
				if hasQ {
					ok = ok && queue && q != "" && !strings.ContainsAny(q, " \t\r\n")
				}
				if !ok {
					return fmt.Errorf("invalid %s permission subject %q", dir, s)
				}
			}
		}
		return nil
	}

	if err := check("publish", p.Publish, false); err != nil {
		return err
	}

	return check("subscribe", p.Subscribe, true)
}

// clone returns a deep copy of p.
func (p *Permissions) clone() *Permissions {
	if p == nil {
		return nil
	}

	cp := func(sp *SubjectPermission) *SubjectPermission {
		if sp == nil {
			return nil
		}
		return &SubjectPermission{
			Allow: append([]string(nil), sp.Allow...),
			Deny:  append([]string(nil), sp.Deny...),
		}
	}

	return &Permissions{Publish: cp(p.Publish), Subscribe: cp(p.Subscribe)}
}
