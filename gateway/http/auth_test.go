package httpgateway

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
	"golang.org/x/crypto/bcrypt"
)

var testNow = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

func newTestAuth(t *testing.T, cfg AuthConfig) *authenticator {
	t.Helper()
	a, err := newAuthenticator(cfg, func() time.Time { return testNow })
	if err != nil {
		t.Fatalf("newAuthenticator: %v", err)
	}
	return a
}

func newReq(method, target string, body []byte) *http.Request {
	return httptest.NewRequest(method, target, bytes.NewReader(body))
}

func mustAuth(t *testing.T, a Authenticator, r *http.Request, body []byte) *Identity {
	t.Helper()
	id, err := a.Authenticate(r, body)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	return id
}

func mustReject(t *testing.T, a Authenticator, r *http.Request, body []byte, why string) {
	t.Helper()
	id, err := a.Authenticate(r, body)
	if err == nil {
		t.Fatalf("%s: accepted as %+v", why, id)
	}
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("%s: error %v does not wrap ErrUnauthorized", why, err)
	}
	t.Logf("%s: %v", why, err)
}

func bcryptHash(t *testing.T, s string) string {
	t.Helper()
	h, err := bcrypt.GenerateFromPassword([]byte(s), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	return string(h)
}

func mustKP(t *testing.T, create func() (nkeys.KeyPair, error)) (nkeys.KeyPair, string) {
	t.Helper()
	kp, err := create()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	return kp, pub
}

// --- token, user/password ---

func TestToken(t *testing.T) {
	for name, configured := range map[string]string{"plain": "s3cret", "bcrypt": bcryptHash(t, "s3cret")} {
		t.Run(name, func(t *testing.T) {
			a := newTestAuth(t, AuthConfig{Token: configured})
			r := newReq("POST", "/x", nil)
			r.Header.Set("Authorization", "Bearer s3cret")
			id := mustAuth(t, a, r, nil)
			if id.Name != "token" || id.Permissions != nil || id.Account != "" {
				t.Fatalf("identity %+v", id)
			}
			r.Header.Set("Authorization", "bearer s3cret")
			mustAuth(t, a, r, nil)

			for _, bad := range []string{"Bearer wrong", "Bearer ", "Bearer s3cret2", "Bearer " + configured, "Token s3cret"} {
				if bad == "Bearer "+configured && name == "plain" {
					continue
				}
				r := newReq("POST", "/x", nil)
				r.Header.Set("Authorization", bad)
				mustReject(t, a, r, nil, bad)
			}
			mustReject(t, a, newReq("POST", "/x", nil), nil, "no credentials")
			r = newReq("POST", "/x", nil)
			r.SetBasicAuth("token", "s3cret")
			mustReject(t, a, r, nil, "basic without users")
		})
	}
}

func TestTokenErrorHasNoSecret(t *testing.T) {
	a := newTestAuth(t, AuthConfig{Token: "s3cret"})
	r := newReq("GET", "/", nil)
	r.Header.Set("Authorization", "Bearer guess-WRONG")
	_, err := a.Authenticate(r, nil)
	if err == nil || strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "guess-WRONG") {
		t.Fatalf("error leaks a secret: %v", err)
	}
}

func TestSingleUser(t *testing.T) {
	for name, pw := range map[string]string{"plain": "pw", "bcrypt": bcryptHash(t, "pw")} {
		t.Run(name, func(t *testing.T) {
			def := &Permissions{Publish: &SubjectPermission{Allow: []string{"orders.>"}}}
			a := newTestAuth(t, AuthConfig{User: "alice", Password: pw, DefaultPermissions: def})
			r := newReq("GET", "/", nil)
			r.SetBasicAuth("alice", "pw")
			id := mustAuth(t, a, r, nil)
			if id.Name != "alice" || !id.CanPublish("orders.new") || id.CanPublish("billing.x") {
				t.Fatalf("identity %+v", id)
			}
			for _, c := range [][2]string{{"alice", "wrong"}, {"bob", "pw"}, {"alice", ""}, {"", "pw"}} {
				r := newReq("GET", "/", nil)
				r.SetBasicAuth(c[0], c[1])
				mustReject(t, a, r, nil, c[0]+"/"+c[1])
			}
			r = newReq("GET", "/", nil)
			r.Header.Set("Authorization", "Basic !!!notbase64")
			mustReject(t, a, r, nil, "malformed basic")
		})
	}
}

func TestUsersWithPasswords(t *testing.T) {
	own := &Permissions{Publish: &SubjectPermission{Allow: []string{"billing.*"}}}
	def := &Permissions{Publish: &SubjectPermission{Deny: []string{"admin.>"}}}
	a := newTestAuth(t, AuthConfig{
		Users: []User{
			{User: "alice", Password: "apw", Permissions: own},
			{User: "bob", Password: bcryptHash(t, "bpw")},
		},
		DefaultPermissions: def,
	})
	r := newReq("GET", "/", nil)
	r.SetBasicAuth("alice", "apw")
	id := mustAuth(t, a, r, nil)
	if !id.CanPublish("billing.charge") || id.CanPublish("orders.new") {
		t.Fatalf("alice permissions %+v", id.Permissions)
	}
	r = newReq("GET", "/", nil)
	r.SetBasicAuth("bob", "bpw")
	id = mustAuth(t, a, r, nil)
	if id.Name != "bob" || !id.CanPublish("orders.new") || id.CanPublish("admin.x") {
		t.Fatalf("bob permissions %+v", id.Permissions)
	}
	r = newReq("GET", "/", nil)
	r.SetBasicAuth("bob", "apw")
	mustReject(t, a, r, nil, "bob with alice's password")

	// Permissions were copied: changing the config afterwards does not
	// change what alice may do.
	own.Publish.Allow[0] = ">"
	r = newReq("GET", "/", nil)
	r.SetBasicAuth("alice", "apw")
	if mustAuth(t, a, r, nil).CanPublish("orders.new") {
		t.Fatal("permissions alias the config")
	}
}

func TestDuplicateHeadersRejected(t *testing.T) {
	a := newTestAuth(t, AuthConfig{Token: "t"})
	r := newReq("GET", "/", nil)
	r.Header.Add("Authorization", "Bearer t")
	r.Header.Add("Authorization", "Bearer t")
	mustReject(t, a, r, nil, "two Authorization headers")
}

// --- nkey ---

func TestNkey(t *testing.T) {
	kp, pub := mustKP(t, nkeys.CreateUser)
	other, otherPub := mustKP(t, nkeys.CreateUser)
	perms := &Permissions{Publish: &SubjectPermission{Allow: []string{"jobs.>"}}}
	a := newTestAuth(t, AuthConfig{Users: []User{{Nkey: pub, Permissions: perms}}})
	body := []byte(`{"hello":"world"}`)

	signed := func(method, target string, body []byte, signer nkeys.KeyPair, at time.Time) *http.Request {
		r := newReq(method, target, body)
		if err := SignRequest(r, body, signer, "", at); err != nil {
			t.Fatal(err)
		}
		return r
	}

	id := mustAuth(t, a, signed("POST", "/v1/jobs?x=1", body, kp, testNow), body)
	if id.Name != pub || id.Account != "" || !id.CanPublish("jobs.a") || id.CanPublish("other") {
		t.Fatalf("identity %+v", id)
	}
	if got := mustAuth(t, a, signed("GET", "/", nil, kp, testNow), nil); got.Name != pub {
		t.Fatal("empty body")
	}

	// Another key claiming pub.
	r := signed("POST", "/v1/jobs", body, other, testNow)
	r.Header.Set(HeaderNkey, pub)
	mustReject(t, a, r, body, "signed by another key")
	// A key not configured.
	mustReject(t, a, signed("POST", "/v1/jobs", body, other, testNow), body, "unknown nkey "+otherPub)

	// Tampering.
	mustReject(t, a, signed("POST", "/v1/jobs", body, kp, testNow), []byte(`{"hello":"mars"}`), "tampered body")
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.RequestURI = "/v1/jobs/other"
	mustReject(t, a, r, body, "tampered path")
	r = signed("POST", "/v1/jobs?a=1", body, kp, testNow)
	r.RequestURI = "/v1/jobs?a=2"
	mustReject(t, a, r, body, "tampered query")
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Method = "PUT"
	mustReject(t, a, r, body, "tampered method")
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Host = "evil.example"
	mustReject(t, a, r, body, "tampered host")
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Header.Set(HeaderDate, testNow.Add(time.Second).Format(time.RFC3339))
	mustReject(t, a, r, body, "tampered date")

	// Date.
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Header.Del(HeaderDate)
	mustReject(t, a, r, body, "missing date")
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Header.Set(HeaderDate, "yesterday")
	mustReject(t, a, r, body, "bad date")
	mustAuth(t, a, signed("POST", "/v1/jobs", body, kp, testNow.Add(-DefaultMaxSkew+time.Second)), body)
	mustAuth(t, a, signed("POST", "/v1/jobs", body, kp, testNow.Add(DefaultMaxSkew-time.Second)), body)
	mustReject(t, a, signed("POST", "/v1/jobs", body, kp, testNow.Add(-DefaultMaxSkew-time.Second)), body, "date too old")
	mustReject(t, a, signed("POST", "/v1/jobs", body, kp, testNow.Add(DefaultMaxSkew+time.Second)), body, "date in the future")

	// A seed sent as the nkey is not echoed.
	seed, _ := kp.Seed()
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Header.Set(HeaderNkey, string(seed))
	if _, err := a.Authenticate(r, body); err == nil || strings.Contains(err.Error(), string(seed)) {
		t.Fatalf("seed as nkey: %v", err)
	}

	// Signature.
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Header.Del(HeaderSignature)
	mustReject(t, a, r, body, "missing signature")
	r = signed("POST", "/v1/jobs", body, kp, testNow)
	r.Header.Set(HeaderSignature, "not base64 !")
	mustReject(t, a, r, body, "bad signature encoding")
}

func TestNkeyMaxSkew(t *testing.T) {
	kp, pub := mustKP(t, nkeys.CreateUser)
	a := newTestAuth(t, AuthConfig{Users: []User{{Nkey: pub}}, MaxSkew: "10s"})
	for _, d := range []time.Duration{-11 * time.Second, 11 * time.Second} {
		r := newReq("GET", "/", nil)
		if err := SignRequest(r, nil, kp, "", testNow.Add(d)); err != nil {
			t.Fatal(err)
		}
		mustReject(t, a, r, nil, "outside 10s skew")
	}
	r := newReq("GET", "/", nil)
	_ = SignRequest(r, nil, kp, "", testNow.Add(9*time.Second))
	mustAuth(t, a, r, nil)
}

// TestNkeyOverHTTP signs an outgoing request and authenticates it on a
// real server: host and request URI (with escapes) must agree.
func TestNkeyOverHTTP(t *testing.T) {
	kp, pub := mustKP(t, nkeys.CreateUser)
	a, err := NewAuthenticator(AuthConfig{Users: []User{{Nkey: pub}}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		id, err := a.Authenticate(r, body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, id.Name)
	}))
	defer srv.Close()

	body := []byte("payload")
	req, err := http.NewRequest("POST", srv.URL+"/v1/a%2Fb/jobs?q=x%20y&z=1", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := SignRequest(req, body, kp, "", time.Now()); err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	got, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || string(got) != pub {
		t.Fatalf("status %d: %s", resp.StatusCode, got)
	}
}

// --- JWT ---

type jwtEnv struct {
	opKP, opSK, accKP, accSK nkeys.KeyPair
	opPub, accPub, accSKPub  string
	opJWT                    string
	acc                      *jwt.AccountClaims
}

func newJWTEnv(t *testing.T) *jwtEnv {
	t.Helper()
	e := &jwtEnv{}
	e.opKP, e.opPub = mustKP(t, nkeys.CreateOperator)
	var opSKPub string
	e.opSK, opSKPub = mustKP(t, nkeys.CreateOperator)
	e.accKP, e.accPub = mustKP(t, nkeys.CreateAccount)
	e.accSK, e.accSKPub = mustKP(t, nkeys.CreateAccount)

	oc := jwt.NewOperatorClaims(e.opPub)
	oc.Name = "op"
	oc.SigningKeys.Add(opSKPub)
	var err error
	if e.opJWT, err = oc.Encode(e.opKP); err != nil {
		t.Fatal(err)
	}
	e.acc = jwt.NewAccountClaims(e.accPub)
	e.acc.Name = "acc"
	e.acc.SigningKeys.Add(e.accSKPub)
	return e
}

// config encodes the account (signed by the operator's signing key)
// and returns the config trusting the operator.
func (e *jwtEnv) config(t *testing.T) AuthConfig {
	t.Helper()
	accJWT, err := e.acc.Encode(e.opSK)
	if err != nil {
		t.Fatal(err)
	}
	return AuthConfig{Operator: []string{e.opJWT}, ResolverPreload: map[string]string{e.accPub: accJWT}}
}

func (e *jwtEnv) user(t *testing.T, signer nkeys.KeyPair, mutate func(*jwt.UserClaims)) (nkeys.KeyPair, string, string) {
	t.Helper()
	ukp, upub := mustKP(t, nkeys.CreateUser)
	uc := jwt.NewUserClaims(upub)
	uc.Name = "u"
	if signer != e.accKP {
		uc.IssuerAccount = e.accPub
	}
	if mutate != nil {
		mutate(uc)
	}
	tok, err := uc.Encode(signer)
	if err != nil {
		t.Fatal(err)
	}
	return ukp, upub, tok
}

func signedJWT(t *testing.T, ukp nkeys.KeyPair, tok string, body []byte, at time.Time) *http.Request {
	t.Helper()
	r := newReq("POST", "/v1/events", body)
	if err := SignRequest(r, body, ukp, tok, at); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestJWT(t *testing.T) {
	e := newJWTEnv(t)
	a := newTestAuth(t, e.config(t))
	body := []byte("{}")

	t.Run("signed by account", func(t *testing.T) {
		ukp, upub, tok := e.user(t, e.accKP, nil)
		id := mustAuth(t, a, signedJWT(t, ukp, tok, body, testNow), body)
		if id.Name != upub || id.Account != e.accPub || id.Permissions != nil {
			t.Fatalf("identity %+v", id)
		}
	})
	t.Run("signed by account signing key", func(t *testing.T) {
		ukp, upub, tok := e.user(t, e.accSK, nil)
		id := mustAuth(t, a, signedJWT(t, ukp, tok, body, testNow), body)
		if id.Name != upub || id.Account != e.accPub {
			t.Fatalf("identity %+v", id)
		}
	})
	t.Run("signing key without issuer_account", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accSK, func(uc *jwt.UserClaims) { uc.IssuerAccount = "" })
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), body, "unknown issuer account")
	})
	t.Run("key not listed by the account", func(t *testing.T) {
		rogue, _ := mustKP(t, nkeys.CreateAccount)
		ukp, _, tok := e.user(t, rogue, nil)
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), body, "rogue signing key")
	})
	t.Run("permissions", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accKP, func(uc *jwt.UserClaims) {
			uc.Pub.Allow.Add("events.>")
			uc.Pub.Deny.Add("events.secret")
			uc.Sub.Allow.Add("_INBOX.>")
		})
		id := mustAuth(t, a, signedJWT(t, ukp, tok, body, testNow), body)
		if !id.CanPublish("events.a") || id.CanPublish("events.secret") || id.CanPublish("other") {
			t.Fatalf("permissions %+v", id.Permissions)
		}
		if id.Permissions.Subscribe == nil || id.Permissions.Subscribe.Allow[0] != "_INBOX.>" {
			t.Fatalf("subscribe %+v", id.Permissions.Subscribe)
		}
		ukp, _, tok = e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.Sub.Allow.Add("x") })
		id = mustAuth(t, a, signedJWT(t, ukp, tok, body, testNow), body)
		if id.Permissions.Publish != nil || !id.CanPublish("any") {
			t.Fatal("empty pub claims must allow all")
		}
	})
	t.Run("not signed", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accKP, nil)
		r := signedJWT(t, ukp, tok, body, testNow)
		r.Header.Del(HeaderSignature)
		mustReject(t, a, r, body, "missing signature")
		r = signedJWT(t, ukp, tok, body, testNow.Add(-time.Hour))
		mustReject(t, a, r, body, "old date")
		other, _ := mustKP(t, nkeys.CreateUser)
		mustReject(t, a, signedJWT(t, other, tok, body, testNow), body, "signed by another user key")
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), []byte("{tampered}"), "tampered body")
	})
	t.Run("tampered jwt", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accKP, nil)
		parts := strings.Split(tok, ".")
		parts[2] = strings.Repeat("A", len(parts[2]))
		mustReject(t, a, signedJWT(t, ukp, strings.Join(parts, "."), body, testNow), body, "bad jwt signature")
		mustReject(t, a, signedJWT(t, ukp, "garbage", body, testNow), body, "garbage jwt")
		mustReject(t, a, signedJWT(t, ukp, e.opJWT, body, testNow), body, "operator jwt as user")
	})
	t.Run("expired user", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.Expires = testNow.Add(-time.Minute).Unix() })
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), body, "expired")
		ukp, _, tok = e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.NotBefore = testNow.Add(time.Hour).Unix() })
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), body, "not yet valid")
	})
	t.Run("bearer", func(t *testing.T) {
		_, upub, tok := e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.BearerToken = true })
		r := newReq("POST", "/v1/events", body)
		r.Header.Set(HeaderJWT, tok)
		id := mustAuth(t, a, r, body)
		if id.Name != upub {
			t.Fatalf("identity %+v", id)
		}
		_, _, tok = e.user(t, e.accKP, nil)
		r = newReq("POST", "/v1/events", body)
		r.Header.Set(HeaderJWT, tok)
		mustReject(t, a, r, body, "non-bearer without signature")
	})
	t.Run("src limits", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.Src.Add("192.0.2.0/24") })
		mustAuth(t, a, signedJWT(t, ukp, tok, body, testNow), body) // httptest RemoteAddr 192.0.2.1
		ukp, _, tok = e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.Src.Add("10.0.0.0/8") })
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), body, "outside src")
	})
	t.Run("connection types", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.AllowedConnectionTypes.Add(jwt.ConnectionTypeMqtt) })
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), body, "mqtt only")
		ukp, _, tok = e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.AllowedConnectionTypes.Add(jwt.ConnectionTypeStandard) })
		mustAuth(t, a, signedJWT(t, ukp, tok, body, testNow), body)
	})
	t.Run("times", func(t *testing.T) {
		ukp, _, tok := e.user(t, e.accKP, func(uc *jwt.UserClaims) {
			uc.Times = []jwt.TimeRange{{Start: "11:00:00", End: "13:00:00"}}
			uc.Locale = "UTC"
		})
		mustAuth(t, a, signedJWT(t, ukp, tok, body, testNow), body)
		ukp, _, tok = e.user(t, e.accKP, func(uc *jwt.UserClaims) {
			uc.Times = []jwt.TimeRange{{Start: "13:00:00", End: "11:00:00"}}
			uc.Locale = "UTC"
		})
		mustReject(t, a, signedJWT(t, ukp, tok, body, testNow), body, "outside times")
	})
	t.Run("jwt not configured", func(t *testing.T) {
		ukp, upub, tok := e.user(t, e.accKP, nil)
		b := newTestAuth(t, AuthConfig{Users: []User{{Nkey: upub}}})
		mustReject(t, b, signedJWT(t, ukp, tok, body, testNow), body, "no operator")
	})
}

func TestJWTSignedByOperatorItself(t *testing.T) {
	e := newJWTEnv(t)
	accJWT, err := e.acc.Encode(e.opKP)
	if err != nil {
		t.Fatal(err)
	}
	a := newTestAuth(t, AuthConfig{Operator: []string{e.opJWT}, ResolverPreload: map[string]string{e.accPub: accJWT}})
	ukp, _, tok := e.user(t, e.accKP, nil)
	mustAuth(t, a, signedJWT(t, ukp, tok, nil, testNow), nil)
}

func TestJWTRevoked(t *testing.T) {
	e := newJWTEnv(t)
	ukp, upub, tok := e.user(t, e.accKP, nil)
	e.acc.RevokeAt(upub, time.Now().Add(time.Minute))
	a := newTestAuth(t, e.config(t))
	mustReject(t, a, signedJWT(t, ukp, tok, nil, testNow), nil, "revoked")
	// Revocations are per user.
	ukp3, _, tok3 := e.user(t, e.accKP, nil)
	mustAuth(t, a, signedJWT(t, ukp3, tok3, nil, testNow), nil)

	e.acc.RevokeAt(jwt.All, time.Now().Add(time.Minute))
	a = newTestAuth(t, e.config(t))
	mustReject(t, a, signedJWT(t, ukp3, tok3, nil, testNow), nil, "all revoked")
}

func TestJWTAccountLimits(t *testing.T) {
	e := newJWTEnv(t)
	e.acc.Limits.DisallowBearer = true
	a := newTestAuth(t, e.config(t))
	_, _, tok := e.user(t, e.accKP, func(uc *jwt.UserClaims) { uc.BearerToken = true })
	r := newReq("POST", "/", nil)
	r.Header.Set(HeaderJWT, tok)
	mustReject(t, a, r, nil, "bearer disallowed")

	e = newJWTEnv(t)
	e.acc.Expires = testNow.Add(time.Hour).Unix()
	a, err := newAuthenticator(e.config(t), func() time.Time { return testNow })
	if err != nil {
		t.Fatal(err)
	}
	ukp, _, tok := e.user(t, e.accKP, nil)
	later := testNow.Add(2 * time.Hour)
	a.now = func() time.Time { return later }
	mustReject(t, a, signedJWT(t, ukp, tok, nil, later), nil, "account expired")
}

func TestJWTStrictSigningKeys(t *testing.T) {
	e := newJWTEnv(t)
	e.acc.StrictSigningKeyUsage = true
	a := newTestAuth(t, e.config(t))
	ukp, _, tok := e.user(t, e.accKP, nil)
	mustReject(t, a, signedJWT(t, ukp, tok, nil, testNow), nil, "account key under strict signing")
	ukp, _, tok = e.user(t, e.accSK, nil)
	mustAuth(t, a, signedJWT(t, ukp, tok, nil, testNow), nil)
}

func TestJWTScopedSigningKey(t *testing.T) {
	e := newJWTEnv(t)
	scopedKP, scopedPub := mustKP(t, nkeys.CreateAccount)
	scope := jwt.NewUserScope()
	scope.Key = scopedPub
	scope.Role = "publisher"
	scope.Template.Pub.Allow.Add("scoped.>")
	e.acc.SigningKeys.AddScopedSigner(scope)
	a := newTestAuth(t, e.config(t))

	ukp, _, tok := e.user(t, scopedKP, func(uc *jwt.UserClaims) { uc.SetScoped(true) })
	id := mustAuth(t, a, signedJWT(t, ukp, tok, nil, testNow), nil)
	if !id.CanPublish("scoped.a") || id.CanPublish("other") {
		t.Fatalf("scoped permissions %+v", id.Permissions)
	}

	ukp, _, tok = e.user(t, scopedKP, func(uc *jwt.UserClaims) { uc.Pub.Allow.Add(">") })
	mustReject(t, a, signedJWT(t, ukp, tok, nil, testNow), nil, "scoped user with own permissions")

	// The template's bearer flag applies.
	scope.Template.BearerToken = true
	a = newTestAuth(t, e.config(t))
	_, _, tok = e.user(t, scopedKP, func(uc *jwt.UserClaims) { uc.SetScoped(true) })
	r := newReq("POST", "/", nil)
	r.Header.Set(HeaderJWT, tok)
	mustAuth(t, a, r, nil)
}

func TestJWTConfigErrors(t *testing.T) {
	e := newJWTEnv(t)
	good := e.config(t)

	// Account signed by an untrusted operator.
	otherOp, _ := mustKP(t, nkeys.CreateOperator)
	foreign, err := e.acc.Encode(otherOp)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAuthenticator(AuthConfig{Operator: good.Operator, ResolverPreload: map[string]string{e.accPub: foreign}}); err == nil {
		t.Fatal("account of an untrusted operator accepted")
	}
	// Account JWT under the wrong key.
	otherAcc, otherAccPub := mustKP(t, nkeys.CreateAccount)
	_ = otherAcc
	if _, err := NewAuthenticator(AuthConfig{Operator: good.Operator, ResolverPreload: map[string]string{otherAccPub: good.ResolverPreload[e.accPub]}}); err == nil {
		t.Fatal("account JWT under another key accepted")
	}
	// Account self-signed.
	self, _ := e.acc.Encode(e.accKP)
	if _, err := NewAuthenticator(AuthConfig{Operator: good.Operator, ResolverPreload: map[string]string{e.accPub: self}}); err == nil {
		t.Fatal("self-signed account accepted")
	}
	// Bad operator JWT / no accounts / no operator.
	for name, cfg := range map[string]AuthConfig{
		"garbage operator":     {Operator: []string{"eyJ.a.b"}, ResolverPreload: good.ResolverPreload},
		"missing file":         {Operator: []string{"/nonexistent/op.jwt"}, ResolverPreload: good.ResolverPreload},
		"no accounts":          {Operator: good.Operator},
		"preload, no operator": {ResolverPreload: good.ResolverPreload},
		"account jwt garbage":  {Operator: good.Operator, ResolverPreload: map[string]string{e.accPub: "nope"}},
		"user jwt as account":  {Operator: good.Operator, ResolverPreload: map[string]string{e.accPub: func() string { _, _, tok := e.user(t, e.accKP, nil); return tok }()}},
		"operator as operator": {Operator: []string{good.ResolverPreload[e.accPub]}, ResolverPreload: good.ResolverPreload},
	} {
		if _, err := NewAuthenticator(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		} else {
			t.Logf("%s: %v", name, err)
		}
	}

	// Expired operator.
	oc := jwt.NewOperatorClaims(e.opPub)
	oc.Expires = time.Now().Add(-time.Hour).Unix()
	expired, err := oc.Encode(e.opKP)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAuthenticator(AuthConfig{Operator: []string{expired}, ResolverPreload: good.ResolverPreload}); err == nil {
		t.Fatal("expired operator accepted")
	}

	// Account not preloaded: a user of another account is rejected.
	a := newTestAuth(t, good)
	acc2, acc2Pub := mustKP(t, nkeys.CreateAccount)
	ukp, upub := mustKP(t, nkeys.CreateUser)
	uc := jwt.NewUserClaims(upub)
	tok, err := uc.Encode(acc2)
	if err != nil {
		t.Fatal(err)
	}
	mustReject(t, a, signedJWT(t, ukp, tok, nil, testNow), nil, "account "+acc2Pub+" not preloaded")
}

func TestSignRequestCreds(t *testing.T) {
	e := newJWTEnv(t)
	a := newTestAuth(t, e.config(t))
	ukp, upub, tok := e.user(t, e.accKP, nil)
	seed, err := ukp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	creds, err := jwt.FormatUserConfig(tok, seed)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("data")
	r := newReq("POST", "/v1/events?x=y", body)
	if err := SignRequestCreds(r, body, creds, testNow); err != nil {
		t.Fatal(err)
	}
	if r.Header.Get(HeaderNkey) != "" || r.Header.Get(HeaderJWT) != tok {
		t.Fatalf("headers %v", r.Header)
	}
	if id := mustAuth(t, a, r, body); id.Name != upub || id.Account != e.accPub {
		t.Fatalf("identity %+v", id)
	}

	if err := SignRequestCreds(newReq("GET", "/", nil), nil, []byte("not creds"), testNow); err == nil {
		t.Fatal("garbage creds accepted")
	}
	accSeed, _ := e.accKP.Seed()
	if err := SignRequestCreds(newReq("GET", "/", nil), nil, []byte(tok+"\n"+string(accSeed)), testNow); err == nil {
		t.Fatal("creds with an account seed accepted")
	}
}

// --- verify_and_map ---

func selfSignedCert(t *testing.T, tmpl *x509.Certificate) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.SerialNumber = big.NewInt(1)
	tmpl.NotBefore = testNow.Add(-time.Hour)
	tmpl.NotAfter = testNow.Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func tlsReq(cert *x509.Certificate) *http.Request {
	r := newReq("GET", "/", nil)
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}
	return r
}

func TestVerifyAndMap(t *testing.T) {
	emailPerms := &Permissions{Publish: &SubjectPermission{Allow: []string{"mail.>"}}}
	def := &Permissions{Publish: &SubjectPermission{Allow: []string{"default.>"}}}
	a := newTestAuth(t, AuthConfig{
		VerifyAndMap: true,
		Users: []User{
			{User: "svc@example.com", Permissions: emailPerms},
			{User: "svc.example.com"},
			{User: "CN=svc,O=Acme"},
			{User: "pw-user", Password: "pw"},
		},
		DefaultPermissions: def,
	})

	cert := selfSignedCert(t, &x509.Certificate{
		Subject:        pkix.Name{CommonName: "svc", Organization: []string{"Acme"}},
		EmailAddresses: []string{"svc@example.com"},
		DNSNames:       []string{"svc.example.com"},
	})
	id := mustAuth(t, a, tlsReq(cert), nil)
	if id.Name != "svc@example.com" || !id.CanPublish("mail.x") {
		t.Fatalf("email mapping %+v", id)
	}

	cert = selfSignedCert(t, &x509.Certificate{
		Subject:  pkix.Name{CommonName: "svc", Organization: []string{"Acme"}},
		DNSNames: []string{"svc.example.com"},
	})
	id = mustAuth(t, a, tlsReq(cert), nil)
	if id.Name != "svc.example.com" || !id.CanPublish("default.x") || id.CanPublish("mail.x") {
		t.Fatalf("dns mapping %+v", id)
	}

	cert = selfSignedCert(t, &x509.Certificate{Subject: pkix.Name{CommonName: "svc", Organization: []string{"Acme"}}})
	if cert.Subject.String() != "CN=svc,O=Acme" {
		t.Fatalf("subject %q", cert.Subject.String())
	}
	if id = mustAuth(t, a, tlsReq(cert), nil); id.Name != "CN=svc,O=Acme" {
		t.Fatalf("subject mapping %+v", id)
	}

	mustReject(t, a, tlsReq(selfSignedCert(t, &x509.Certificate{Subject: pkix.Name{CommonName: "nobody"}})), nil, "unmapped cert")
	mustReject(t, a, tlsReq(selfSignedCert(t, &x509.Certificate{Subject: pkix.Name{CommonName: "x"}, DNSNames: []string{"pw-user"}})), nil, "maps to a user with a password")

	// Unverified certificates do not count.
	r := newReq("GET", "/", nil)
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
	mustReject(t, a, r, nil, "unverified cert")
	// A verify_and_map user cannot log in with an empty password.
	r = newReq("GET", "/", nil)
	r.SetBasicAuth("svc.example.com", "")
	mustReject(t, a, r, nil, "tls user via basic")
	// verify_and_map off: no mapping.
	b := newTestAuth(t, AuthConfig{Users: []User{{User: "pw-user", Password: "pw"}}})
	mustReject(t, b, tlsReq(cert), nil, "verify_and_map off")
}

// --- config ---

func TestNewAuthenticatorErrors(t *testing.T) {
	_, upub := mustKP(t, nkeys.CreateUser)
	_, apub := mustKP(t, nkeys.CreateAccount)
	ukp, _ := mustKP(t, nkeys.CreateUser)
	seed, _ := ukp.Seed()
	cases := map[string]AuthConfig{
		"empty":                       {},
		"token and users":             {Token: "t", Users: []User{{User: "a", Password: "b"}}},
		"token and user":              {Token: "t", User: "a", Password: "b"},
		"user and users":              {User: "a", Password: "b", Users: []User{{User: "c", Password: "d"}}},
		"user without password":       {User: "a"},
		"password without user":       {Password: "a"},
		"bad bcrypt token":            {Token: "$2a$10$tooshort"},
		"bad bcrypt password":         {User: "a", Password: "$2b$nope"},
		"duplicate user":              {Users: []User{{User: "a", Password: "1"}, {User: "a", Password: "2"}}},
		"duplicate nkey":              {Users: []User{{Nkey: upub}, {Nkey: upub}}},
		"nkey with user":              {Users: []User{{Nkey: upub, User: "a"}}},
		"nkey with password":          {Users: []User{{Nkey: upub, Password: "a"}}},
		"account key as nkey":         {Users: []User{{Nkey: apub}}},
		"seed as nkey":                {Users: []User{{Nkey: string(seed)}}},
		"garbage nkey":                {Users: []User{{Nkey: "UABC"}}},
		"user with nothing":           {Users: []User{{}}},
		"no password, no tls":         {Users: []User{{User: "a"}}},
		"verify_and_map no tls users": {VerifyAndMap: true, Users: []User{{User: "a", Password: "b"}}},
		"duplicate tls user":          {VerifyAndMap: true, Users: []User{{User: "a"}, {User: "a"}}},
		"tls and password same name":  {VerifyAndMap: true, Users: []User{{User: "a"}, {User: "a", Password: "p"}}},
		"bad max_skew":                {Token: "t", MaxSkew: "soon"},
		"negative max_skew":           {Token: "t", MaxSkew: "-1m"},
		"bad user permissions":        {Users: []User{{User: "a", Password: "b", Permissions: &Permissions{Publish: &SubjectPermission{Allow: []string{"a..b"}}}}}},
		"bad default permissions":     {Token: "t", DefaultPermissions: &Permissions{Publish: &SubjectPermission{Deny: []string{">.a"}}}},
	}
	for name, cfg := range cases {
		if _, err := NewAuthenticator(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		} else if strings.Contains(err.Error(), "$2") || strings.Contains(err.Error(), string(seed)) {
			t.Errorf("%s: error leaks a secret: %v", name, err)
		} else {
			t.Logf("%s: %v", name, err)
		}
	}
	if _, err := NewAuthenticator(AuthConfig{Users: []User{{Nkey: upub}}, MaxSkew: "30s"}); err != nil {
		t.Fatal(err)
	}
}

func TestLoadAuthConfig(t *testing.T) {
	dir := t.TempDir()
	e := newJWTEnv(t)
	cfg := e.config(t)

	// Operator as a decorated file next to the config, given relatively.
	decorated, err := jwt.DecorateJWT(e.opJWT)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "op.jwt"), decorated, 0o600); err != nil {
		t.Fatal(err)
	}
	// And a raw one by absolute path.
	rawPath := filepath.Join(dir, "raw.jwt")
	if err := os.WriteFile(rawPath, []byte(e.opJWT+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{`"op.jwt"`, `"` + rawPath + `"`, `"` + e.opJWT + `"`} {
		data := `{"operator":[` + op + `],"resolver_preload":{"` + e.accPub + `":"` + cfg.ResolverPreload[e.accPub] + `"},"max_skew":"1m"}`
		path := filepath.Join(dir, "auth.json")
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := LoadAuthConfig(path)
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		a := newTestAuth(t, *loaded)
		if a.maxSkew != time.Minute {
			t.Fatalf("max skew %s", a.maxSkew)
		}
		ukp, _, tok := e.user(t, e.accKP, nil)
		mustAuth(t, a, signedJWT(t, ukp, tok, nil, testNow), nil)
	}

	path := filepath.Join(dir, "bad.json")
	for name, data := range map[string]string{
		"unknown field":        `{"token":"t","tokn":"x"}`,
		"unknown nested field": `{"users":[{"user":"a","password":"b","perms":{}}]}`,
		"trailing data":        `{"token":"t"} {}`,
		"not json":             `token: t`,
	} {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadAuthConfig(path); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := LoadAuthConfig(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("missing file accepted")
	}

	if err := os.WriteFile(path, []byte(`{"users":[{"user":"a","password":"b","permissions":{"publish":{"allow":["x.>"]}}}],"default_permissions":{"subscribe":{"deny":["y"]}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadAuthConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Users[0].Permissions.Publish.Allow[0] != "x.>" || loaded.DefaultPermissions.Subscribe.Deny[0] != "y" {
		t.Fatalf("loaded %+v", loaded)
	}
}

func TestAuthFunc(t *testing.T) {
	var a Authenticator = AuthFunc(func(r *http.Request, body []byte) (*Identity, error) {
		if r.Header.Get("X-Key") == "k" {
			return &Identity{Name: "callout"}, nil
		}
		return nil, ErrUnauthorized
	})
	r := newReq("GET", "/", nil)
	r.Header.Set("X-Key", "k")
	if id := mustAuth(t, a, r, nil); id.Name != "callout" {
		t.Fatal(id)
	}
	mustReject(t, a, newReq("GET", "/", nil), nil, "callout refuses")
}

func TestInTimeRanges(t *testing.T) {
	at := func(h, m int) time.Time { return time.Date(2026, 1, 1, h, m, 0, 0, time.UTC) }
	day := []jwt.TimeRange{{Start: "09:00:00", End: "17:00:00"}}
	night := []jwt.TimeRange{{Start: "22:00:00", End: "06:00:00"}}
	for _, c := range []struct {
		ranges []jwt.TimeRange
		now    time.Time
		want   bool
	}{
		{day, at(9, 0), true},
		{day, at(16, 59), true},
		{day, at(17, 0), false},
		{day, at(8, 59), false},
		{night, at(23, 0), true},
		{night, at(5, 0), true},
		{night, at(12, 0), false},
		{append(day, night...), at(23, 0), true},
	} {
		if got := authInTimeRanges(c.ranges, c.now); got != c.want {
			t.Errorf("%v at %s = %v, want %v", c.ranges, c.now.Format("15:04"), got, c.want)
		}
	}
}

func TestSigningPayload(t *testing.T) {
	got := string(SigningPayload("POST", "h:1", "/p?q=1", "2026-12-11T12:00:00Z", []byte("abc")))
	want := "POST\nh:1\n/p?q=1\n2026-12-11T12:00:00Z\nba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	if got != want {
		t.Fatalf("payload %q", got)
	}
}
