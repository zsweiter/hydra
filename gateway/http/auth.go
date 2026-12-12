package httpgateway

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
	"golang.org/x/crypto/bcrypt"
)

// ErrUnauthorized is wrapped by every authentication failure.
var ErrUnauthorized = errors.New("httpgateway: unauthorized")

// DefaultMaxSkew is how far a signed request's HeaderDate may be from
// the gateway's clock, either way, when AuthConfig.MaxSkew is empty.
const DefaultMaxSkew = 5 * time.Minute

// Authenticator tells who sent a request.
type Authenticator interface {
	// Authenticate returns who sent r, whose (already read) body is
	// body. Errors wrap ErrUnauthorized and say why, without secrets:
	// log them, answer 401 without them.
	Authenticate(r *http.Request, body []byte) (*Identity, error)
}

// AuthFunc is an Authenticator written as a function, the
// equivalent of a NATS auth callout.
type AuthFunc func(r *http.Request, body []byte) (*Identity, error)

// Authenticate calls f.
func (f AuthFunc) Authenticate(r *http.Request, body []byte) (*Identity, error) {
	return f(r, body)
}

// AuthConfig mirrors the authorization block of nats-server, plus its
// decentralized JWT settings (operator, MEMORY resolver preload) and
// tls verify_and_map, JSON-encoded.
type AuthConfig struct {
	// Token is a plain or bcrypt ($2a$, $2b$, $2y$) token, sent as
	// "Authorization: Bearer <token>". Tokens carry no permissions.
	Token string `json:"token,omitempty"`
	// User and Password are a single user, sent with HTTP Basic auth.
	// Password is plain or bcrypt.
	User     string `json:"user,omitempty"`
	Password string `json:"password,omitempty"`
	// Users authenticate with HTTP Basic auth (user and password),
	// a signed request (nkey) or a TLS certificate (verify_and_map).
	Users []User `json:"users,omitempty"`
	// DefaultPermissions apply to users without permissions of their own.
	DefaultPermissions *Permissions `json:"default_permissions,omitempty"`
	// Operator holds the trusted operator JWTs, each the JWT itself
	// or the path of a file holding it.
	Operator []string `json:"operator,omitempty"`
	// ResolverPreload maps account public keys to account JWTs, like
	// the nats-server MEMORY resolver.
	ResolverPreload map[string]string `json:"resolver_preload,omitempty"`
	// VerifyAndMap maps a verified TLS client certificate to a user
	// of Users without password or nkey (SAN email, then DNS name,
	// then subject).
	VerifyAndMap bool `json:"verify_and_map,omitempty"`
	// MaxSkew is how far HeaderDate of a signed request may be from
	// the gateway's clock, as a Go duration ("5m", "30s");
	// DefaultMaxSkew when empty.
	MaxSkew string `json:"max_skew,omitempty"`
}

// User is a user of AuthConfig.Users, as in nats-server.
type User struct {
	User string `json:"user,omitempty"`
	// Password is plain or bcrypt; empty for verify_and_map users.
	Password string `json:"password,omitempty"`
	// Nkey is the user's public NKey (starts with U). A user with an
	// nkey has no user name or password.
	Nkey        string       `json:"nkey,omitempty"`
	Permissions *Permissions `json:"permissions,omitempty"`
}

// LoadAuthConfig reads the JSON file at path, rejecting unknown
// fields. Relative operator file paths are resolved against the
// directory of path.
func LoadAuthConfig(path string) (*AuthConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("httpgateway: auth config: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg AuthConfig
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("httpgateway: auth config %s: %w", path, err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("httpgateway: auth config %s: data after the JSON object", path)
	}
	dir := filepath.Dir(path)
	for i, op := range cfg.Operator {
		if !authLooksLikeJWT(op) && !filepath.IsAbs(op) {
			cfg.Operator[i] = filepath.Join(dir, op)
		}
	}
	return &cfg, nil
}

// NewAuthenticator returns the Authenticator cfg describes. It checks
// cfg up front: at least one method, valid user public keys, no
// duplicate users, valid bcrypt hashes and permission subjects,
// operator JWTs that verify, and account JWTs signed by a trusted
// operator or one of its signing keys.
func NewAuthenticator(cfg AuthConfig) (Authenticator, error) {
	return newAuthenticator(cfg, time.Now)
}

// authenticator implements AuthConfig.
type authenticator struct {
	now     func() time.Time
	maxSkew time.Duration

	token *authSecret
	// basic holds the users with a password, by name.
	basic map[string]*authBasicUser
	// nkeyUsers holds the permissions of nkey users, by public key.
	nkeyUsers map[string]*Permissions
	// tlsUsers holds the permissions of verify_and_map users, by name.
	tlsUsers map[string]*Permissions

	jwtMode  bool
	accounts map[string]*authAccount
}

type authBasicUser struct {
	password    *authSecret
	permissions *Permissions
}

// authAccount is a preloaded account and the operator that signed it.
type authAccount struct {
	claims   *jwt.AccountClaims
	operator *jwt.OperatorClaims
}

// authSecret is a plain or bcrypt secret.
type authSecret struct {
	bcrypt bool
	hash   []byte // bcrypt hash, or the sha256 of a plain secret
}

func newAuthSecret(s string) (*authSecret, error) {
	if authIsBcrypt(s) {
		if _, err := bcrypt.Cost([]byte(s)); err != nil {
			return nil, errors.New("invalid bcrypt hash")
		}
		return &authSecret{bcrypt: true, hash: []byte(s)}, nil
	}
	sum := sha256.Sum256([]byte(s))
	return &authSecret{hash: sum[:]}, nil
}

// matches compares in constant time (plain secrets are compared as
// sha256 sums, so their length does not leak either).
func (s *authSecret) matches(got string) bool {
	if s.bcrypt {
		return bcrypt.CompareHashAndPassword(s.hash, []byte(got)) == nil
	}
	sum := sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(s.hash, sum[:]) == 1
}

func authIsBcrypt(s string) bool {
	return strings.HasPrefix(s, "$2a$") || strings.HasPrefix(s, "$2b$") || strings.HasPrefix(s, "$2y$")
}

func newAuthenticator(cfg AuthConfig, now func() time.Time) (*authenticator, error) {
	a := &authenticator{
		now:       now,
		maxSkew:   DefaultMaxSkew,
		basic:     map[string]*authBasicUser{},
		nkeyUsers: map[string]*Permissions{},
		tlsUsers:  map[string]*Permissions{},
		accounts:  map[string]*authAccount{},
	}
	fail := func(format string, args ...any) (*authenticator, error) {
		return nil, fmt.Errorf("httpgateway: auth config: "+format, args...)
	}

	if cfg.MaxSkew != "" {
		d, err := time.ParseDuration(cfg.MaxSkew)
		if err != nil || d <= 0 {
			return fail("max_skew %q is not a positive duration", cfg.MaxSkew)
		}
		a.maxSkew = d
	}
	if err := cfg.DefaultPermissions.validate(); err != nil {
		return fail("default_permissions: %v", err)
	}
	defaults := cfg.DefaultPermissions.clone()

	// Like nats-server: a token excludes users, a single user excludes
	// a users list.
	if cfg.Token != "" && (cfg.User != "" || cfg.Password != "" || len(cfg.Users) > 0) {
		return fail("token cannot be combined with user, password or users")
	}
	if (cfg.User != "" || cfg.Password != "") && len(cfg.Users) > 0 {
		return fail("user and password cannot be combined with users")
	}
	if cfg.Token != "" {
		s, err := newAuthSecret(cfg.Token)
		if err != nil {
			return fail("token: %v", err)
		}
		a.token = s
	}
	if cfg.User != "" || cfg.Password != "" {
		if cfg.User == "" || cfg.Password == "" {
			return fail("user and password go together")
		}
		s, err := newAuthSecret(cfg.Password)
		if err != nil {
			return fail("password: %v", err)
		}
		a.basic[cfg.User] = &authBasicUser{password: s, permissions: defaults}
	}

	for i, u := range cfg.Users {
		if err := u.Permissions.validate(); err != nil {
			return fail("users[%d]: %v", i, err)
		}
		perms := defaults
		if u.Permissions != nil {
			perms = u.Permissions.clone()
		}
		switch {
		case u.Nkey != "":
			if u.User != "" || u.Password != "" {
				return fail("users[%d]: a user with an nkey has no user or password", i)
			}
			if !nkeys.IsValidPublicUserKey(u.Nkey) {
				// Not echoed: it might be a seed pasted by mistake.
				return fail("users[%d]: nkey is not a user public key", i)
			}
			if _, dup := a.nkeyUsers[u.Nkey]; dup {
				return fail("users[%d]: duplicate nkey %q", i, u.Nkey)
			}
			a.nkeyUsers[u.Nkey] = perms
		case u.User == "":
			return fail("users[%d]: no user or nkey", i)
		default:
			if _, dup := a.basic[u.User]; dup {
				return fail("users[%d]: duplicate user %q", i, u.User)
			}
			if _, dup := a.tlsUsers[u.User]; dup {
				return fail("users[%d]: duplicate user %q", i, u.User)
			}
			if u.Password == "" {
				if !cfg.VerifyAndMap {
					return fail("users[%d]: user %q has no password (allowed only with verify_and_map)", i, u.User)
				}
				a.tlsUsers[u.User] = perms
				continue
			}
			s, err := newAuthSecret(u.Password)
			if err != nil {
				return fail("users[%d]: password: %v", i, err)
			}
			a.basic[u.User] = &authBasicUser{password: s, permissions: perms}
		}
	}
	if cfg.VerifyAndMap && len(a.tlsUsers) == 0 {
		return fail("verify_and_map needs users without password to map certificates to")
	}

	if err := a.loadJWT(cfg); err != nil {
		return fail("%v", err)
	}

	if a.token == nil && len(a.basic) == 0 && len(a.nkeyUsers) == 0 && len(a.tlsUsers) == 0 && !a.jwtMode {
		return fail("no authentication method configured")
	}
	return a, nil
}

// loadJWT verifies the trusted operators and the preloaded accounts.
func (a *authenticator) loadJWT(cfg AuthConfig) error {
	if len(cfg.Operator) == 0 {
		if len(cfg.ResolverPreload) > 0 {
			return errors.New("resolver_preload needs a trusted operator")
		}
		return nil
	}
	if len(cfg.ResolverPreload) == 0 {
		return errors.New("operator needs accounts in resolver_preload")
	}
	now := a.now()
	var operators []*jwt.OperatorClaims
	seen := map[string]bool{}
	for i, src := range cfg.Operator {
		tok, err := authReadJWT(src)
		if err != nil {
			return fmt.Errorf("operator[%d]: %v", i, err)
		}
		oc, err := jwt.DecodeOperatorClaims(tok)
		if err != nil {
			return fmt.Errorf("operator[%d]: %v", i, err)
		}
		if !oc.DidSign(oc) {
			return fmt.Errorf("operator[%d] %s: not signed by itself or one of its signing keys", i, oc.Subject)
		}
		if err := authValidateClaims(oc, &oc.ClaimsData, now); err != nil {
			return fmt.Errorf("operator[%d] %s: %v", i, oc.Subject, err)
		}
		if seen[oc.Subject] {
			return fmt.Errorf("operator[%d]: duplicate operator %s", i, oc.Subject)
		}
		seen[oc.Subject] = true
		operators = append(operators, oc)
	}

	for key, tok := range cfg.ResolverPreload {
		ut, err := jwt.ParseUnverified(strings.TrimSpace(tok))
		if err != nil {
			return fmt.Errorf("account %s: %v", key, err)
		}
		if ut.Type() != jwt.AccountClaim {
			return fmt.Errorf("account %s: not an account JWT", key)
		}
		var op *jwt.OperatorClaims
		for _, o := range operators {
			if _, ok := o.ResolveKey(ut.Issuer()); ok {
				op = o
				break
			}
		}
		if op == nil {
			return fmt.Errorf("account %s: not issued by a trusted operator", key)
		}
		c, err := ut.Verify(op.ResolveKey)
		if err != nil {
			return fmt.Errorf("account %s: %v", key, err)
		}
		ac, ok := c.(*jwt.AccountClaims)
		if !ok {
			return fmt.Errorf("account %s: not an account JWT", key)
		}
		if ac.Subject != key {
			return fmt.Errorf("account %s: JWT is for account %s", key, ac.Subject)
		}
		if !op.DidSign(ac) {
			return fmt.Errorf("account %s: not signed by operator %s or its signing keys", key, op.Subject)
		}
		if err := authValidateClaims(ac, &ac.ClaimsData, now); err != nil {
			return fmt.Errorf("account %s: %v", key, err)
		}
		a.accounts[key] = &authAccount{claims: ac, operator: op}
	}
	a.jwtMode = true
	return nil
}

// authReadJWT returns src if it is a JWT, else the JWT in the file
// named src (raw or decorated, as nsc writes them).
func authReadJWT(src string) (string, error) {
	src = strings.TrimSpace(src)
	if authLooksLikeJWT(src) {
		return src, nil
	}

	data, err := os.ReadFile(src)
	if err != nil {
		return "", err
	}

	tok, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		return "", fmt.Errorf("%s: %v", src, err)
	}

	return strings.TrimSpace(tok), nil
}

// authLooksLikeJWT reports whether s is a JWT rather than a path:
// three dot-separated parts with a base64url JSON header.
func authLooksLikeJWT(s string) bool {
	s = strings.TrimSpace(s)
	return strings.HasPrefix(s, "eyJ") && strings.Count(s, ".") == 2 && !strings.ContainsAny(s, "/\\ ")
}

// authValidateClaims runs the claims' own validation without its time
// checks, then checks expiry and not-before against now.
func authValidateClaims(c jwt.Claims, cd *jwt.ClaimsData, now time.Time) error {
	vr := jwt.CreateValidationResults()
	c.Validate(vr)
	if vr.IsBlocking(false) {
		return fmt.Errorf("invalid claims: %v", errors.Join(vr.Errors()...))
	}

	return authCheckTimes(cd, now)
}

func authCheckTimes(cd *jwt.ClaimsData, now time.Time) error {
	if cd.Expires > 0 && now.Unix() > cd.Expires {
		return errors.New("expired")
	}

	if cd.NotBefore > 0 && now.Unix() < cd.NotBefore {
		return errors.New("not yet valid")
	}

	return nil
}

func authFail(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrUnauthorized}, args...)...)
}

// Authenticate tries, in order: a user JWT (HeaderJWT), an NKey
// (HeaderNkey), a bearer token, HTTP Basic auth, then a verified TLS
// client certificate when verify_and_map is on.
func (a *authenticator) Authenticate(r *http.Request, body []byte) (*Identity, error) {
	if r == nil {
		return nil, authFail("no request")
	}

	for _, h := range []string{HeaderJWT, HeaderNkey, HeaderDate, HeaderSignature, "Authorization"} {
		if len(r.Header.Values(h)) > 1 {
			return nil, authFail("header %s given more than once", h)
		}
	}

	if tok := r.Header.Get(HeaderJWT); tok != "" {
		return a.authJWT(r, body, tok)
	}

	if pub := r.Header.Get(HeaderNkey); pub != "" {
		perms, ok := a.nkeyUsers[pub]
		if !ok {
			if !nkeys.IsValidPublicUserKey(pub) {
				// Not echoed: it might be a seed sent by mistake.
				return nil, authFail("%s is not a user public key", HeaderNkey)
			}
			return nil, authFail("unknown nkey %s", pub)
		}
		if err := a.verifySignature(r, body, pub); err != nil {
			return nil, err
		}
		return &Identity{Name: pub, Permissions: perms}, nil
	}

	if authz := r.Header.Get("Authorization"); authz != "" {
		scheme, cred, _ := strings.Cut(authz, " ")
		switch {
		case strings.EqualFold(scheme, "Bearer"):
			if a.token == nil {
				return nil, authFail("token authentication not configured")
			}
			if !a.token.matches(strings.TrimSpace(cred)) {
				return nil, authFail("invalid token")
			}
			return &Identity{Name: "token"}, nil
		case strings.EqualFold(scheme, "Basic"):
			name, pass, ok := r.BasicAuth()
			if !ok {
				return nil, authFail("malformed basic authorization")
			}
			u, found := a.basic[name]
			if !found {
				return nil, authFail("unknown user or invalid password")
			}
			if !u.password.matches(pass) {
				return nil, authFail("unknown user or invalid password")
			}
			return &Identity{Name: name, Permissions: u.permissions}, nil
		default:
			return nil, authFail("unsupported authorization scheme")
		}
	}

	if len(a.tlsUsers) > 0 && r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && len(r.TLS.VerifiedChains[0]) > 0 {
		return a.authTLS(r)
	}

	return nil, authFail("no credentials")
}

// authTLS maps the verified leaf certificate to a user as nats-server
// verify_and_map does: SAN emails, then DNS names, then the subject.
func (a *authenticator) authTLS(r *http.Request) (*Identity, error) {
	cert := r.TLS.VerifiedChains[0][0]
	candidates := append(append([]string{}, cert.EmailAddresses...), cert.DNSNames...)
	candidates = append(candidates, cert.Subject.String())
	for _, name := range candidates {
		if perms, ok := a.tlsUsers[name]; ok {
			return &Identity{Name: name, Permissions: perms}, nil
		}
	}

	return nil, authFail("client certificate %q maps to no user", cert.Subject.String())
}

// verifySignature checks HeaderDate is within maxSkew of now and
// HeaderSignature signs the request with the public key pub.
func (a *authenticator) verifySignature(r *http.Request, body []byte, pub string) error {
	date := r.Header.Get(HeaderDate)
	if date == "" {
		return authFail("missing %s", HeaderDate)
	}

	t, err := time.Parse(time.RFC3339, date)
	if err != nil {
		return authFail("invalid %s", HeaderDate)
	}
	if skew := a.now().Sub(t); skew > a.maxSkew || skew < -a.maxSkew {
		return authFail("%s off by %s (max %s)", HeaderDate, skew.Round(time.Second), a.maxSkew)
	}

	enc := r.Header.Get(HeaderSignature)
	if enc == "" {
		return authFail("missing %s", HeaderSignature)
	}

	sig, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil {
		return authFail("invalid %s encoding", HeaderSignature)
	}

	kp, err := nkeys.FromPublicKey(pub)
	if err != nil {
		return authFail("invalid public key %s", pub)
	}

	payload := SigningPayload(r.Method, authRequestHost(r), authRequestURI(r), date, body)
	if err := kp.Verify(payload, sig); err != nil {
		return authFail("signature does not verify for %s", pub)
	}
	return nil
}

// authJWT authenticates a user JWT as nats-server does in operator
// mode, with the request signature standing in for the signed nonce.
func (a *authenticator) authJWT(r *http.Request, body []byte, tok string) (*Identity, error) {
	if !a.jwtMode {
		return nil, authFail("JWT authentication not configured")
	}

	now := a.now()
	ut, err := jwt.ParseUnverified(tok)
	if err != nil {
		return nil, authFail("invalid user JWT: %v", err)
	}
	if ut.Type() != jwt.UserClaim {
		return nil, authFail("not a user JWT")
	}

	accID := ut.IssuerAccount()
	if accID == "" {
		accID = ut.Issuer()
	}

	acc, ok := a.accounts[accID]
	if !ok {
		return nil, authFail("account %s is not known", accID)
	}

	ac := acc.claims
	c, err := ut.Verify(ac.ResolveKey)
	if err != nil {
		return nil, authFail("user JWT not signed by account %s or its signing keys: %v", accID, err)
	}

	uc, ok := c.(*jwt.UserClaims)
	if !ok {
		return nil, authFail("not a user JWT")
	}
	if err := authValidateClaims(uc, &uc.ClaimsData, now); err != nil {
		return nil, authFail("user %s: %v", uc.Subject, err)
	}
	if !ac.DidSignWithStrict(uc, acc.operator.StrictSigningKeyUsage) {
		return nil, authFail("user %s: issuer %s is not a signing key of account %s", uc.Subject, uc.Issuer, ac.Subject)
	}
	if err := authCheckTimes(&acc.operator.ClaimsData, now); err != nil {
		return nil, authFail("operator %s: %v", acc.operator.Subject, err)
	}
	if err := authCheckTimes(&ac.ClaimsData, now); err != nil {
		return nil, authFail("account %s: %v", ac.Subject, err)
	}
	if ac.IsClaimRevoked(uc) {
		return nil, authFail("user %s is revoked", uc.Subject)
	}

	upl := uc.UserPermissionLimits
	if scope, ok := ac.SigningKeys.GetScope(uc.Issuer); ok && scope != nil {
		if err := scope.ValidateScopedSigner(uc); err != nil {
			return nil, authFail("user %s: %v", uc.Subject, err)
		}
		us, ok := scope.(*jwt.UserScope)
		if !ok {
			return nil, authFail("user %s: unsupported signing key scope", uc.Subject)
		}
		upl = us.Template.Clone()
	}

	if upl.BearerToken {
		if ac.Limits.DisallowBearer {
			return nil, authFail("user %s: account %s disallows bearer tokens", uc.Subject, ac.Subject)
		}
	} else {
		pub := uc.SubjectPublicKey()
		if pub == "" {
			return nil, authFail("user %s: no public key", uc.Subject)
		}
		if err := a.verifySignature(r, body, pub); err != nil {
			return nil, err
		}
	}
	if err := authCheckLimits(r, &upl, now); err != nil {
		return nil, authFail("user %s: %v", uc.Subject, err)
	}
	return &Identity{Name: uc.Subject, Account: ac.Subject, Permissions: authJWTPermissions(&upl.Permissions)}, nil
}

// authCheckLimits enforces the user limits that make sense over HTTP:
// allowed connection types (an HTTP request counts as STANDARD),
// source CIDRs (against r.RemoteAddr) and connect time ranges.
func authCheckLimits(r *http.Request, upl *jwt.UserPermissionLimits, now time.Time) error {
	if len(upl.AllowedConnectionTypes) > 0 && !upl.AllowedConnectionTypes.Contains(jwt.ConnectionTypeStandard) {
		return fmt.Errorf("connection type %s not allowed", jwt.ConnectionTypeStandard)
	}
	if len(upl.Src) > 0 {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
		}
		ip, err := netip.ParseAddr(host)
		if err != nil {
			return errors.New("source address unknown, user is restricted to src CIDRs")
		}
		ip = ip.Unmap()
		allowed := false
		for _, s := range upl.Src {
			if p, err := netip.ParsePrefix(strings.TrimSpace(s)); err == nil && p.Contains(ip) {
				allowed = true
				break
			}
		}
		if !allowed {
			return fmt.Errorf("source %s not allowed", ip)
		}
	}
	if len(upl.Times) > 0 {
		loc := time.Local
		if upl.Locale != "" {
			l, err := time.LoadLocation(upl.Locale)
			if err != nil {
				return fmt.Errorf("times_location %q: %v", upl.Locale, err)
			}
			loc = l
		}
		if !authInTimeRanges(upl.Times, now.In(loc)) {
			return errors.New("outside allowed connect times")
		}
	}
	return nil
}

// authInTimeRanges reports whether the clock time of now falls in one
// of ranges ("15:04:05" start and end); a range whose end is before
// its start spans midnight.
func authInTimeRanges(ranges []jwt.TimeRange, now time.Time) bool {
	const layout = "15:04:05"
	day := now.Hour()*3600 + now.Minute()*60 + now.Second()
	for _, tr := range ranges {
		s, err1 := time.Parse(layout, tr.Start)
		e, err2 := time.Parse(layout, tr.End)
		if err1 != nil || err2 != nil {
			continue
		}
		start := s.Hour()*3600 + s.Minute()*60 + s.Second()
		end := e.Hour()*3600 + e.Minute()*60 + e.Second()
		if start <= end {
			if day >= start && day < end {
				return true
			}
		} else if day >= start || day < end {
			return true
		}
	}
	return false
}

// authJWTPermissions converts JWT permissions; empty ones allow all.
func authJWTPermissions(p *jwt.Permissions) *Permissions {
	conv := func(jp jwt.Permission) *SubjectPermission {
		if jp.Empty() {
			return nil
		}
		return &SubjectPermission{
			Allow: append([]string(nil), jp.Allow...),
			Deny:  append([]string(nil), jp.Deny...),
		}
	}

	pub, sub := conv(p.Pub), conv(p.Sub)
	if pub == nil && sub == nil {
		return nil
	}

	return &Permissions{Publish: pub, Subscribe: sub}
}
