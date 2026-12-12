package httpgateway

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// Headers of a signed request. HTTP is stateless, so instead of
// signing the nonce nats-server sends on connect, a client signs the
// request itself (see SigningPayload) with its NKey.
const (
	HeaderNkey      = "Hydra-Nkey"
	HeaderJWT       = "Hydra-JWT"
	HeaderDate      = "Hydra-Date"      // RFC 3339, UTC
	HeaderSignature = "Hydra-Signature" // base64 raw URL encoding (as NATS signs nonces)
)

// SigningPayload is what a request's signature covers:
//
//	METHOD "\n" HOST "\n" REQUEST-URI "\n" DATE "\n" hex(sha256(body))
//
// REQUEST-URI is the path and query as sent; the hash is lowercase hex.
func SigningPayload(method, host, requestURI, date string, body []byte) []byte {
	sum := sha256.Sum256(body)
	var b strings.Builder
	b.Grow(len(method) + len(host) + len(requestURI) + len(date) + 4 + 2*len(sum))
	b.WriteString(method)
	b.WriteByte('\n')
	b.WriteString(host)
	b.WriteByte('\n')
	b.WriteString(requestURI)
	b.WriteByte('\n')
	b.WriteString(date)
	b.WriteByte('\n')
	b.WriteString(hex.EncodeToString(sum[:]))
	return []byte(b.String())
}

// SignRequest signs r, whose body is body, with kp at now: it sets
// HeaderDate, HeaderSignature and HeaderJWT when jwt is not empty,
// else HeaderNkey with the key pair's public key. Sign last: a
// change to the method, host, URL or body afterwards voids it.
func SignRequest(r *http.Request, body []byte, kp nkeys.KeyPair, jwt string, now time.Time) error {
	if r == nil || kp == nil {
		return errors.New("httpgateway: sign: nil request or key pair")
	}

	date := now.UTC().Format(time.RFC3339)
	sig, err := kp.Sign(SigningPayload(r.Method, authRequestHost(r), authRequestURI(r), date, body))
	if err != nil {
		return fmt.Errorf("httpgateway: sign: %w", err)
	}
	if jwt != "" {
		r.Header.Del(HeaderNkey)
		r.Header.Set(HeaderJWT, jwt)
	} else {
		pub, err := kp.PublicKey()
		if err != nil {
			return fmt.Errorf("httpgateway: sign: %w", err)
		}
		r.Header.Del(HeaderJWT)
		r.Header.Set(HeaderNkey, pub)
	}
	r.Header.Set(HeaderDate, date)
	r.Header.Set(HeaderSignature, base64.RawURLEncoding.EncodeToString(sig))
	return nil
}

// SignRequestCreds signs r with the contents of a NATS .creds file
// (user JWT and seed), as nats.UserCredentials does on connect.
func SignRequestCreds(r *http.Request, body []byte, creds []byte, now time.Time) error {
	tok, err := jwt.ParseDecoratedJWT(creds)
	if err != nil {
		return fmt.Errorf("httpgateway: creds: %w", err)
	}

	tok = strings.TrimSpace(tok)
	if tok == "" {
		return errors.New("httpgateway: creds: no user JWT")
	}

	kp, err := jwt.ParseDecoratedUserNKey(creds)
	if err != nil {
		return fmt.Errorf("httpgateway: creds: %w", err)
	}

	defer kp.Wipe()
	return SignRequest(r, body, kp, tok, now)
}

// authRequestHost is the host a request is signed and verified for:
// r.Host, or for an outgoing request without one, its URL's host.
func authRequestHost(r *http.Request) string {
	if r.Host != "" || r.URL == nil {
		return r.Host
	}
	return r.URL.Host
}

// authRequestURI is the path and query a request is signed and
// verified for: r.RequestURI on the server, the URL's otherwise.
func authRequestURI(r *http.Request) string {
	if r.RequestURI != "" || r.URL == nil {
		return r.RequestURI
	}
	return r.URL.RequestURI()
}
