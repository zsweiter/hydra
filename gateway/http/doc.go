// Package httpgateway serves hydra over HTTP: schedules, groups,
// jobs and dead letters of an embedded queue (FromQueue), or the
// definitions of hydra-scheduler (FromBridge), which also takes
// CloudEvents as a producer would publish them to the broker.
//
// It is an addon: a module of its own, left out of a program
// that does not import it. New returns an http.Handler serving
// the routes of what its backend can do (see Capabilities).
//
// Requests authenticate as they would against NATS: token,
// user and password, NKey, decentralized JWT (.creds) or a TLS
// client certificate, and are authorized with NATS publish
// permissions on subjects (see Permissions).
package httpgateway
