// Package fuzz centralises Hydra's adversarial test suite:
// fuzzing, stress, edge-case and security tests. It lives
// outside every package so it can attack Hydra the way a
// hostile producer would: arbitrary bytes in every field,
// pathological rules, hostile subjects and targets, and data
// that is never meant to be interpreted as anything.
package fuzz
