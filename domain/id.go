package domain

import (
	"crypto/rand"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

type ID ulid.ULID

var ZeroValue = ID{}

// entropy is a monotonic ULID entropy source. It is wrapped
// with a mutex because MonotonicEntropy is not thread-safe
// but still much faster than calling crypto/rand per ULID.
var entropy = &lockedEntropy{
	inner: ulid.Monotonic(rand.Reader, 0),
}

type lockedEntropy struct {
	mu    sync.Mutex
	inner io.Reader
}

func (e *lockedEntropy) Read(p []byte) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.inner.Read(p)
}

func New() (ID, error) {
	ms := ulid.Timestamp(time.Now())
	id, err := ulid.New(ms, entropy)
	if err != nil {
		return ID{}, err
	}

	return ID(id), nil
}

func MustNewID() ID {
	id, err := New()
	if err != nil {
		panic(err)
	}

	return id
}

func Parse(s string) (ID, error) {
	parsed, err := parseAny(s)
	if err != nil {
		return ID{}, err
	}

	return ID(parsed), nil
}

// parseAny decodes a ULID from the canonical 26-character
// form, or from the 32-character hex form String, Value and
// MarshalJSON produce. Parse must accept what the type encodes:
// an ID that does not round trip corrupts lookups made from
// persisted or serialized values.
func parseAny(s string) (ulid.ULID, error) {
	u, err := ulid.Parse(s)
	if err == nil {
		return u, nil
	}
	if len(s) == 32 {
		if b, hexErr := hex.DecodeString(s); hexErr == nil {
			var parsed ulid.ULID
			copy(parsed[:], b)
			return parsed, nil
		}
	}
	return ulid.ULID{}, err
}

func MustParse(s string) ID {
	id, err := Parse(s)
	if err != nil {
		panic(err)
	}

	return id
}

func NewZero() ID {
	return ID(ulid.ULID{})
}

// String returns the string representation of the ULID.
func (id ID) String() string {
	u := ulid.ULID(id)
	return hex.EncodeToString(u[:])
}

// MarshalJSON implements the json.Marshaler interface.
func (id ID) MarshalJSON() ([]byte, error) {
	return json.Marshal(id.String())
}

// UnmarshalJSON implements the json.Unmarshaler interface.
func (id *ID) UnmarshalJSON(b []byte) error {
	var s string

	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}

	parsed, err := parseAny(s)
	if err != nil {
		return fmt.Errorf("invalid ULID: %w", err)
	}

	*id = ID(parsed)
	return nil
}

// Value implements the driver.Valuer interface for database compatibility.
func (id ID) Value() (driver.Value, error) {
	return id.String(), nil
}

func (id ID) IsZero() bool {
	return id == ZeroValue
}

// Scan implements the sql.Scanner interface for database compatibility.
func (id *ID) Scan(value any) error {
	if value == nil {
		*id = ID{}
		return nil
	}

	switch v := value.(type) {

	case string:
		parsed, err := parseAny(v)
		if err != nil {
			return fmt.Errorf("failed to parse ULID string: %w", err)
		}
		*id = ID(parsed)
		return nil

	case []byte:
		parsed, err := parseAny(string(v))
		if err != nil {
			return fmt.Errorf("failed to parse ULID bytes: %w", err)
		}
		*id = ID(parsed)
		return nil

	default:
		return fmt.Errorf("unsupported type for ULID: %T", value)
	}
}

func (id ID) Equals(other ID) bool {
	return id == other
}

func FromString(s string) (ID, error) {
	parsed, err := parseAny(s)
	if err != nil {
		return ID{}, err
	}
	return ID(parsed), nil
}

func FromStringPtr(s *string) *ID {
	if s == nil {
		return nil
	}

	id, err := FromString(*s)
	if err != nil {
		return nil
	}

	return &id
}

func IfNil(id *ID, defaultID ID) ID {
	if id == nil {
		return defaultID
	}
	return *id
}

func IsZero(id ID) bool {
	return ulid.ULID(id) == ulid.ULID{}
}
