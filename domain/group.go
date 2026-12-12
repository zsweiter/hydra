package domain

import (
	"errors"
	"fmt"
	"unicode"
	"unicode/utf8"
)

// MaxGroupLen is the longest group name, in bytes.
const MaxGroupLen = 255

// ErrInvalidGroup reports a group name ValidateGroup rejects.
var ErrInvalidGroup = errors.New("invalid group")

// ValidateGroup checks the name of a group of schedules and
// jobs: empty (no group), or at most MaxGroupLen bytes of
// valid UTF-8 without whitespace or control characters, so it
// can be logged, indexed and passed in headers as is.
func ValidateGroup(group string) error {
	if group == "" {
		return nil
	}
	if len(group) > MaxGroupLen {
		return fmt.Errorf("%w: longer than %d bytes", ErrInvalidGroup, MaxGroupLen)
	}
	if !utf8.ValidString(group) {
		return fmt.Errorf("%w: not valid UTF-8", ErrInvalidGroup)
	}

	for _, r := range group {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: %q has whitespace or control characters", ErrInvalidGroup, group)
		}
	}

	return nil
}
