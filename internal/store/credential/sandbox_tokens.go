package credential

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/woxQAQ/silo/internal/auth"
	"github.com/woxQAQ/silo/internal/errs"
)

const sandboxTokensNamespace = "sandboxes"

// ValidSandboxTokenID reports whether id is a safe single-segment sandbox token filename.
func ValidSandboxTokenID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			continue
		}
		return false
	}
	return true
}

// EnsureSandboxToken returns the stored token for one sandbox, exclusively
// creating a high-entropy token when none exists and committedDigest is empty.
func (s *Store) EnsureSandboxToken(sandboxID, committedDigest string) (string, error) {
	if !ValidSandboxTokenID(sandboxID) {
		return "", errs.Fail(ErrInvalid, "credential.ensure_sandbox_token")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	token, err := s.readSandboxTokenLocked(sandboxID)
	if err == nil {
		if committedDigest != "" && auth.TokenDigest(token) != committedDigest {
			return "", fmt.Errorf("%w: sandbox %s credential file disagrees with its committed digest", ErrRecovery, sandboxID)
		}
		return token, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if committedDigest != "" {
		return "", fmt.Errorf("%w: committed token for sandbox %s is missing; refusing a different value", ErrRecovery, sandboxID)
	}
	var entropy [32]byte
	if _, err = rand.Read(entropy[:]); err != nil {
		return "", err
	}
	token = hex.EncodeToString(entropy[:])
	if err = s.createFileLocked(sandboxTokensNamespace, sandboxID, []byte(token)); err != nil {
		if errors.Is(err, os.ErrExist) {
			return s.readSandboxTokenLocked(sandboxID)
		}
		return "", err
	}
	return token, nil
}

// ReadSandboxToken verifies the stored file identity before returning the token truth.
func (s *Store) ReadSandboxToken(sandboxID string) (string, error) {
	if !ValidSandboxTokenID(sandboxID) {
		return "", errs.Fail(ErrInvalid, "credential.read_sandbox_token")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readSandboxTokenLocked(sandboxID)
}

func (s *Store) readSandboxTokenLocked(sandboxID string) (string, error) {
	body, err := s.readFileLocked(sandboxTokensNamespace, sandboxID)
	if err != nil {
		return "", err
	}
	token := strings.TrimRight(string(body), "\n")
	if token == "" {
		return "", fmt.Errorf("%w: sandbox %s token file is empty", ErrRecovery, sandboxID)
	}
	return token, nil
}

// SandboxTokenIDs lists stored sandbox token identities for backup inventory.
func (s *Store) SandboxTokenIDs() ([]string, error) {
	return s.ListFiles(sandboxTokensNamespace)
}
