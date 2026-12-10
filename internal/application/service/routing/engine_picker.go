package routing

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var ErrNoEngineTargets = errors.New("no engine targets available")

const (
	HashFNV1aV1  = "fnv1a-v1"
	HashSHA256V2 = "sha256-v2"
)

// EnginePicker selects a rendezvous target. Its zero value preserves legacy routing.
type EnginePicker struct{ useSHA256 bool }

// NewEnginePicker selects the routing version shared with the Scheduler.
func NewEnginePicker(version string) (EnginePicker, error) {
	switch strings.TrimSpace(version) {
	case "", HashFNV1aV1:
		return EnginePicker{}, nil
	case HashSHA256V2:
		return EnginePicker{useSHA256: true}, nil
	default:
		return EnginePicker{}, fmt.Errorf("unknown ENGINE_ROUTING_HASH_VERSION %q (expected %s or %s)", version, HashFNV1aV1, HashSHA256V2)
	}
}

func (p EnginePicker) Pick(dvrID uint64, targets []EngineTarget) (EngineTarget, error) {
	if len(targets) == 0 {
		return EngineTarget{}, ErrNoEngineTargets
	}
	if len(targets) == 1 {
		return targets[0], nil
	}

	// This key format, score and tie-break must match the Gateway.
	var key [96]byte
	prefix := append(strconv.AppendUint(key[:0], dvrID, 10), ':')
	prefixHash := fnv1aString(14695981039346656037, string(prefix))

	best := targets[0]
	var bestScore uint64
	for _, candidate := range targets {
		var score uint64
		if p.useSHA256 {
			sum := sha256.Sum256(append(prefix, candidate.EngineID...))
			score = binary.BigEndian.Uint64(sum[:8])
		} else {
			score = fnv1aString(prefixHash, candidate.EngineID)
		}
		if winsRendezvous(candidate.EngineID, score, best.EngineID, bestScore) {
			best = candidate
			bestScore = score
		}
	}
	return best, nil
}

func winsRendezvous(candidateID string, score uint64, bestID string, bestScore uint64) bool {
	return score > bestScore || (score == bestScore && candidateID < bestID)
}

func fnv1aString(state uint64, value string) uint64 {
	const fnvPrime64 = 1099511628211
	for i := range len(value) {
		state = (state ^ uint64(value[i])) * fnvPrime64
	}
	return state
}
