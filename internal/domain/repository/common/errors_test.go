package common

import (
	"errors"
	"testing"
)

func TestRepositoryErrors_AreDistinctSentinels(t *testing.T) {
	if !errors.Is(ErrNotFound, ErrNotFound) {
		t.Fatalf("ErrNotFound is not self-identical")
	}
	if ErrNotFound == ErrUnavailable || ErrNotFound == ErrInvalidArgument || ErrUnavailable == ErrInvalidArgument {
		t.Fatalf("repository errors are not distinct")
	}
}
