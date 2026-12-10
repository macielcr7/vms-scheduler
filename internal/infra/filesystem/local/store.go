package local

import (
	"context"
	"errors"
	"fmt"
	"os"
)

type Store struct {
	resolver Resolver
}

func NewStore(resolver Resolver) *Store {
	return &Store{resolver: resolver}
}

func (s *Store) Exists(_ context.Context, relativePath string) (bool, error) {
	resolvedPath, err := s.resolver.Resolve(relativePath)
	if err != nil {
		return false, err
	}

	_, err = os.Stat(resolvedPath)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("stat %q: %w", relativePath, err)
}

func (s *Store) Delete(_ context.Context, relativePath string) error {
	resolvedPath, err := s.resolver.Resolve(relativePath)
	if err != nil {
		return err
	}

	if err := os.Remove(resolvedPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("remove %q: %w", relativePath, err)
	}
	return nil
}
