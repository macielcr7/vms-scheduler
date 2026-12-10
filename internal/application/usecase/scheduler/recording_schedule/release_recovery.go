package recording_schedule

import "sync"

type ReleaseRecovery struct {
	OwnerToken   string
	ErrorMessage string
}

type MemoryReleaseRecoveryStore struct {
	mu    sync.Mutex
	items map[string]ReleaseRecovery
}

func NewMemoryReleaseRecoveryStore() *MemoryReleaseRecoveryStore {
	return &MemoryReleaseRecoveryStore{
		items: make(map[string]ReleaseRecovery),
	}
}

func (s *MemoryReleaseRecoveryStore) Remember(scope, key, ownerToken, errorMessage string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.items == nil {
		s.items = make(map[string]ReleaseRecovery)
	}
	s.items[releaseRecoveryKey(scope, key)] = ReleaseRecovery{
		OwnerToken:   ownerToken,
		ErrorMessage: errorMessage,
	}
}

func (s *MemoryReleaseRecoveryStore) Load(scope, key string) (ReleaseRecovery, bool) {
	if s == nil {
		return ReleaseRecovery{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	recovery, ok := s.items[releaseRecoveryKey(scope, key)]
	return recovery, ok
}

func (s *MemoryReleaseRecoveryStore) Forget(scope, key string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, releaseRecoveryKey(scope, key))
}

func releaseRecoveryKey(scope, key string) string {
	return scope + "\x00" + key
}
