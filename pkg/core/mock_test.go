package core

import (
	"context"
	"errors"
	"sync"
	"time"
)

type mockInteractionEntry struct {
	binding   InteractionBinding
	expiresAt time.Time
}

// ===== mockStateStore =====
type mockStateStore struct {
	mu           sync.Mutex
	latency      map[string]time.Duration
	ttft         map[string]time.Duration
	interactions map[string]mockInteractionEntry
}

func newMockStateStore() *mockStateStore {
	return &mockStateStore{
		latency:      make(map[string]time.Duration),
		ttft:         make(map[string]time.Duration),
		interactions: make(map[string]mockInteractionEntry),
	}
}

func (m *mockStateStore) RecordLatency(ctx context.Context, endpointID string, latency time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.latency[endpointID] = latency
	return nil
}

func (m *mockStateStore) GetAvgLatency(ctx context.Context, endpointID string, window time.Duration) (time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if lat, ok := m.latency[endpointID]; ok {
		return lat, nil
	}
	return 0, nil
}

func (m *mockStateStore) RecordTTFT(ctx context.Context, endpointID string, ttft time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ttft[endpointID] = ttft
	return nil
}

func (m *mockStateStore) GetAvgTTFT(ctx context.Context, endpointID string, window time.Duration) (time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if v, ok := m.ttft[endpointID]; ok {
		return v, nil
	}
	return 0, nil
}

func (m *mockStateStore) RateLimitIncr(ctx context.Context, key string, tokens int64, window time.Duration) (int64, error) {
	return 10000, nil
}

func (m *mockStateStore) RateLimitRefund(ctx context.Context, key string, tokens int64) error {
	return nil
}

func (m *mockStateStore) RateLimitTake(ctx context.Context, key string, tokens int64, limit int64, capacity int64, window time.Duration, now time.Time) (bool, int64, error) {
	return true, capacity - tokens, nil
}

func (m *mockStateStore) RateLimitAdjust(ctx context.Context, key string, tokens int64, rate int64, capacity int64, window time.Duration, now time.Time) (int64, error) {
	return capacity - tokens, nil
}

func (m *mockStateStore) GetEMA(ctx context.Context, key string) (float64, error) {
	return 0, nil
}

func (m *mockStateStore) UpdateEMA(ctx context.Context, key string, actual int64, alpha float64) (float64, error) {
	return 0, nil
}

func (m *mockStateStore) SaveInteractionBinding(ctx context.Context, binding *InteractionBinding, ttl time.Duration) error {
	if binding == nil || binding.InteractionID == "" {
		return errors.New("interaction binding and interaction_id are required")
	}
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	now := time.Now()
	stored := *binding
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = now.UTC()
	} else {
		stored.CreatedAt = stored.CreatedAt.UTC()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.interactions == nil {
		m.interactions = make(map[string]mockInteractionEntry)
	}
	m.interactions[stored.InteractionID] = mockInteractionEntry{
		binding:   stored,
		expiresAt: now.Add(ttl),
	}
	return nil
}

func (m *mockStateStore) GetInteractionBinding(ctx context.Context, interactionID string) (*InteractionBinding, error) {
	if interactionID == "" {
		return nil, nil
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.interactions[interactionID]
	if !ok {
		return nil, nil
	}
	if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
		delete(m.interactions, interactionID)
		return nil, nil
	}
	copied := entry.binding
	return &copied, nil
}

func (m *mockStateStore) DeleteInteractionBinding(ctx context.Context, interactionID string) error {
	if interactionID == "" {
		return nil
	}
	m.mu.Lock()
	delete(m.interactions, interactionID)
	m.mu.Unlock()
	return nil
}

func (m *mockStateStore) ClaimInteractionUsageSettlement(ctx context.Context, interactionID string, ttl time.Duration) (bool, error) {
	if interactionID == "" {
		return false, errors.New("interaction_id is required")
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.interactions[interactionID]
	if !ok {
		return false, nil
	}
	if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
		delete(m.interactions, interactionID)
		return false, nil
	}
	if entry.binding.UsageSettled {
		return false, nil
	}
	entry.binding.UsageSettled = true
	if entry.expiresAt.IsZero() && ttl > 0 {
		entry.expiresAt = now.Add(ttl)
	}
	m.interactions[interactionID] = entry
	return true, nil
}

func (m *mockStateStore) Close() error { return nil }

// ===== mockDiscovery =====
type mockDiscovery struct {
	endpoints []*Endpoint
	err       error
}

func (m *mockDiscovery) List(ctx context.Context, model string) ([]*Endpoint, error) {
	return m.endpoints, m.err
}

func (m *mockDiscovery) Watch(ctx context.Context, model string) (<-chan []*Endpoint, error) {
	ch := make(chan []*Endpoint)
	close(ch)
	return ch, nil
}

func (m *mockDiscovery) Close() error { return nil }

// ===== mockProvider =====
type mockProvider struct {
	name      string
	invokeErr error
}

func (p *mockProvider) Name() string                { return p.name }
func (p *mockProvider) Type() ProviderType          { return ProviderOpenAI }
func (p *mockProvider) RequestTypes() []RequestType { return []RequestType{RequestTypeChatCompletion} }
func (p *mockProvider) Invoke(gctx *GatewayContext) error {
	return p.invokeErr
}
func (p *mockProvider) HealthCheck(ctx context.Context) error { return nil }
func (p *mockProvider) ValidateConfig() error                 { return nil }

// ===== mockLoadBalancer =====
type mockLoadBalancer struct {
	provider  Provider
	callCount int
}

func (m *mockLoadBalancer) Select(gctx *GatewayContext, endpoints []*Endpoint) Invoker {
	m.callCount++
	if len(endpoints) == 0 {
		return nil
	}
	return &ProviderInvoker{Provider: m.provider, endpoint: endpoints[0]}
}

// ===== ProviderInvoker =====
type ProviderInvoker struct {
	Provider Provider
	endpoint *Endpoint
}

func (pi *ProviderInvoker) Invoke(gctx *GatewayContext) error {
	gctx.SelectedInvoker = pi
	gctx.SelectedEndpoint = pi.endpoint
	gctx.UpstreamConnect = time.Now()
	if pi.Provider == nil {
		return nil
	}
	return pi.Provider.Invoke(gctx)
}

func (pi *ProviderInvoker) Endpoint() *Endpoint {
	return pi.endpoint
}
