package core

import (
	"context"
	"encoding/json"
	"fmt"
)

// DynamicEndpoint describes a dynamically discovered endpoint.
type DynamicEndpoint struct {
	ID                 string
	Code               string
	ProviderName       string
	ProviderCode       string
	ProviderProtocol   string
	URL                string
	APIKey             string
	RealModel          string
	Weight             int
	Priority           int
	Headers            map[string]string
	Metadata           map[string]string
	RequestTypes       []string
	ContextLength      int64
	MaxOutputTokens    int64
	Abilities          []string
	InputPrice         *float64
	OutputPrice        *float64
	CachedPrice        *float64
	CacheCreationPrice *float64

	DialectImplementations []string
	DialectConfigs         map[string]json.RawMessage
}

// DynamicEndpointProvider is the interface for dynamic endpoint providers.
type DynamicEndpointProvider interface {
	GetEndpoints(ctx context.Context, model string) []DynamicEndpoint
}

// DynamicModelAuthoritativeProvider optionally reports whether a model is
// authoritatively known to the dynamic config source even with zero endpoints.
type DynamicModelAuthoritativeProvider interface {
	HasModel(ctx context.Context, model string) bool
}

// DynamicDiscovery fetches endpoint info from a dynamic data source and wraps it as Endpoint instances.
type DynamicDiscovery struct {
	provider DynamicEndpointProvider
}

// NewDynamicDiscovery creates a DynamicDiscovery.
func NewDynamicDiscovery() *DynamicDiscovery {
	return &DynamicDiscovery{}
}

// SetDynamicProvider sets the dynamic endpoint provider.
func (d *DynamicDiscovery) SetDynamicProvider(provider DynamicEndpointProvider) {
	d.provider = provider
}

// List implements core.Discovery.
func (d *DynamicDiscovery) List(ctx context.Context, model string) ([]*Endpoint, error) {
	if d.provider == nil {
		return nil, fmt.Errorf("dynamic provider not configured")
	}

	endpoints := d.provider.GetEndpoints(ctx, model)
	if len(endpoints) == 0 {
		if auth, ok := d.provider.(DynamicModelAuthoritativeProvider); ok && auth.HasModel(ctx, model) {
			return nil, fmt.Errorf("%w for model: %s", ErrNoAvailableEndpoint, model)
		}
		return nil, fmt.Errorf("no dynamic provider configured for model: %s", model)
	}

	result := make([]*Endpoint, 0, len(endpoints))
	for i, de := range endpoints {
		if len(de.RequestTypes) == 0 {
			return nil, fmt.Errorf("dynamic endpoint for model %s (provider %s) has no request_types configured", model, de.ProviderName)
		}
		var apis []RequestType
		for _, capStr := range de.RequestTypes {
			apis = append(apis, RequestType(capStr))
		}

		epID := de.ID
		if epID == "" {
			epID = fmt.Sprintf("%s-%s-%d", de.ProviderName, model, i)
		}
		ep := &Endpoint{
			ID:                 epID,
			Code:               de.Code,
			URL:                de.URL,
			Provider:           de.ProviderName,
			ProviderCode:       de.ProviderCode,
			ProviderProtocol:   de.ProviderProtocol,
			APIKey:             de.APIKey,
			Model:              model,
			UpstreamModel:      de.RealModel,
			Weight:             de.Weight,
			Priority:           de.Priority,
			Headers:            de.Headers,
			Metadata:           de.Metadata,
			InputPrice:         de.InputPrice,
			OutputPrice:        de.OutputPrice,
			CachedPrice:        de.CachedPrice,
			CacheCreationPrice: de.CacheCreationPrice,
			ContextLength:      de.ContextLength,
			MaxOutputTokens:    de.MaxOutputTokens,
			Abilities:          append([]string(nil), de.Abilities...),
			Healthy:            true,
			RequestTypes:       apis,

			DialectImplementations: append([]string(nil), de.DialectImplementations...),
			DialectConfigs:         cloneDialectConfigs(de.DialectConfigs),
		}
		result = append(result, ep)
	}

	return result, nil
}

func cloneDialectConfigs(src map[string]json.RawMessage) map[string]json.RawMessage {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]json.RawMessage, len(src))
	for k, v := range src {
		if v == nil {
			dst[k] = nil
			continue
		}
		dup := make(json.RawMessage, len(v))
		copy(dup, v)
		dst[k] = dup
	}
	return dst
}

// Watch implements core.Discovery.
func (d *DynamicDiscovery) Watch(ctx context.Context, model string) (<-chan []*Endpoint, error) {
	endpoints, err := d.List(ctx, model)
	if err != nil {
		return nil, err
	}

	ch := make(chan []*Endpoint, 1)
	ch <- endpoints

	go func() {
		<-ctx.Done()
		close(ch)
	}()

	return ch, nil
}

// Close implements core.Discovery.
func (d *DynamicDiscovery) Close() error {
	return nil
}
