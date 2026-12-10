package routers

import "github.com/tokenlive/tokenlive-gateway/pkg/core"

// PinnedEndpointRouter restricts candidate endpoints to the pinned physical endpoint
// or provider credential when a stateful request requires endpoint pinning.
type PinnedEndpointRouter struct{}

// NewPinnedEndpointRouter creates a PinnedEndpointRouter.
func NewPinnedEndpointRouter() *PinnedEndpointRouter {
	return &PinnedEndpointRouter{}
}

func (r *PinnedEndpointRouter) Name() string { return "pinned_endpoint" }

func (r *PinnedEndpointRouter) Route(gctx *core.GatewayContext, endpoints []*core.Endpoint) []*core.Endpoint {
	if gctx == nil || !gctx.PinEndpointRequired {
		return endpoints
	}

	var result []*core.Endpoint
	switch {
	case gctx.PinnedEndpointID != "":
		for _, ep := range endpoints {
			if ep != nil && ep.ID == gctx.PinnedEndpointID {
				if gctx.PinnedUpstreamKeyHash != "" && core.HashUpstreamKey(ep.APIKey) != gctx.PinnedUpstreamKeyHash {
					continue
				}
				result = append(result, ep)
			}
		}
	case gctx.PinnedProviderCode != "":
		for _, ep := range endpoints {
			if ep != nil &&
				effectiveProviderCode(ep) == gctx.PinnedProviderCode &&
				core.HashUpstreamKey(ep.APIKey) == gctx.PinnedUpstreamKeyHash {
				result = append(result, ep)
			}
		}
	}
	return result
}

func effectiveProviderCode(ep *core.Endpoint) string {
	if ep == nil {
		return ""
	}
	if ep.ProviderCode != "" {
		return ep.ProviderCode
	}
	return ep.Provider
}
