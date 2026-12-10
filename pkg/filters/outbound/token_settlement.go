package outbound

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
	"github.com/tokenlive/tokenlive-gateway/pkg/filters/inbound"
	"github.com/tokenlive/tokenlive-gateway/pkg/limiter"
	"github.com/tokenlive/tokenlive-gateway/pkg/usage"

	"go.uber.org/zap"
)

const defaultInteractionBindingTTL = 7 * 24 * time.Hour

type interactionsSettlementDecision struct {
	proceed          bool
	directPostCharge bool
	refundOnly       bool
}

// CreditsDeductor deducts user credits (for decoupling and tests).
type CreditsDeductor interface {
	DeductCredits(ctx context.Context, apiKey string, credits int64) (int64, error)
}

// TokenSettlementFilter settles estimated vs actual tokens and deducts credits after a request.
type TokenSettlementFilter struct {
	stateStore      core.StateStore
	creditsDeductor CreditsDeductor
	logger          *zap.Logger
}

// NewTokenSettlementFilter creates a TokenSettlementFilter.
func NewTokenSettlementFilter(ss core.StateStore, cd CreditsDeductor, logger *zap.Logger) *TokenSettlementFilter {
	return &TokenSettlementFilter{
		stateStore:      ss,
		creditsDeductor: cd,
		logger:          logger,
	}
}

func (f *TokenSettlementFilter) Name() string                        { return "token_settlement" }
func (f *TokenSettlementFilter) Order() int                          { return 10 }
func (f *TokenSettlementFilter) Criticality() core.FilterCriticality { return core.Critical }

func (f *TokenSettlementFilter) OnResponse(gctx *core.GatewayContext) error {
	settled := finalizeUsage(gctx)
	settlementCtx := settlementContext(gctx)

	decision, err := f.handleInteractionsSettlement(gctx, settlementCtx, &settled)
	if err != nil {
		return err
	}
	if !decision.proceed {
		if decision.refundOnly {
			return f.reconcileLimits(gctx, settled, false)
		}
		return nil
	}

	// Credits: settle successful requests and client-aborted streams with finalized usage.
	if gctx.UserID != "" && settled.billable && f.creditsDeductor != nil {
		creditsToDeduct := int64(settled.costYuan*1_000_000.0 + 0.5) // round to micro-yuan

		if creditsToDeduct > 0 {
			newCredits, err := f.creditsDeductor.DeductCredits(settlementCtx, gctx.APIKey, creditsToDeduct)
			if err != nil {
				// Return error to trigger compensation
				if f.logger != nil {
					f.logger.Error("failed to deduct credits",
						zap.String("user_id", gctx.UserID),
						zap.String("api_key", redactKey(gctx.APIKey)),
						zap.Int64("credits", creditsToDeduct),
						zap.Error(err))
				}
				return err
			}

			if f.logger != nil {
				f.logger.Debug("credits deducted successfully",
					zap.String("user_id", gctx.UserID),
					zap.Int64("credits", creditsToDeduct),
					zap.Int64("new_credits", newCredits))
			}
		}
	}

	err = f.reconcileLimits(gctx, settled, decision.directPostCharge)
	// Read all quota estimates before publishing this response's output sample.
	if settled.billable {
		f.updateOutputEMA(gctx, settled.tokens.OutputTokens)
	}
	return err
}

func settlementContext(gctx *core.GatewayContext) context.Context {
	if gctx == nil || gctx.Ctx == nil {
		return context.Background()
	}
	if errors.Is(gctx.Err, core.ErrClientDisconnected) {
		return context.WithoutCancel(gctx.Ctx)
	}
	return gctx.Ctx
}

func limitSettlementContext(gctx *core.GatewayContext) context.Context {
	if gctx == nil || gctx.Ctx == nil {
		return context.Background()
	}
	return context.WithoutCancel(gctx.Ctx)
}

func (f *TokenSettlementFilter) handleInteractionsSettlement(
	gctx *core.GatewayContext,
	settlementCtx context.Context,
	settled *usageSettlement,
) (interactionsSettlementDecision, error) {
	if gctx == nil || gctx.RequestType != core.RequestTypeGeminiInteractions {
		return interactionsSettlementDecision{proceed: true}, nil
	}

	switch gctx.InteractionOp {
	case core.InteractionOpDelete:
		zeroInteractionUsage(gctx, settled)
		return interactionsSettlementDecision{proceed: false}, nil

	case core.InteractionOpCreate:
		if gctx.InteractionBackground && !isInteractionTerminalOrUsed(gctx) {
			zeroInteractionUsage(gctx, settled)
			return interactionsSettlementDecision{proceed: false, refundOnly: true}, nil
		}
		if !settled.billable {
			zeroInteractionUsage(gctx, settled)
			return interactionsSettlementDecision{proceed: false, refundOnly: true}, nil
		}
		if gctx.InteractionStore != nil && !*gctx.InteractionStore {
			return interactionsSettlementDecision{proceed: true}, nil
		}
		if gctx.InteractionUsageSettled {
			zeroInteractionUsage(gctx, settled)
			setInteractionTag(gctx, "interaction_usage_already_settled", "true")
			return interactionsSettlementDecision{proceed: false, refundOnly: true}, nil
		}
		if gctx.InteractionID == "" {
			return interactionsSettlementDecision{proceed: true}, nil
		}
		claimed, err := f.claimInteractionSettlement(settlementCtx, gctx)
		if err != nil {
			if f.logger != nil {
				f.logger.Error("failed to claim interaction usage settlement for create; failing open",
					zap.String("interaction_id", gctx.InteractionID),
					zap.Error(err))
			}
			return interactionsSettlementDecision{proceed: true}, nil
		}
		if !claimed {
			binding, getErr := f.stateStore.GetInteractionBinding(settlementCtx, gctx.InteractionID)
			if getErr == nil && binding != nil && binding.UsageSettled {
				zeroInteractionUsage(gctx, settled)
				setInteractionTag(gctx, "interaction_usage_already_settled", "true")
				return interactionsSettlementDecision{proceed: false, refundOnly: true}, nil
			}
			if f.logger != nil {
				fields := []zap.Field{
					zap.String("interaction_id", gctx.InteractionID),
				}
				if getErr != nil {
					fields = append(fields, zap.Error(getErr))
				}
				f.logger.Error("interaction binding missing or unsettled during create settlement; failing open", fields...)
			}
			return interactionsSettlementDecision{proceed: true}, nil
		}
		return interactionsSettlementDecision{proceed: true}, nil

	case core.InteractionOpGet, core.InteractionOpCancel:
		if gctx.InteractionUsageSettled {
			zeroInteractionUsage(gctx, settled)
			setInteractionTag(gctx, "interaction_usage_already_settled", "true")
			return interactionsSettlementDecision{proceed: false}, nil
		}
		if !settled.billable {
			zeroInteractionUsage(gctx, settled)
			return interactionsSettlementDecision{proceed: false}, nil
		}
		if !isInteractionTerminalOrUsed(gctx) {
			zeroInteractionUsage(gctx, settled)
			return interactionsSettlementDecision{proceed: false}, nil
		}
		if gctx.InteractionID == "" {
			zeroInteractionUsage(gctx, settled)
			return interactionsSettlementDecision{proceed: false}, nil
		}
		claimed, err := f.claimInteractionSettlement(settlementCtx, gctx)
		if err != nil {
			zeroInteractionUsage(gctx, settled)
			if f.logger != nil {
				f.logger.Error("failed to claim interaction usage settlement",
					zap.String("interaction_op", string(gctx.InteractionOp)),
					zap.String("interaction_id", gctx.InteractionID),
					zap.Error(err))
			}
			return interactionsSettlementDecision{}, err
		}
		if !claimed {
			zeroInteractionUsage(gctx, settled)
			setInteractionTag(gctx, "interaction_usage_already_settled", "true")
			return interactionsSettlementDecision{proceed: false}, nil
		}
		return interactionsSettlementDecision{proceed: true, directPostCharge: true}, nil

	default:
		return interactionsSettlementDecision{proceed: true}, nil
	}
}

func (f *TokenSettlementFilter) claimInteractionSettlement(ctx context.Context, gctx *core.GatewayContext) (bool, error) {
	if f.stateStore == nil {
		return false, errors.New("state store unavailable for interaction settlement")
	}
	ttl := gctx.InteractionBindingTTL
	if ttl <= 0 {
		ttl = defaultInteractionBindingTTL
	}
	return f.stateStore.ClaimInteractionUsageSettlement(ctx, gctx.InteractionID, ttl)
}

func isInteractionTerminalOrUsed(gctx *core.GatewayContext) bool {
	if gctx.GetTagValue("interaction_terminal_sent") == "true" {
		return true
	}
	status := gctx.GetTagValue("interaction_status")
	if isTerminalInteractionStatus(status) {
		return true
	}
	if !gctx.UsageObserved {
		return false
	}
	// RateLimitFilter pre-populates gctx.InputTokens before the upstream call, and
	// Tokens.Merge does not overwrite positive counts with explicit 0 placeholders.
	// While status is explicitly "in_progress" (non-terminal) without output tokens,
	// cached or pre-estimated input counts alone must not trigger settlement.
	if strings.EqualFold(status, "in_progress") {
		return gctx.OutputTokens > 0
	}
	if gctx.OutputTokens > 0 || gctx.CachedTokens > 0 || gctx.CacheCreationTokens > 0 {
		return true
	}
	return gctx.InteractionOp != core.InteractionOpCreate && gctx.InputTokens > 0
}

func isTerminalInteractionStatus(status string) bool {
	switch status {
	case "completed", "failed", "cancelled", "incomplete":
		return true
	default:
		return false
	}
}

func zeroInteractionUsage(gctx *core.GatewayContext, settled *usageSettlement) {
	gctx.InputTokens = 0
	gctx.OutputTokens = 0
	gctx.CachedTokens = 0
	gctx.CacheCreationTokens = 0
	gctx.Cost = 0
	if settled != nil {
		settled.tokens = usage.Tokens{}
		settled.costYuan = 0
		settled.billable = false
	}
}

func setInteractionTag(gctx *core.GatewayContext, key, val string) {
	if gctx.Tags == nil {
		gctx.Tags = make(map[string]string)
	}
	gctx.Tags[key] = val
}

func (f *TokenSettlementFilter) reconcileLimits(gctx *core.GatewayContext, settled usageSettlement, directPostCharge bool) error {
	if gctx.TrackLimitReservations {
		if directPostCharge {
			appendPostChargeReservations(gctx)
		}
		return f.settleReservations(gctx, settled)
	}
	return f.settleLegacyLimits(gctx, settled, directPostCharge)
}

func appendPostChargeReservations(gctx *core.GatewayContext) {
	if gctx.Policy == nil || len(gctx.Policy.LimitPolicies) == 0 {
		return
	}
	existing := make(map[string]bool, len(gctx.LimitReservations))
	for _, r := range gctx.LimitReservations {
		existing[r.Key] = true
	}
	for _, lp := range gctx.Policy.LimitPolicies {
		if lp.Type != "token" && lp.Type != "cost" {
			continue
		}
		if !inbound.MatchLimitPolicyConditions(gctx, lp) {
			continue
		}
		limitKey := limiter.GetLimitKey(gctx, lp)
		for _, sw := range lp.SlidingWindows {
			window := time.Duration(sw.TimeWindowInMs) * time.Millisecond
			if window <= 0 {
				window = time.Minute
			}
			windowKey := limitKey + ":" + window.String()
			if existing[windowKey] {
				continue
			}
			existing[windowKey] = true
			record := core.LimitReservation{
				Key:       windowKey,
				Type:      lp.Type,
				Estimated: 0,
				Window:    window,
				Rate:      sw.Threshold,
			}
			if sw.BurstRatio != nil && *sw.BurstRatio > 0 {
				record.Burst = true
				record.Capacity = max(1, int64(math.Ceil(float64(sw.Threshold)**sw.BurstRatio)))
			}
			gctx.LimitReservations = append(gctx.LimitReservations, record)
		}
	}
}

func (f *TokenSettlementFilter) updateOutputEMA(gctx *core.GatewayContext, outputTokens int) {
	if f.stateStore != nil && outputTokens > 0 {
		tenantKey := gctx.Tenant
		if tenantKey == "" {
			tenantKey = gctx.UserID
		}
		model := gctx.Model
		completion := int64(outputTokens)
		go func() {
			ctx := context.Background()
			if tenantKey != "" {
				_, _ = f.stateStore.UpdateEMA(ctx, "tenant:"+tenantKey+":"+model, completion, 0.1)
			}
			_, _ = f.stateStore.UpdateEMA(ctx, "model:global:"+model, completion, 0.1)
		}()
	}
}

func (f *TokenSettlementFilter) settleLegacyLimits(gctx *core.GatewayContext, settled usageSettlement, directPostCharge bool) error {
	if f.stateStore == nil {
		return nil
	}
	policy := gctx.Policy
	if policy == nil || len(policy.LimitPolicies) == 0 {
		return nil
	}
	ctx := limitSettlementContext(gctx)

	for _, lp := range policy.LimitPolicies {
		if lp.Type != "token" && lp.Type != "cost" {
			continue
		}
		if !inbound.MatchLimitPolicyConditions(gctx, lp) {
			continue
		}

		var diff int64

		if lp.Type == "token" {
			actual := int64(settled.tokens.InputTokens + settled.tokens.OutputTokens)
			var estimated int64
			if !directPostCharge {
				estimated = limiter.EstimateInputTokens(gctx, lp) + limiter.EstimateOutputTokens(context.Background(), f.stateStore, gctx.Tenant, gctx.UserID, gctx.Model)
			}
			diff = actual - estimated
		} else if lp.Type == "cost" {
			// The finalized cost is CNY; convert to li
			actualCost := int64(settled.costYuan * 1000.0)
			var estimatedCost int64
			if !directPostCharge {
				// Align estimated cost with actual: bill known cached/cacheCreation at their
				// rates; estimate only the unknown remainder (input via EstimateInputTokens,
				// output via EMA). Avoids systematically high pre-charge on cache hits.
				estimatedInputTokens := limiter.EstimateInputTokens(gctx, lp)
				estimatedOutputTokens := limiter.EstimateOutputTokens(context.Background(), f.stateStore, gctx.Tenant, gctx.UserID, gctx.Model)

				estCached := int64(settled.tokens.CachedTokens)
				estCacheCreation := int64(settled.tokens.CacheCreationTokens)
				if estCached < 0 {
					estCached = 0
				}
				if estCacheCreation < 0 {
					estCacheCreation = 0
				}
				if estCached+estCacheCreation > estimatedInputTokens {
					// Clamp when estimate cannot cover known cache portions
					if estCached > estimatedInputTokens {
						estCached = estimatedInputTokens
					}
					estCacheCreation = estimatedInputTokens - estCached
					if estCacheCreation < 0 {
						estCacheCreation = 0
					}
				}
				estNonCached := estimatedInputTokens - estCached - estCacheCreation

				// Estimated cost in li (1 CNY = 1000 li), same basis as actualCost
				estimatedCost = int64((float64(estNonCached)*settled.prices.input +
					float64(estCached)*settled.prices.cached +
					float64(estCacheCreation)*settled.prices.creation +
					float64(estimatedOutputTokens)*settled.prices.output) / 1000.0)
			}

			diff = actualCost - estimatedCost
		}

		if diff == 0 {
			continue
		}

		// Must reuse inbound key construction (limiter.GetLimitKey) so settle/refund
		// hits the same counters as pre-charge.
		limitKey := limiter.GetLimitKey(gctx, lp)
		for _, sw := range lp.SlidingWindows {
			window := time.Duration(sw.TimeWindowInMs) * time.Millisecond
			if window <= 0 {
				window = time.Minute
			}
			windowKey := limitKey + ":" + window.String()

			if sw.BurstRatio != nil && *sw.BurstRatio > 0 {
				capacity := max(1, int64(math.Ceil(float64(sw.Threshold)**sw.BurstRatio)))
				if _, err := f.stateStore.RateLimitAdjust(ctx, windowKey, diff, sw.Threshold, capacity, window, time.Now()); err != nil {
					return err
				}
			} else if diff < 0 {
				// Over-estimated: refund |diff|
				if err := f.stateStore.RateLimitRefund(ctx, windowKey, -diff); err != nil {
					return err
				}
			} else {
				// Under-estimated: extra deduct
				if _, err := f.stateStore.RateLimitIncr(ctx, windowKey, diff, window); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// SettleLimits reconciles smart-call quotas without charging user credits.
// Each entry records its exact bucket and estimate at precharge time.
func (f *TokenSettlementFilter) SettleLimits(gctx *core.GatewayContext) error {
	return f.settleReservations(gctx, snapshotUsage(gctx))
}

func (f *TokenSettlementFilter) settleReservations(gctx *core.GatewayContext, settled usageSettlement) error {
	ctx := limitSettlementContext(gctx)
	for i := range gctx.LimitReservations {
		r := &gctx.LimitReservations[i]
		if r.Settled {
			continue
		}
		var actual int64
		if settled.billable {
			if r.Type == "token" {
				actual = int64(settled.tokens.InputTokens + settled.tokens.OutputTokens)
			} else {
				actual = int64(settled.costYuan * 1000)
			}
		}
		diff := actual - r.Estimated
		var err error
		if diff != 0 && f.stateStore != nil {
			if r.Burst {
				// 用量已经发生，不能按准入失败拒绝；正差额允许形成债务。
				_, err = f.stateStore.RateLimitAdjust(ctx, r.Key, diff, r.Rate, r.Capacity, r.Window, time.Now())
			} else if diff < 0 {
				err = f.stateStore.RateLimitRefund(ctx, r.Key, -diff)
			} else {
				_, err = f.stateStore.RateLimitIncr(ctx, r.Key, diff, r.Window)
			}
		}
		if err != nil {
			return err
		}
		r.Settled = true
	}
	return nil
}
