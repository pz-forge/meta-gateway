package proxy

import "github.com/lan/meta-gateway/internal/observability"

// SetMetrics installs the metrics registry used for the routing and
// account-error counters. Nil (the default, and in tests) disables counting.
func (s *Service) SetMetrics(reg *observability.Registry) { s.metrics = reg }

// recordRoutingDecision counts one routing decision by the route's mode.
func (s *Service) recordRoutingDecision(mode string) {
	if s.metrics != nil {
		s.metrics.RoutingDecision(mode)
	}
}

// observeAccountError counts an upstream account-level failure (out of
// quota/balance, account not linked, suspended) by HTTP status.
func (s *Service) observeAccountError(status int) {
	if s.metrics != nil {
		s.metrics.UpstreamAccountError(status)
	}
}
