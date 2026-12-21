package discovery

import (
	"errors"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/domain"
)

func TestCategoryForListErrorKeepsStatusCodes(t *testing.T) {
	cases := []struct {
		name           string
		err            error
		credentialKind string
		want           string
	}{
		{
			name: "404 keeps the code",
			err:  &adapters.Error{Kind: adapters.ErrorStatus, Status: 404},
			want: "upstream_status_404",
		},
		{
			name: "429 keeps the code",
			err:  &adapters.Error{Kind: adapters.ErrorStatus, Status: 429},
			want: "upstream_status_429",
		},
		{
			name: "cloudflare 521 keeps the code",
			err:  &adapters.Error{Kind: adapters.ErrorStatus, Status: 521},
			want: "upstream_status_521",
		},
		{
			name:           "401 with api key stays credential failure",
			err:            &adapters.Error{Kind: adapters.ErrorStatus, Status: 401},
			credentialKind: "api_key",
			want:           domain.CategoryUpstreamUnauthorized,
		},
		{
			name:           "403 with access token stays scope hint",
			err:            &adapters.Error{Kind: adapters.ErrorStatus, Status: 403},
			credentialKind: "access_token",
			want:           domain.CategoryUserTokenNotForModels,
		},
		{
			name: "status without code stays generic",
			err:  &adapters.Error{Kind: adapters.ErrorStatus},
			want: "upstream_status",
		},
		{
			name: "transport keeps its kind",
			err:  &adapters.Error{Kind: adapters.ErrorTransport},
			want: "transport",
		},
		{
			name: "non adapter error falls back to upstream_failure",
			err:  errors.New("boom"),
			want: domain.CategoryUpstreamFailure,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := categoryForListError(tc.err, tc.credentialKind); got != tc.want {
				t.Fatalf("categoryForListError(%v, %q) = %q, want %q", tc.err, tc.credentialKind, got, tc.want)
			}
		})
	}
}
