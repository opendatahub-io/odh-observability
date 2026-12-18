package aigrid

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type cleanupDeleteClient struct {
	client.Client

	blockPolicy atomic.Bool
}

func (c *cleanupDeleteClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if obj.GetObjectKind().GroupVersionKind().Kind == "MaaSAuthPolicy" && c.blockPolicy.Load() {
		return errors.New("simulated policy deletion failure")
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func TestCleanupRetryRemembersConfirmedKeyRevocation(t *testing.T) {
	for _, firstRevokeFails := range []bool{false, true} {
		name := "object deletion fails after revocation"
		if firstRevokeFails {
			name = "initial revocation fails"
		}
		t.Run(name, func(t *testing.T) {
			var fixture *Fixture
			var denyRevoke atomic.Bool
			var revocations atomic.Int64
			denyRevoke.Store(firstRevokeFails)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					revocations.Add(1)
					if denyRevoke.Load() {
						w.WriteHeader(http.StatusServiceUnavailable)
					} else {
						w.WriteHeader(http.StatusNoContent)
					}
					return
				}
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": "owned-key", "key": "private-key",
					nameField: fixture.Name, subscriptionField: fixture.Name, "ephemeral": true}))
			}))
			t.Cleanup(server.Close)
			c := &cleanupDeleteClient{Client: fixtureTestClient(true, false, "")}
			c.blockPolicy.Store(!firstRevokeFails)
			fixture = NewFixture(c, MaaSClient{Client: server.Client(), URL: server.URL}, validConfig().Spokes[0])
			_, err := fixture.Prepare(t.Context(), time.Millisecond, time.Second)
			require.NoError(t, err)
			require.Error(t, fixture.Cleanup(t.Context()))
			if firstRevokeFails {
				for _, obj := range fixture.objects {
					require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj.DeepCopy()), "retain every object until revocation succeeds")
				}
				denyRevoke.Store(false)
			} else {
				assert.True(t, k8serr.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(fixture.objects[1]), fixture.objects[1].DeepCopy())))
				denyRevoke.Store(true) // A later key API outage must not block already-authorized object cleanup.
			}
			c.blockPolicy.Store(false)
			require.NoError(t, fixture.Cleanup(t.Context()))
			wantRevocations := int64(1)
			if firstRevokeFails {
				wantRevocations = 2
			}
			assert.Equal(t, wantRevocations, revocations.Load())
			for _, obj := range fixture.objects {
				require.True(t, k8serr.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj.DeepCopy())))
			}
		})
	}
}
