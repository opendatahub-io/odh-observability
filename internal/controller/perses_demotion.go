/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	odhLabels "github.com/opendatahub-io/odh-platform-utilities/pkg/metadata/labels"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/opendatahub-io/odh-observability/api/v1alpha1"
)

// persesDemotionPendingEntry records one foreign Prometheus default this
// controller is waiting on before promoting the data-science default.
type persesDemotionPendingEntry struct {
	Name string `json:"name"`
	// UID of the datasource this entry was recorded from; a same-name
	// replacement is a different object and resets the entry.
	UID string `json:"uid,omitempty"`
	// Generation is the metadata.generation at which the datasource was last
	// observed with default:true. Perses has processed the demotion once its
	// Available condition reports an observedGeneration past it.
	Generation int64 `json:"generation"`
	// Since is when this entry was recorded (default:true observed at a new
	// generation). It bounds the fallback wait for Perses operators that do
	// not report observedGeneration, and the deletion grace below.
	Since metav1.Time `json:"since"`
	// SettlingGeneration ties both transition timestamps to the observed spec.
	SettlingGeneration int64 `json:"settlingGeneration,omitempty"`
	// ClearedAt is set the first time default:false is observed for a generation.
	ClearedAt *metav1.Time `json:"clearedAt,omitempty"`
	// PluginChangedAt is stamped when the datasource is first observed with a
	// non-Prometheus plugin kind. Like ClearedAt it bounds the fallback settle
	// window — from the observed plugin change, not from an earlier clear that
	// may long predate it.
	PluginChangedAt *metav1.Time `json:"pluginChangedAt,omitempty"`
	// MissingSince is stamped when the CR is first observed missing, so the
	// deletion grace measures from the observed absence — not from the
	// (possibly much older) entry creation. Cleared when the CR reappears.
	MissingSince *metav1.Time `json:"missingSince,omitempty"`
}

func loadPersesDemotionPendingEntries(monitoring *v1alpha1.Monitoring) ([]persesDemotionPendingEntry, error) {
	raw, has := monitoring.GetAnnotations()[persesDemotionPendingAnnotation]
	if !has {
		// A missing annotation is the "nothing pending" state this controller
		// writes when the last entry clears, and the annotation is
		// controller-owned: only external tampering removes it mid-flight. If
		// that happens, an in-flight demotion loses its wait and promotion may
		// proceed before Perses syncs — accepted, because the alternative
		// (treating absence as pending) would block every clean install forever.
		return nil, nil
	}
	if raw == "" {
		// savePersesDemotionPendingEntries deletes the key once the last entry
		// clears, so a present-but-empty annotation is not a state this
		// controller writes: treat it as corruption and fail closed.
		return nil, fmt.Errorf("%w: annotation %s is present but empty",
			errPersesDemotionPendingUnreadable, persesDemotionPendingAnnotation)
	}
	var pending []persesDemotionPendingEntry
	if err := json.Unmarshal([]byte(raw), &pending); err != nil {
		// Unreadable bookkeeping fails closed: an empty pending list would let
		// promotion proceed even though a demoted datasource may still be
		// awaiting Perses sync.
		return nil, fmt.Errorf("%w: decoding annotation %s: %w",
			errPersesDemotionPendingUnreadable, persesDemotionPendingAnnotation, err)
	}
	if len(pending) == 0 {
		// savePersesDemotionPendingEntries deletes the annotation once the last
		// entry clears, so a non-empty annotation that decodes to zero entries
		// (e.g. "null" or "[]") is not a state this controller writes: treat it
		// as corruption and fail closed.
		return nil, fmt.Errorf("%w: annotation %s decodes to no entries, expected at least one: %q",
			errPersesDemotionPendingUnreadable, persesDemotionPendingAnnotation, raw)
	}
	for i := range pending {
		e := &pending[i]
		if e.Name == "" || e.Generation <= 0 || e.Since.IsZero() {
			// Structurally valid JSON can still be an entry this controller never
			// writes: name, generation, and since are stamped together when an
			// entry is recorded. An incomplete entry decodes cleanly but its zero
			// Since satisfies the fallback settle check immediately (Perses
			// operators without observedGeneration), promoting before Perses has
			// synced the demotion — so treat it like any other unreadable state.
			return nil, fmt.Errorf("%w: annotation %s entry %d is incomplete: name, generation, and since are required: %q",
				errPersesDemotionPendingUnreadable, persesDemotionPendingAnnotation, i, raw)
		}
	}
	return pending, nil
}

func savePersesDemotionPendingEntries(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring, pending []persesDemotionPendingEntry) error {
	annotations := monitoring.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	if len(pending) == 0 {
		delete(annotations, persesDemotionPendingAnnotation)
	} else {
		raw, err := json.Marshal(pending)
		if err != nil {
			return fmt.Errorf("encoding Perses demotion pending state: %w", err)
		}
		annotations[persesDemotionPendingAnnotation] = string(raw)
	}
	// Write through a copy: the typed client decodes the Update response into
	// the object it is handed, and that response carries the STORED status —
	// decoding it into `monitoring` would revert condition changes made in
	// memory this round before the final status patch diffs against them.
	// Only the resource version is carried back (which also preserves
	// optimistic concurrency for any later write in the same round).
	update := monitoring.DeepCopy()
	update.SetAnnotations(annotations)
	if err := c.Update(ctx, update); err != nil {
		return fmt.Errorf("persisting Perses demotion pending state: %w", err)
	}
	monitoring.SetAnnotations(annotations)
	monitoring.SetResourceVersion(update.GetResourceVersion())
	return nil
}

func isForeignPersesPrometheusDefault(ds *unstructured.Unstructured) (bool, error) {
	if ds.GetName() == persesDataSciencePrometheusDatasourceName {
		return false, nil
	}
	pluginKind, _, err := unstructured.NestedString(ds.Object, "spec", "config", "plugin", "kind")
	if err != nil {
		return false, fmt.Errorf("reading PersesDatasource %s/%s plugin kind: %w", ds.GetNamespace(), ds.GetName(), err)
	}
	if pluginKind != persesPrometheusDatasourcePluginKind {
		return false, nil
	}
	isDefault, _, err := unstructured.NestedBool(ds.Object, "spec", "config", persesDatasourceDefaultField)
	if err != nil {
		return false, fmt.Errorf("reading PersesDatasource %s/%s default: %w", ds.GetNamespace(), ds.GetName(), err)
	}
	return isDefault, nil
}

// recordPersesDemotionPendingEntries observes every foreign Prometheus
// default in the list and records it as pending — user-managed ones included,
// so their later clear is awaited like a demotion — before any write, so a
// crash between recording and demoting fails closed. The entry is only
// rewritten when the object (UID) or generation changes, so a conflict
// sitting for days does not write the Monitoring CR every reconcile.
// userConflicts names the foreign defaults this controller does not own.
func recordPersesDemotionPendingEntries(
	monitoring *v1alpha1.Monitoring,
	list *unstructured.UnstructuredList,
	pending []persesDemotionPendingEntry,
) ([]persesDemotionPendingEntry, []string, bool, error) {
	var userConflicts []string
	changed := false
	now := metav1.Now()
	for i := range list.Items {
		ds := &list.Items[i]
		isDefault, err := isForeignPersesPrometheusDefault(ds)
		if err != nil {
			return nil, nil, false, err
		}
		if !isDefault {
			continue
		}
		if !isOperatorManagedPersesPrometheusDatasource(monitoring, ds) {
			userConflicts = append(userConflicts, ds.GetName())
		}
		recorded := false
		for j := range pending {
			if pending[j].Name != ds.GetName() {
				continue
			}
			// A same-name replacement is a different object: reset the entry so
			// stale timestamps cannot satisfy the next settle window.
			if pending[j].UID != string(ds.GetUID()) {
				pending[j] = persesDemotionPendingEntry{
					Name: ds.GetName(), UID: string(ds.GetUID()),
					Generation: ds.GetGeneration(), Since: now,
				}
				changed = true
			} else if pending[j].Generation != ds.GetGeneration() {
				pending[j].Generation = ds.GetGeneration()
				pending[j].Since = now
				pending[j].SettlingGeneration = 0
				pending[j].ClearedAt = nil
				pending[j].MissingSince = nil
				pending[j].PluginChangedAt = nil
				changed = true
			}
			recorded = true
			break
		}
		if !recorded {
			pending = append(pending, persesDemotionPendingEntry{
				Name: ds.GetName(), UID: string(ds.GetUID()), Generation: ds.GetGeneration(), Since: now,
			})
			changed = true
		}
	}
	return pending, userConflicts, changed, nil
}

// reconcilePersesPrometheusDefaultDemotion demotes operator-managed foreign
// Prometheus defaults and waits for Perses to process each demotion before the
// caller promotes the data-science default. Pending state is recorded on the
// Monitoring CR — never on datasource CRs — so user-managed defaults are left
// untouched and a crash between recording and demoting fails closed. A
// user-managed default is reported as a conflict by name; its clear is awaited
// like a demotion so a stale default cannot linger in Perses. pendingName is
// the first datasource still awaiting Perses sync, empty when all synced.
func reconcilePersesPrometheusDefaultDemotion(
	ctx context.Context,
	c client.Client,
	monitoring *v1alpha1.Monitoring,
	datasourceGVK schema.GroupVersionKind,
) (string, []string, error) {
	namespace := monitoringNamespace(monitoring)
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   datasourceGVK.Group,
		Version: datasourceGVK.Version,
		Kind:    datasourceGVK.Kind + "List",
	})
	if err := c.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return "", nil, fmt.Errorf("listing PersesDatasources for default demotion: %w", err)
	}

	log := logf.FromContext(ctx)
	// Observe every foreign Prometheus default and record it as pending before
	// any write, so a crash between recording and demoting fails closed.
	pending, err := loadPersesDemotionPendingEntries(monitoring)
	if err != nil {
		return "", nil, err
	}
	pending, userConflicts, pendingChanged, err := recordPersesDemotionPendingEntries(monitoring, list, pending)
	if err != nil {
		return "", nil, err
	}
	if pendingChanged {
		if err := savePersesDemotionPendingEntries(ctx, c, monitoring, pending); err != nil {
			return "", nil, err
		}
	}

	// Demote operator-managed defaults; user-managed CRs are never written.
	for i := range list.Items {
		ds := &list.Items[i]
		isDefault, err := isForeignPersesPrometheusDefault(ds)
		if err != nil {
			return "", nil, err
		}
		if !isDefault {
			continue
		}
		if !isOperatorManagedPersesPrometheusDatasource(monitoring, ds) {
			continue
		}
		if err := unstructured.SetNestedField(ds.Object, false, "spec", "config", persesDatasourceDefaultField); err != nil {
			return "", nil, fmt.Errorf("clearing PersesDatasource %s/%s default: %w", namespace, ds.GetName(), err)
		}
		if err := c.Update(ctx, ds); err != nil {
			return "", nil, fmt.Errorf("demoting PersesDatasource %s/%s default before promoting %s: %w",
				namespace, ds.GetName(), persesDataSciencePrometheusDatasourceName, err)
		}
		log.Info("demoted operator-managed PersesDatasource default; waiting for Perses reconcile before promote",
			"name", ds.GetName(), "namespace", namespace, "generation", ds.GetGeneration())
	}
	// Sync gate: wait until Perses has processed every recorded demotion.
	pendingName, remaining, syncedChanged, err := persesDemotionSynced(ctx, c, monitoring, datasourceGVK, pending)
	if err != nil {
		// Persist the state accumulated before the failure: persesDemotionSynced
		// may have stamped MissingSince/ClearedAt/PluginChangedAt for earlier
		// entries before a later entry's lookup failed, and discarding those
		// would restart their settle windows on every retry — potentially
		// extending the wait indefinitely.
		if syncedChanged {
			if saveErr := savePersesDemotionPendingEntries(ctx, c, monitoring, remaining); saveErr != nil {
				return "", nil, errors.Join(err, fmt.Errorf("persisting partially updated Perses demotion pending state: %w", saveErr))
			}
		}
		return "", nil, err
	}
	if syncedChanged {
		if err := savePersesDemotionPendingEntries(ctx, c, monitoring, remaining); err != nil {
			return "", nil, err
		}
	}
	return pendingName, userConflicts, nil
}

// persesDemotionSynced drops pending entries whose demotion Perses has
// processed and reports the first entry still waiting. Entries whose CR was
// deleted, or whose plugin kind changed away from Prometheus, are released
// only after the same sync proof as a demotion clear — Perses may still serve
// old Prometheus default until it processes that change. changed reports
// whether the pending slice was mutated so the caller persists it — including
// on error, where remaining carries the state accumulated so far (kept
// entries with their new timestamps plus the unprocessed tail) so a transient
// failure on one entry cannot discard another entry's freshly stamped
// timestamps and restart its settle window on every retry.
func persesDemotionSynced(
	ctx context.Context,
	c client.Client,
	monitoring *v1alpha1.Monitoring,
	datasourceGVK schema.GroupVersionKind,
	pending []persesDemotionPendingEntry,
) (string, []persesDemotionPendingEntry, bool, error) {
	namespace := monitoringNamespace(monitoring)
	changed := false
	pendingName := ""
	kept := make([]persesDemotionPendingEntry, 0, len(pending))
	for i := range pending {
		entry := pending[i]
		ds := &unstructured.Unstructured{}
		ds.SetGroupVersionKind(datasourceGVK)
		err := c.Get(ctx, types.NamespacedName{Name: entry.Name, Namespace: namespace}, ds)
		if err != nil {
			if k8serr.IsNotFound(err) {
				// Deleted CR: give the Perses operator the settle window from the
				// FIRST observed absence to process the deletion (it removes the
				// datasource from Perses too), so a deletion while Perses is down
				// cannot leave a stale default promoting unopposed — and a
				// long-lived conflict deleted just now still gets its full grace.
				if entry.MissingSince == nil {
					missing := metav1.Now()
					entry.MissingSince = &missing
					changed = true
				}
				if time.Since(entry.MissingSince.Time) >= persesDemotionSettleDelay {
					changed = true
					continue
				}
				kept = append(kept, entry)
				if pendingName == "" {
					pendingName = entry.Name
				}
				continue
			}
			// Transient lookup failure: keep this entry as-is and carry the state
			// accumulated so far (kept entries + the unprocessed tail) back to the
			// caller so timestamps stamped for earlier entries are persisted.
			return "", append(append(kept, entry), pending[i+1:]...), changed,
				fmt.Errorf("getting PersesDatasource %s/%s for demotion sync: %w", namespace, entry.Name, err)
		}
		// The CR reappeared (e.g. recreated after deletion): forget the
		// previously observed absence.
		if entry.MissingSince != nil {
			entry.MissingSince = nil
			changed = true
		}
		// Same-name replacement (different UID): the predecessor's timestamps and
		// status prove nothing about the new object — Perses may not have
		// processed it yet — so reset the entry and restart the wait. Entries
		// recorded before the UID field existed (UID "") reset exactly once on
		// upgrade, restarting their settle window: the one-time cost of not
		// trusting an unidentifiable object.
		if entry.UID != string(ds.GetUID()) {
			entry = persesDemotionPendingEntry{
				Name: entry.Name, UID: string(ds.GetUID()),
				Generation: ds.GetGeneration(), Since: metav1.Now(),
			}
			changed = true
		}
		pluginKind, _, err := unstructured.NestedString(ds.Object, "spec", "config", "plugin", "kind")
		if err != nil {
			// The entry may already carry mutations from this round (UID reset,
			// cleared MissingSince); carry them back with the unprocessed tail.
			return "", append(append(kept, entry), pending[i+1:]...), changed,
				fmt.Errorf("reading PersesDatasource %s/%s plugin kind: %w", namespace, entry.Name, err)
		}
		// A tracked datasource whose plugin kind changed (e.g. a reserved name
		// recreated as TempoDatasource) may still be served by Perses as the old
		// Prometheus default until Perses processes the generation containing the
		// change: wait for that transition like a clear instead of dropping it.
		if pluginKind != persesPrometheusDatasourcePluginKind {
			if entry.PluginChangedAt == nil || entry.SettlingGeneration != ds.GetGeneration() {
				changedAt := metav1.Now()
				entry.PluginChangedAt = &changedAt
				entry.ClearedAt = nil
				entry.SettlingGeneration = ds.GetGeneration()
				changed = true
			}
			if !persesDatasourceSyncedWithPerses(ds, entry) {
				kept = append(kept, entry)
				if pendingName == "" {
					pendingName = entry.Name
				}
				continue
			}
			// A non-Prometheus datasource must exit the loop here: falling
			// through would run the Prometheus default checks below on a CR
			// whose default flag is meaningless for this plugin (e.g. a Tempo
			// datasource still carrying default:true), re-keeping the entry the
			// sync proof just released.
			changed = true
			continue
		}
		isDefault, found, err := unstructured.NestedBool(ds.Object, "spec", "config", persesDatasourceDefaultField)
		if err != nil {
			return "", append(append(kept, entry), pending[i+1:]...), changed,
				fmt.Errorf("reading PersesDatasource %s/%s default: %w", namespace, entry.Name, err)
		}
		if found && isDefault {
			// Still default: the demotion write has not landed (or the user has not
			// cleared a conflict). Keep waiting; the observation loop refreshes the
			// entry only when the generation changes.
			kept = append(kept, entry)
			if pendingName == "" {
				pendingName = entry.Name
			}
			continue
		}
		// A new generation may contain a clear after a default flip we never
		// observed. Old timestamps (including unbound legacy ones) cannot
		// satisfy this generation’s settle window.
		if entry.ClearedAt == nil || entry.SettlingGeneration != ds.GetGeneration() {
			cleared := metav1.Now()
			entry.ClearedAt = &cleared
			entry.PluginChangedAt = nil
			entry.SettlingGeneration = ds.GetGeneration()
			changed = true
		}
		if !persesDatasourceSyncedWithPerses(ds, entry) {
			kept = append(kept, entry)
			if pendingName == "" {
				pendingName = entry.Name
			}
			continue
		}
		changed = true
	}
	return pendingName, kept, changed, nil
}

// isOperatorManagedPersesPrometheusDatasource reports whether the datasource
// is one of the operator-rendered legacy Prometheus datasources owned by this
// Monitoring resource. Name and label alone also match a user-created CR with
// no Monitoring owner, so ownership is verified before any demotion write.
func isOperatorManagedPersesPrometheusDatasource(monitoring client.Object, ds metav1.Object) bool {
	switch ds.GetName() {
	case persesClusterPrometheusDatasourceName, persesClusterPrometheusTenancyDatasourceName:
	default:
		return false
	}
	if isNotManagedByODHOperator(ds) {
		return false
	}
	if ds.GetLabels()[odhLabels.PlatformPartOf] != monitoringPartOf {
		return false
	}
	return isOwnedByMonitoring(monitoring, ds)
}

// persesDatasourceSyncedWithPerses reports whether Perses has processed the
// demotion (or user clear) of the given pending entry. A successful CR Update
// alone is not enough — Perses may still serve the old default.
//
// Preferred signal: the Available condition's observedGeneration past the
// generation at which default:true was last observed. Perses Operator v0.5.0
// and v0.6.1 do not set observedGeneration, so when it is absent we fall back
// to a settle delay from the most recent observed change — the clear or the
// plugin-kind change (see persesDemotionSettleDelay).
func persesDatasourceSyncedWithPerses(ds *unstructured.Unstructured, entry persesDemotionPendingEntry) bool {
	rawConditions, found, err := unstructured.NestedSlice(ds.Object, "status", "conditions")
	if err != nil || !found {
		return false
	}
	for _, raw := range rawConditions {
		cond, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		conditionType, _, err := unstructured.NestedString(cond, "type")
		if err != nil || conditionType != persesDatasourceAvailableConditionType {
			continue
		}
		status, _, err := unstructured.NestedString(cond, "status")
		if err != nil || status != conditionStatusTrue {
			return false
		}
		observed, _, err := unstructured.NestedInt64(cond, "observedGeneration")
		if err != nil {
			return false
		}
		if observed > 0 {
			// Perses must have observed the generation containing the clear;
			// comparing against entry.Generation would accept a generation that
			// still carried default:true.
			return observed >= ds.GetGeneration()
		}
		// No observedGeneration (Perses operator <= v0.6.1): settle delay from
		// the most recent observed change — the clear, the plugin-kind change,
		// or entry recording when neither has been observed yet (kept entries
		// carry a stamped timestamp by now).
		settledSince := entry.Since.Time
		if entry.ClearedAt != nil && entry.ClearedAt.After(settledSince) {
			settledSince = entry.ClearedAt.Time
		}
		if entry.PluginChangedAt != nil && entry.PluginChangedAt.After(settledSince) {
			settledSince = entry.PluginChangedAt.Time
		}
		return time.Since(settledSince) >= persesDemotionSettleDelay
	}
	return false
}
