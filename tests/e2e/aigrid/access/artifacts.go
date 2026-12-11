package access

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// WritePlan records deterministic resource names before the first mutation.
// It contains no credentials and supports manual cleanup of interrupted runs;
// it is not a checkpoint or a mechanism for resuming a run.
func (p *Suite) WritePlan(filename string) error {
	if p.state != initial {
		return errors.New("write the resource plan before preparing the suite")
	}
	type organizationPlan struct {
		Alias string `json:"alias"`
		Realm string `json:"upstreamRealm"`
	}
	type actorPlan struct {
		Name       string `json:"name"`
		Username   string `json:"username"`
		UpstreamID string `json:"upstreamID"`
	}
	type subscriptionPlan struct {
		Context   string `json:"context"`
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
		Actor     string `json:"actor"`
	}
	plan := struct {
		RunID         string             `json:"runID"`
		HubContext    string             `json:"hubContext"`
		Organizations []organizationPlan `json:"organizations"`
		Actors        []actorPlan        `json:"actors"`
		Subscriptions []subscriptionPlan `json:"subscriptions"`
	}{RunID: p.RunID, HubContext: p.cfg.HubContext}
	for _, org := range p.orgs {
		plan.Organizations = append(plan.Organizations, organizationPlan{org.Name, org.Realm})
	}
	for _, actor := range p.actors {
		plan.Actors = append(plan.Actors, actorPlan{actor.Name, actor.Username, actor.upstreamID})
	}
	for _, fixture := range p.fixtures {
		plan.Subscriptions = append(plan.Subscriptions, subscriptionPlan{fixture.spoke.Context, fixture.Spoke.MaaS.Namespace, fixture.Name, fixture.owner.Name})
	}
	return writeJSON(filename, plan, persistJSON, os.Rename)
}

// Result is written once after cleanup. A missing result means the run was
// interrupted: retain its Gateway proxies and follow the manual cleanup guide.
type Result struct {
	RunID    string `json:"runID"`
	Prepared bool   `json:"prepared"`
	Passed   bool   `json:"passed"`
	Cleaned  bool   `json:"cleaned"`
}

func WriteResult(filename string, result Result) error {
	return writeJSON(filename, result, persistJSON, os.Rename)
}

// Atomic replacement leaves a complete, private artifact even on write failure.
func writeJSON(filename string, value any, persist func(*os.File, []byte) error, replace func(string, string) error) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(filename), ".access-*.json")
	if err != nil {
		return err
	}
	defer func() { _ = file.Close(); _ = os.Remove(file.Name()) }()
	if err := persist(file, data); err != nil {
		return err
	}
	return replace(file.Name(), filename)
}

func persistJSON(file *os.File, data []byte) error {
	if _, err := file.Write(data); err != nil {
		return err
	}
	return file.Close()
}
