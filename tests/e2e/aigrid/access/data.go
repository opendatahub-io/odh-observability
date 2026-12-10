package access

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
)

const (
	logResultType  = "streams"
	logServiceName = "models-as-a-service"
	logQueryPath   = "/v1/logs/loki/api/v1/query_range"
	queryParam     = "query"
	querySuccess   = "success"
)

func (p *Suite) prepareData(ctx context.Context) error {
	p.started = time.Now().UTC()
	subscriptions := make([]string, 0, len(p.fixtures))
	for _, fixture := range p.fixtures {
		subscriptions = append(subscriptions, regexp.QuoteMeta(fixture.Name))
	}
	p.selector = `{service_name=` + strconv.Quote(logServiceName) + `,subscription=~` +
		strconv.Quote(strings.Join(subscriptions, "|")) + `}`
	for _, fixture := range p.fixtures {
		client, err := aigrid.HTTPClient(fixture.spoke.CAFile)
		if err != nil {
			return errors.New("create inference HTTPS transport")
		}
		// A failed or ambiguous inference POST is never retried.
		if err := aigrid.Infer(ctx, client, fixture.Spoke, fixture.key, fixture.Name); err != nil {
			return fmt.Errorf("[%s/%s] prepare inference data: %w", fixture.spoke.Context, fixture.owner.Name, err)
		}
	}
	var boundary string
	err := wait.PollUntilContextTimeout(ctx, p.cfg.Interval, p.cfg.Timeout, true, func(ctx context.Context) (bool, error) {
		for _, spoke := range p.cfg.Spokes {
			for _, actor := range p.actors {
				if actor.Role != adminRole {
					continue
				}
				boundary = spoke.Context + "/" + actor.Name
				counts, err := p.readLogs(ctx, spoke, actor, p.logParams(p.selector))
				if err != nil {
					return false, err
				}
				for subscription := range p.expectedSubscriptions(actor, false) {
					if counts[subscription] == 0 {
						return false, nil
					}
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("[%s] wait for nonempty organization data through the MaaS query path: %w", boundary, err)
	}
	return nil
}

func (p *Suite) expectedSubscriptions(actor *actor, onlyUser bool) map[string]bool {
	expected := map[string]bool{}
	for _, fixture := range p.fixtures {
		if fixture.owner.OrganizationID == actor.OrganizationID && (!onlyUser || fixture.owner == actor) {
			expected[fixture.Name] = true
		}
	}
	return expected
}

type logResult struct {
	Status string `json:"status"`
	Data   struct {
		Type   string `json:"resultType"`
		Result []struct {
			Stream map[string]string `json:"stream"`
			Values [][]*string       `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

func (p *Suite) sampleCounts(response logResult, start, end int64) (map[string]int, error) {
	if response.Status != querySuccess || response.Data.Type != logResultType {
		return nil, errors.New("log query did not return a successful stream response")
	}
	counts := map[string]int{}
	for _, stream := range response.Data.Result {
		if stream.Stream["service_name"] != logServiceName {
			return nil, errors.New("log query returned a stream outside the requested service")
		}
		subscription := stream.Stream["subscription"]
		index := slices.IndexFunc(p.fixtures, func(f *ownedFixture) bool { return f.Name == subscription })
		if index < 0 {
			return nil, errors.New("log query returned a subscription outside this preparation run")
		}
		owner := p.fixtures[index].owner
		if stream.Stream["organization_id"] != owner.OrganizationID || stream.Stream["user_id"] != owner.Username {
			return nil, fmt.Errorf("log attribution does not match the owner of %s", owner.Name)
		}

		for _, entry := range stream.Values {
			if len(entry) != 2 || entry[0] == nil || entry[1] == nil {
				return nil, errors.New("log query returned a malformed timestamp/log-line pair")
			}
			timestamp, err := strconv.ParseInt(*entry[0], 10, 64)
			if err != nil || timestamp <= 0 {
				return nil, errors.New("log query returned an invalid nanosecond timestamp")
			}
			// Loki log ranges include start and exclude end.
			if timestamp < start || timestamp >= end {
				return nil, errors.New("log query returned an entry outside the requested time range")
			}
			counts[subscription]++
		}
	}
	return counts, nil
}

func (p *Suite) logParams(selector string) url.Values {
	return url.Values{queryParam: {selector}, "start": {strconv.FormatInt(p.started.Add(-10*time.Second).UnixNano(), 10)},
		"end": {strconv.FormatInt(time.Now().UnixNano(), 10)}, "limit": {"1000"}}
}

func (p *Suite) readLogs(ctx context.Context, spoke Spoke, actor *actor, params url.Values) (map[string]int, error) {
	start, startErr := strconv.ParseInt(params.Get("start"), 10, 64)
	end, endErr := strconv.ParseInt(params.Get("end"), 10, 64)
	if startErr != nil || endErr != nil || start <= 0 || end <= start {
		return nil, errors.New("log query requires valid nanosecond start/end bounds")
	}
	api := actor.apis[spoke.Context]
	var response logResult
	if _, err := api.call(ctx, http.MethodGet, logQueryPath+"?"+params.Encode(), "", nil, &response); err != nil {
		return nil, fmt.Errorf("[%s/%s] log query: %w", spoke.Context, actor.Name, err)
	}
	counts, err := p.sampleCounts(response, start, end)
	if err != nil {
		return nil, fmt.Errorf("[%s/%s] log response: %w", spoke.Context, actor.Name, err)
	}
	return counts, nil
}
