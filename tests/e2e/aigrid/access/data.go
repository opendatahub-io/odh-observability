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

func (s *Suite) prepareData(ctx context.Context) error {
	s.started = time.Now().UTC()
	subscriptions := make([]string, 0, len(s.fixtures))
	for _, fixture := range s.fixtures {
		subscriptions = append(subscriptions, regexp.QuoteMeta(fixture.Name))
	}
	s.selector = `{service_name=` + strconv.Quote(logServiceName) + `,subscription=~` +
		strconv.Quote(strings.Join(subscriptions, "|")) + `}`
	for _, fixture := range s.fixtures {
		client, err := aigrid.HTTPClient(fixture.spoke.CAFile)
		if err != nil {
			return errors.New("create inference HTTPS transport")
		}
		// A failed or ambiguous inference POST is never retried.
		if err := aigrid.Infer(ctx, client, fixture.Spoke, fixture.key, fixture.Name); err != nil {
			return fmt.Errorf("[%s/%s] prepare inference data: %w", fixture.spoke.Context, fixture.owner.Name, err)
		}
	}
	return s.waitForLogs(ctx)
}

func (s *Suite) waitForLogs(ctx context.Context) error {
	var boundary, lastTransient string
	err := wait.PollUntilContextTimeout(ctx, s.cfg.PollInterval, s.cfg.Timeout, true, func(ctx context.Context) (bool, error) {
		for _, spoke := range s.cfg.Spokes {
			for _, actor := range s.actors {
				if actor.Role != adminRole {
					continue
				}
				boundary = spoke.Context + "/" + actor.Name
				counts, err := s.readLogs(ctx, spoke, actor, s.logParams(s.selector))
				if err != nil {
					var status aigrid.HTTPStatusError
					if errors.Is(err, aigrid.ErrTemporaryHTTPFailure) ||
						(errors.As(err, &status) && (status == http.StatusTooManyRequests || (status >= http.StatusInternalServerError && status < 600))) {
						lastTransient = err.Error()
						return false, nil
					}
					return false, err
				}
				for subscription := range s.expectedSubscriptions(actor, false) {
					if counts[subscription] == 0 {
						return false, nil
					}
				}
			}
		}
		return true, nil
	})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && lastTransient != "" {
			err = fmt.Errorf("%w (last transient error: %s)", err, lastTransient)
		}
		return fmt.Errorf("[%s] wait for nonempty organization data through the MaaS query path: %w", boundary, err)
	}
	return nil
}

func (s *Suite) expectedSubscriptions(actor *actor, onlyUser bool) map[string]bool {
	expected := map[string]bool{}
	for _, fixture := range s.fixtures {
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

func (s *Suite) sampleCounts(response logResult, start, end int64) (map[string]int, error) {
	if response.Status != querySuccess || response.Data.Type != logResultType {
		return nil, errors.New("log query did not return a successful stream response")
	}
	if response.Data.Result == nil {
		return nil, errors.New("log query did not return a stream result array")
	}
	counts := map[string]int{}
	for _, stream := range response.Data.Result {
		if stream.Stream["service_name"] != logServiceName {
			return nil, errors.New("log query returned a stream outside the requested service")
		}
		subscription := stream.Stream["subscription"]
		index := slices.IndexFunc(s.fixtures, func(f *ownedFixture) bool { return f.Name == subscription })
		if index < 0 {
			return nil, errors.New("log query returned a subscription outside this preparation run")
		}
		owner := s.fixtures[index].owner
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

func (s *Suite) logParams(selector string) url.Values {
	return url.Values{queryParam: {selector}, "start": {strconv.FormatInt(s.started.Add(-10*time.Second).UnixNano(), 10)},
		"end": {strconv.FormatInt(time.Now().UnixNano(), 10)}, "limit": {"1000"}}
}

func (s *Suite) readLogs(ctx context.Context, spoke Spoke, actor *actor, params url.Values) (map[string]int, error) {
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
	counts, err := s.sampleCounts(response, start, end)
	if err != nil {
		return nil, fmt.Errorf("[%s/%s] log response: %w", spoke.Context, actor.Name, err)
	}
	return counts, nil
}
