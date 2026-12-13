package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// QueryScalar runs an instant query and returns the first sample value.
// ok is false when the query matched no series.
func (c *PromClient) QueryScalar(ctx context.Context, promQL string) (value float64, ok bool, err error) {
	resp, err := c.QueryVector(ctx, promQL)
	if err != nil {
		return 0, false, err
	}
	if len(resp.Data.Result) == 0 {
		return 0, false, nil
	}
	v, err := parsePromValue(resp.Data.Result[0].Value)
	if err != nil {
		return 0, false, err
	}
	return v, true, nil
}

// Point is one sample of a range query.
type Point struct {
	At    time.Time `json:"at"`
	Value float64   `json:"value"`
}

// QueryRange runs a range query and returns the samples of the first series.
func (c *PromClient) QueryRange(ctx context.Context, promQL string, start, end time.Time, step time.Duration) ([]Point, error) {
	if step <= 0 || !end.After(start) {
		return nil, fmt.Errorf("invalid range")
	}
	q := url.Values{}
	q.Set("query", promQL)
	q.Set("start", strconv.FormatInt(start.Unix(), 10))
	q.Set("end", strconv.FormatInt(end.Unix(), 10))
	q.Set("step", strconv.FormatInt(int64(step/time.Second), 10))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/v1/query_range?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("prometheus range query failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus returned status %d", resp.StatusCode)
	}
	var parsed struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Values [][]interface{} `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode prometheus range response: %w", err)
	}
	if parsed.Status != "success" {
		return nil, fmt.Errorf("prometheus returned non-success status: %s", parsed.Status)
	}
	if len(parsed.Data.Result) == 0 {
		return nil, nil
	}
	out := make([]Point, 0, len(parsed.Data.Result[0].Values))
	for _, pair := range parsed.Data.Result[0].Values {
		if len(pair) < 2 {
			continue
		}
		ts, ok := pair[0].(float64)
		if !ok {
			continue
		}
		v, err := parsePromValue(pair)
		if err != nil {
			continue
		}
		out = append(out, Point{At: time.Unix(int64(ts), 0).UTC(), Value: v})
	}
	return out, nil
}
