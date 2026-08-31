package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/gliese129/runq-executor/internal/model"
	"github.com/gliese129/runq-executor/internal/resource"
	"github.com/gliese129/runq-executor/internal/service"
)

type Client struct {
	http *http.Client
}

func NewClient(socketPath string) *Client {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{http: &http.Client{Transport: transport, Timeout: 30 * time.Second}}
}

func (c *Client) do(ctx context.Context, method, path string, input, output any) (int, error) {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://runqd"+path, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set(ProtocolHeader, service.ProtocolVersion)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var problem struct {
			Error string `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&problem)
		if problem.Error == "" {
			problem.Error = resp.Status
		}
		return resp.StatusCode, fmt.Errorf("runqd API: %s", problem.Error)
	}
	if output != nil {
		if err := json.NewDecoder(resp.Body).Decode(output); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

func (c *Client) Admit(ctx context.Context, spec model.AttemptSpec) (*model.Attempt, bool, error) {
	var response struct {
		Attempt *model.Attempt `json:"attempt"`
		Created bool           `json:"created"`
	}
	_, err := c.do(ctx, http.MethodPost, canonicalBase+"/attempts", spec, &response)
	return response.Attempt, response.Created, err
}

func (c *Client) List(ctx context.Context, active bool) ([]model.Attempt, error) {
	var response []struct {
		ID              string       `json:"id"`
		AttemptID       string       `json:"attempt_id"`
		TaskID          string       `json:"task_id"`
		Status          model.Status `json:"status"`
		PID             int          `json:"pid"`
		GPUIndices      []int        `json:"gpu_indices"`
		Frozen          bool         `json:"frozen"`
		CancelRequested bool         `json:"cancel_requested"`
	}
	path := canonicalBase + "/attempts"
	if !active {
		path += "?active=false"
	}
	_, err := c.do(ctx, http.MethodGet, path, nil, &response)
	if err != nil {
		return nil, err
	}
	attempts := make([]model.Attempt, 0, len(response))
	for _, item := range response {
		id := item.AttemptID
		if id == "" {
			id = item.ID
		}
		attempts = append(attempts, model.Attempt{
			Spec:   model.AttemptSpec{AttemptID: id, TaskID: item.TaskID},
			Status: item.Status, PID: item.PID, GPUIndices: item.GPUIndices,
			Frozen: item.Frozen, CancelRequested: item.CancelRequested,
		})
	}
	return attempts, nil
}

func (c *Client) Cancel(ctx context.Context, id string) error {
	_, err := c.do(ctx, http.MethodPost, canonicalBase+"/attempts/"+url.PathEscape(id)+"/cancel", nil, nil)
	return err
}

func (c *Client) GPUs(ctx context.Context) ([]resource.GPUState, error) {
	var states []resource.GPUState
	_, err := c.do(ctx, http.MethodGet, canonicalBase+"/resources/gpus", nil, &states)
	return states, err
}

func (c *Client) Health(ctx context.Context) (model.Health, error) {
	var health model.Health
	_, err := c.do(ctx, http.MethodGet, canonicalBase+"/health", nil, &health)
	return health, err
}

func (c *Client) Capabilities(ctx context.Context) (model.Capabilities, error) {
	var capabilities model.Capabilities
	_, err := c.do(ctx, http.MethodGet, canonicalBase+"/capabilities", nil, &capabilities)
	return capabilities, err
}
