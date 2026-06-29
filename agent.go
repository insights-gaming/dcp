package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type agent struct {
	coordinatorURL string
	username       string
	password       string
	agentID        string
	concurrency    int
	httpClient     *http.Client
}

type leaseOutcome struct {
	LostLease bool
	Err       error
}

func runAgent(ctx context.Context, cli agentCLI) (int, error) {
	if len(cli.Positionals) != 2 {
		return 1, errors.New("agent requires <coordinator-url> <password>")
	}
	agentID := cli.AgentID
	if agentID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return 1, err
		}
		agentID = hostname
	}

	a := &agent{
		coordinatorURL: cli.Positionals[0],
		username:       cli.AgentUser,
		password:       cli.Positionals[1],
		agentID:        agentID,
		concurrency:    cli.Concurrency,
		httpClient: &http.Client{
			Timeout: 0,
		},
	}

	var wg sync.WaitGroup
	errCh := make(chan error, cli.Concurrency)
	for i := 0; i < cli.Concurrency; i++ {
		wg.Add(1)
		go func(workerIndex int) {
			defer wg.Done()
			if err := a.worker(ctx, workerIndex+1); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- err
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return 1, err
		}
	}
	return 0, nil
}

func (a *agent) worker(ctx context.Context, workerIndex int) error {
	for {
		job, noWork, err := a.claim(ctx)
		if err != nil {
			return err
		}
		if noWork {
			return nil
		}
		if err := a.processJob(ctx, job); err != nil {
			fmt.Fprintf(os.Stderr, "worker %d job %s error: %v\n", workerIndex, job.JobID, err)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
}

func (a *agent) claim(ctx context.Context) (*jobLease, bool, error) {
	status, body, err := a.postJSONWithRetry(ctx, "/v1/jobs/claim", claimRequest{AgentID: a.agentID}, map[int]bool{
		http.StatusOK:        true,
		http.StatusNoContent: true,
	})
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNoContent {
		return nil, true, nil
	}
	var response claimResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, false, err
	}
	if response.Job == nil {
		return nil, false, errors.New("coordinator returned empty job response")
	}
	return response.Job, false, nil
}

func (a *agent) processJob(ctx context.Context, job *jobLease) error {
	leaseCtx, leaseCancel := context.WithCancel(ctx)
	defer leaseCancel()

	leaseDone := make(chan leaseOutcome, 1)
	go func() {
		leaseDone <- a.manageLease(leaseCtx, leaseCancel, job)
	}()

	metrics, failure := transferObject(leaseCtx, job, job.MetadataMode)
	leaseCancel()
	leaseOutcome := <-leaseDone
	if leaseOutcome.Err != nil {
		return leaseOutcome.Err
	}
	if leaseOutcome.LostLease {
		return nil
	}
	if failure != nil && errors.Is(failure.Err, context.Canceled) && ctx.Err() == nil {
		return nil
	}

	result := completionFromMetrics(metrics, failure)
	accepted, err := a.complete(ctx, job, result)
	if err != nil {
		return err
	}
	if !accepted {
		return nil
	}
	return nil
}

func (a *agent) manageLease(ctx context.Context, cancel context.CancelFunc, job *jobLease) leaseOutcome {
	expiresAt, err := time.Parse(time.RFC3339, job.LeaseExpiresAt)
	if err != nil {
		return leaseOutcome{Err: err}
	}
	leaseDuration := time.Duration(job.LeaseTimeoutSeconds) * time.Second
	threshold := renewalThreshold(leaseDuration)

	for {
		now := time.Now().UTC()
		wait := expiresAt.Add(-threshold).Sub(now)
		if wait < 0 {
			wait = 0
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return leaseOutcome{}
		case <-timer.C:
		}

		response, valid, err := a.extend(ctx, job, expiresAt)
		if err != nil {
			cancel()
			return leaseOutcome{Err: err}
		}
		if !valid {
			cancel()
			return leaseOutcome{LostLease: true}
		}
		expiresAt, err = time.Parse(time.RFC3339, response.LeaseExpiresAt)
		if err != nil {
			return leaseOutcome{Err: err}
		}
	}
}

func renewalThreshold(leaseDuration time.Duration) time.Duration {
	twentyPercent := leaseDuration / 5
	if twentyPercent <= 0 {
		twentyPercent = time.Second
	}
	if twentyPercent < 60*time.Second {
		return twentyPercent
	}
	return 60 * time.Second
}

func (a *agent) extend(ctx context.Context, job *jobLease, currentExpiry time.Time) (extendResponse, bool, error) {
	request := extendRequest{AgentID: a.agentID, JobID: job.JobID, AttemptID: job.AttemptID}
	backoff := newExpBackoff()
	for {
		status, body, err := a.postJSON(ctx, "/v1/jobs/extend", request)
		if err == nil {
			switch status {
			case http.StatusOK:
				var response extendResponse
				if err := json.Unmarshal(body, &response); err != nil {
					return extendResponse{}, false, err
				}
				return response, true, nil
			case http.StatusConflict:
				return extendResponse{}, false, nil
			default:
				return extendResponse{}, false, fmt.Errorf("unexpected extend response %d: %s", status, string(body))
			}
		}

		delay := backoff.Next()
		if time.Now().UTC().Add(delay).After(currentExpiry) {
			return extendResponse{}, false, nil
		}
		if err := sleepWithContext(ctx, jitterDelay(delay)); err != nil {
			return extendResponse{}, false, err
		}
	}
}

func (a *agent) complete(ctx context.Context, job *jobLease, result completionResult) (bool, error) {
	status, body, err := a.postJSONWithRetry(ctx, "/v1/jobs/complete", completeRequest{
		AgentID:   a.agentID,
		JobID:     job.JobID,
		AttemptID: job.AttemptID,
		Result:    result,
	}, map[int]bool{
		http.StatusOK:       true,
		http.StatusConflict: true,
	})
	if err != nil {
		return false, err
	}
	if status == http.StatusConflict {
		return false, nil
	}
	if len(bytes.TrimSpace(body)) != 0 {
		return true, nil
	}
	return true, nil
}

func (a *agent) postJSONWithRetry(ctx context.Context, path string, payload any, acceptedStatuses map[int]bool) (int, []byte, error) {
	backoff := newExpBackoff()
	for {
		status, body, err := a.postJSON(ctx, path, payload)
		if err == nil {
			if acceptedStatuses[status] {
				return status, body, nil
			}
			return status, body, fmt.Errorf("unexpected response %d: %s", status, string(body))
		}
		if err := sleepWithContext(ctx, jitterDelay(backoff.Next())); err != nil {
			return 0, nil, err
		}
	}
}

func (a *agent) postJSON(ctx context.Context, path string, payload any) (int, []byte, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, err
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(a.coordinatorURL, "/")+path, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	request.SetBasicAuth(a.username, a.password)
	request.Header.Set("Content-Type", "application/json")

	response, err := a.httpClient.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil, err
	}
	if response.StatusCode >= 500 {
		return 0, nil, fmt.Errorf("coordinator returned %d: %s", response.StatusCode, string(body))
	}
	return response.StatusCode, body, nil
}

type expBackoff struct {
	current time.Duration
}

func newExpBackoff() *expBackoff {
	return &expBackoff{current: time.Second}
}

func (b *expBackoff) Next() time.Duration {
	delay := b.current
	if delay < time.Second {
		delay = time.Second
	}
	next := b.current * 2
	if next > 60*time.Second {
		next = 60 * time.Second
	}
	b.current = next
	if delay > 60*time.Second {
		delay = 60 * time.Second
	}
	return delay
}

func jitterDelay(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	factor := 0.5 + rand.Float64()
	return time.Duration(float64(base) * factor)
}

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
