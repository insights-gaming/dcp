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

	mu             sync.Mutex
	stopClaims     bool
	stopReason     string
	claimedJobs    int
	completedJobs  int
	succeededJobs  int
	failedJobs     int
	reportedJobs   int
	unreportedJobs int
	lostLeaseJobs  int
}

type leaseOutcome struct {
	LostLease bool
	Err       error
}

type extendOutcome struct {
	Response    extendResponse
	LeaseValid  bool
	StopRenewal bool
}

type completeOutcome struct {
	Accepted   bool
	Unreported bool
}

type agentSummary struct {
	ClaimedJobs    int
	CompletedJobs  int
	SucceededJobs  int
	FailedJobs     int
	ReportedJobs   int
	UnreportedJobs int
	LostLeaseJobs  int
	StopReason     string
}

type coordinatorUnavailableError struct {
	Err error
}

func (e *coordinatorUnavailableError) Error() string {
	return e.Err.Error()
}

func (e *coordinatorUnavailableError) Unwrap() error {
	return e.Err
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

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	errCh := make(chan error, cli.Concurrency)
	for i := 0; i < cli.Concurrency; i++ {
		wg.Add(1)
		go func(workerIndex int) {
			defer wg.Done()
			if err := a.worker(runCtx, workerIndex+1); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- err
				cancel()
			}
		}(i)
	}

	wg.Wait()
	close(errCh)

	var firstErr error
	for err := range errCh {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	summary := a.summary()
	if ctx.Err() != nil {
		printAgentSummary("transfer interrupted", summary)
		return 1, ctx.Err()
	}
	if firstErr != nil {
		printAgentSummary("transfer failed", summary)
		return 1, firstErr
	}
	printAgentSummary("transfer complete", summary)
	return 0, nil
}

func (a *agent) worker(ctx context.Context, workerIndex int) error {
	for {
		if a.shouldStopClaims() {
			return nil
		}

		job, noWork, err := a.claim(ctx)
		if err != nil {
			return fmt.Errorf("worker %d claim failed: %w", workerIndex, err)
		}
		if noWork {
			return nil
		}

		a.recordClaim()
		if err := a.processJob(ctx, job); err != nil {
			return fmt.Errorf("worker %d job %s failed: %w", workerIndex, job.JobID, err)
		}
	}
}

func (a *agent) claim(ctx context.Context) (*jobLease, bool, error) {
	status, body, err := a.postJSON(ctx, "/v1/jobs/claim", claimRequest{AgentID: a.agentID})
	if err != nil {
		if isCoordinatorUnavailable(err) {
			a.signalStop(`coordinator connection failed; treating it as no more work`)
			return nil, true, nil
		}
		return nil, false, err
	}

	switch {
	case status == http.StatusOK:
		var response claimResponse
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, false, err
		}
		if response.Job == nil {
			return nil, false, errors.New("coordinator returned empty job response")
		}
		return response.Job, false, nil
	case status == http.StatusNoContent:
		a.signalStop(`coordinator returned 204 No Content; treating it as transfer complete`)
		return nil, true, nil
	case status >= 500:
		a.signalStop(fmt.Sprintf("coordinator returned %d; treating it as no more work", status))
		return nil, true, nil
	case status >= 400:
		return nil, false, httpStatusError("claim", status, body)
	default:
		return nil, false, fmt.Errorf("unexpected claim response %d: %s", status, strings.TrimSpace(string(body)))
	}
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
		a.recordLostLease()
		return nil
	}
	if failure != nil && errors.Is(failure.Err, context.Canceled) && ctx.Err() == nil {
		return nil
	}

	result := completionFromMetrics(metrics, failure)
	outcome, err := a.complete(ctx, job, result)
	if err != nil {
		return err
	}
	if outcome.Unreported {
		a.recordCompleted(result, false)
		return nil
	}
	if !outcome.Accepted {
		a.recordLostLease()
		return nil
	}
	a.recordCompleted(result, true)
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

		outcome, err := a.extend(ctx, job)
		if err != nil {
			cancel()
			return leaseOutcome{Err: err}
		}
		if outcome.StopRenewal {
			return leaseOutcome{}
		}
		if !outcome.LeaseValid {
			cancel()
			return leaseOutcome{LostLease: true}
		}
		expiresAt, err = time.Parse(time.RFC3339, outcome.Response.LeaseExpiresAt)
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

func (a *agent) extend(ctx context.Context, job *jobLease) (extendOutcome, error) {
	request := extendRequest{AgentID: a.agentID, JobID: job.JobID, AttemptID: job.AttemptID}
	status, body, err := a.postJSON(ctx, "/v1/jobs/extend", request)
	if err != nil {
		if isCoordinatorUnavailable(err) {
			a.signalStop(`coordinator became unavailable during lease renewal; stopping new claims and allowing local jobs to finish`)
			return extendOutcome{LeaseValid: true, StopRenewal: true}, nil
		}
		return extendOutcome{}, err
	}

	switch {
	case status == http.StatusOK:
		var response extendResponse
		if err := json.Unmarshal(body, &response); err != nil {
			return extendOutcome{}, err
		}
		return extendOutcome{Response: response, LeaseValid: true}, nil
	case status == http.StatusConflict:
		return extendOutcome{LeaseValid: false}, nil
	case status >= 500:
		a.signalStop(fmt.Sprintf("coordinator returned %d during lease renewal; stopping new claims and allowing local jobs to finish", status))
		return extendOutcome{LeaseValid: true, StopRenewal: true}, nil
	case status >= 400:
		return extendOutcome{}, httpStatusError("extend", status, body)
	default:
		return extendOutcome{}, fmt.Errorf("unexpected extend response %d: %s", status, strings.TrimSpace(string(body)))
	}
}

func (a *agent) complete(ctx context.Context, job *jobLease, result completionResult) (completeOutcome, error) {
	status, body, err := a.postJSON(ctx, "/v1/jobs/complete", completeRequest{
		AgentID:   a.agentID,
		JobID:     job.JobID,
		AttemptID: job.AttemptID,
		Result:    result,
	})
	if err != nil {
		if isCoordinatorUnavailable(err) {
			a.signalStop(`coordinator became unavailable during result submission; treating it as transfer complete`)
			return completeOutcome{Unreported: true}, nil
		}
		return completeOutcome{}, err
	}

	switch {
	case status == http.StatusOK:
		return completeOutcome{Accepted: true}, nil
	case status == http.StatusConflict:
		return completeOutcome{}, nil
	case status >= 500:
		a.signalStop(fmt.Sprintf("coordinator returned %d during result submission; treating it as transfer complete", status))
		return completeOutcome{Unreported: true}, nil
	case status >= 400:
		return completeOutcome{}, httpStatusError("complete", status, body)
	default:
		return completeOutcome{}, fmt.Errorf("unexpected complete response %d: %s", status, strings.TrimSpace(string(body)))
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
		return 0, nil, &coordinatorUnavailableError{Err: err}
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil, err
	}
	return response.StatusCode, body, nil
}

func isCoordinatorUnavailable(err error) bool {
	var unavailable *coordinatorUnavailableError
	return errors.As(err, &unavailable)
}

func httpStatusError(operation string, status int, body []byte) error {
	text := strings.TrimSpace(string(body))
	if text == "" {
		return fmt.Errorf("%s failed with HTTP %d", operation, status)
	}
	return fmt.Errorf("%s failed with HTTP %d: %s", operation, status, text)
}

func (a *agent) signalStop(reason string) {
	a.mu.Lock()
	if a.stopClaims {
		a.mu.Unlock()
		return
	}
	a.stopClaims = true
	a.stopReason = reason
	a.mu.Unlock()
	fmt.Fprintf(os.Stderr, "agent stopping new claims: %s\n", reason)
}

func (a *agent) shouldStopClaims() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stopClaims
}

func (a *agent) recordClaim() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.claimedJobs++
}

func (a *agent) recordCompleted(result completionResult, reported bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.completedJobs++
	if result.Status == statusSucceeded {
		a.succeededJobs++
	} else {
		a.failedJobs++
	}
	if reported {
		a.reportedJobs++
	} else {
		a.unreportedJobs++
	}
}

func (a *agent) recordLostLease() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.lostLeaseJobs++
}

func (a *agent) summary() agentSummary {
	a.mu.Lock()
	defer a.mu.Unlock()
	return agentSummary{
		ClaimedJobs:    a.claimedJobs,
		CompletedJobs:  a.completedJobs,
		SucceededJobs:  a.succeededJobs,
		FailedJobs:     a.failedJobs,
		ReportedJobs:   a.reportedJobs,
		UnreportedJobs: a.unreportedJobs,
		LostLeaseJobs:  a.lostLeaseJobs,
		StopReason:     a.stopReason,
	}
}

func printAgentSummary(prefix string, summary agentSummary) {
	fmt.Printf("%s claimed_jobs=%d completed_jobs=%d succeeded_jobs=%d failed_jobs=%d reported_jobs=%d unreported_jobs=%d lost_lease_jobs=%d stop_reason=%q\n",
		prefix,
		summary.ClaimedJobs,
		summary.CompletedJobs,
		summary.SucceededJobs,
		summary.FailedJobs,
		summary.ReportedJobs,
		summary.UnreportedJobs,
		summary.LostLeaseJobs,
		summary.StopReason,
	)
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
