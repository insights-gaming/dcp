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
	coordinatorURL  string
	username        string
	password        string
	agentID         string
	concurrency     int
	httpClient      *http.Client
	endpointRewrite []hostRewriteRule
	ui              *liveView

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
	workers        []agentWorkerState
}

type agentWorkerState struct {
	Status     string
	InputKey   string
	JobID      string
	TotalBytes int64
	BytesDone  int64
	StartedAt  time.Time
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
		endpointRewrite: cli.EndpointRewrite,
		workers:         make([]agentWorkerState, cli.Concurrency),
	}
	for i := range a.workers {
		a.workers[i].Status = "idle"
	}
	a.ui = newLiveView(a.renderDashboard)
	a.ui.Start()
	defer a.ui.Stop()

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
			a.markWorkerIdle(workerIndex)
			return nil
		}

		job, noWork, err := a.claim(ctx)
		if err != nil {
			a.markWorkerIdle(workerIndex)
			return fmt.Errorf("worker %d claim failed: %w", workerIndex, err)
		}
		if noWork {
			a.markWorkerIdle(workerIndex)
			return nil
		}

		a.recordClaim()
		a.prepareWorker(workerIndex, job)
		if err := a.processJob(ctx, workerIndex, job); err != nil {
			a.markWorkerIdle(workerIndex)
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

func (a *agent) processJob(ctx context.Context, workerIndex int, job *jobLease) error {
	leaseCtx, leaseCancel := context.WithCancel(ctx)
	defer leaseCancel()

	leaseDone := make(chan leaseOutcome, 1)
	go func() {
		leaseDone <- a.manageLease(leaseCtx, leaseCancel, job)
	}()

	rewrittenJob, err := a.rewriteJobEndpoints(job)
	if err != nil {
		return err
	}

	hooks := &transferHooks{
		OnSize: func(size int64) {
			a.startWorkerTransfer(workerIndex, size)
		},
		OnProgress: func(bytesRead int64) {
			a.updateWorkerProgress(workerIndex, bytesRead)
		},
	}
	metrics, failure := transferObject(leaseCtx, rewrittenJob, rewrittenJob.MetadataMode, hooks)
	leaseCancel()
	leaseOutcome := <-leaseDone
	if leaseOutcome.Err != nil {
		return leaseOutcome.Err
	}
	if leaseOutcome.LostLease {
		a.recordLostLease()
		a.markWorkerIdle(workerIndex)
		return nil
	}
	if failure != nil && errors.Is(failure.Err, context.Canceled) && ctx.Err() == nil {
		a.markWorkerIdle(workerIndex)
		return nil
	}

	result := completionFromMetrics(metrics, failure)
	outcome, err := a.complete(ctx, job, result)
	if err != nil {
		return err
	}
	if outcome.Unreported {
		a.recordCompleted(result, false)
		a.markWorkerIdle(workerIndex)
		return nil
	}
	if !outcome.Accepted {
		a.recordLostLease()
		a.markWorkerIdle(workerIndex)
		return nil
	}
	a.recordCompleted(result, true)
	a.markWorkerIdle(workerIndex)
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

func (a *agent) rewriteJobEndpoints(job *jobLease) (*jobLease, error) {
	if len(a.endpointRewrite) == 0 {
		return job, nil
	}
	rewritten := *job
	source, err := applyEndpointRewrites(rewritten.Source, a.endpointRewrite)
	if err != nil {
		return nil, fmt.Errorf("rewrite source endpoint: %w", err)
	}
	destination, err := applyEndpointRewrites(rewritten.Destination, a.endpointRewrite)
	if err != nil {
		return nil, fmt.Errorf("rewrite destination endpoint: %w", err)
	}
	rewritten.Source = source
	rewritten.Destination = destination
	return &rewritten, nil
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
	if !a.ui.enabled {
		fmt.Fprintf(os.Stderr, "agent stopping new claims: %s\n", reason)
	}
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

func (a *agent) prepareWorker(workerIndex int, job *jobLease) {
	a.mu.Lock()
	defer a.mu.Unlock()
	worker := &a.workers[workerIndex-1]
	worker.Status = "preparing"
	worker.JobID = job.JobID
	worker.InputKey = job.InputKey
	worker.TotalBytes = 0
	worker.BytesDone = 0
	worker.StartedAt = time.Now()
}

func (a *agent) startWorkerTransfer(workerIndex int, totalBytes int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	worker := &a.workers[workerIndex-1]
	worker.Status = "running"
	worker.TotalBytes = totalBytes
	if worker.StartedAt.IsZero() {
		worker.StartedAt = time.Now()
	}
}

func (a *agent) updateWorkerProgress(workerIndex int, bytesDone int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	worker := &a.workers[workerIndex-1]
	worker.Status = "running"
	worker.BytesDone = bytesDone
	if worker.StartedAt.IsZero() {
		worker.StartedAt = time.Now()
	}
}

func (a *agent) markWorkerIdle(workerIndex int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	worker := &a.workers[workerIndex-1]
	worker.Status = "idle"
	worker.JobID = ""
	worker.InputKey = ""
	worker.TotalBytes = 0
	worker.BytesDone = 0
	worker.StartedAt = time.Time{}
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

func (a *agent) renderDashboard(width, height int) string {
	a.mu.Lock()
	defer a.mu.Unlock()

	var builder strings.Builder
	builder.WriteString(ellipsizeRight(fmt.Sprintf("dcp agent  coordinator=%s  agent_id=%s  user=%s", a.coordinatorURL, a.agentID, a.username), width))
	builder.WriteString("\n")

	combinedSpeed := 0.0
	runningWorkers := 0
	for _, worker := range a.workers {
		if worker.Status != "running" {
			continue
		}
		elapsed := time.Since(worker.StartedAt).Seconds()
		if elapsed <= 0 {
			continue
		}
		combinedSpeed += float64(worker.BytesDone) / elapsed
		runningWorkers++
	}
	statsLine := fmt.Sprintf("running=%d  succeeded=%d  failed=%d  combined_speed=%s  claimed=%d  completed=%d", runningWorkers, a.succeededJobs, a.failedJobs, formatRate(combinedSpeed), a.claimedJobs, a.completedJobs)
	builder.WriteString(ellipsizeRight(statsLine, width))
	builder.WriteString("\n")
	if a.stopReason != "" {
		builder.WriteString(ellipsizeRight("stop="+fmt.Sprintf("%q", a.stopReason), width))
		builder.WriteString("\n")
	} else {
		builder.WriteString("\n")
	}

	availableRows := maxInt(height-3, 1)
	visibleWorkers := minInt(len(a.workers), availableRows)
	for i := 0; i < visibleWorkers; i++ {
		builder.WriteString(renderAgentWorkerLine(width, i+1, a.workers[i]))
		if i < visibleWorkers-1 {
			builder.WriteString("\n")
		}
	}
	return builder.String()
}

func renderAgentWorkerLine(width, index int, worker agentWorkerState) string {
	label := fmt.Sprintf("thread %02d", index)
	switch worker.Status {
	case "running":
		elapsed := time.Since(worker.StartedAt).Seconds()
		speed := 0.0
		if elapsed > 0 {
			speed = float64(worker.BytesDone) / elapsed
		}
		remaining := time.Duration(0)
		if speed > 0 && worker.TotalBytes > worker.BytesDone {
			remainingSeconds := float64(worker.TotalBytes-worker.BytesDone) / speed
			remaining = time.Duration(remainingSeconds * float64(time.Second))
		}
		progress := clampProgress(worker.BytesDone, worker.TotalBytes)
		meta := fmt.Sprintf("%s/%s %s ETA %s", formatBytes(worker.BytesDone), formatBytes(worker.TotalBytes), formatRate(speed), formatETA(remaining))
		key := ellipsizeRight(worker.InputKey, maxInt(width/3, 12))
		barWidth := clampInt(width-len(label)-len(meta)-len(key)-6, 10, 40)
		line := fmt.Sprintf("%s %s %s %s", label, renderProgressBar(barWidth, progress), meta, key)
		return ellipsizeRight(line, width)
	case "preparing":
		key := ellipsizeRight(worker.InputKey, maxInt(width/2, 12))
		barWidth := clampInt(width-len(label)-len(key)-12, 10, 40)
		return ellipsizeRight(fmt.Sprintf("%s %s preparing %s", label, renderProgressBar(barWidth, 0), key), width)
	default:
		barWidth := clampInt(width-len(label)-6, 10, 40)
		return ellipsizeRight(fmt.Sprintf("%s %s idle", label, renderProgressBar(barWidth, 0)), width)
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
