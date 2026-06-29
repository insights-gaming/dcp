package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type coordinator struct {
	mu sync.Mutex

	metadata     runMetadata
	stateDir     string
	listen       string
	attemptsPath string
	ui           *liveView

	jobs                map[string]*jobState
	queue               []string
	nextAttemptSeq      int
	terminalJobs        int
	failedJobs          int
	totalReportedBytes  int64
	totalUploadDuration time.Duration
	reportedCompletions int
	uniqueAgents        map[string]struct{}
	logs                []string
	doneCh              chan struct{}
	doneOnce            sync.Once
}

type jobState struct {
	JobID             string
	InputKey          string
	SourceKey         string
	DestinationKey    string
	AttemptCount      int
	Succeeded         bool
	PermanentlyFailed bool
	Active            *activeAttempt
}

type activeAttempt struct {
	AttemptID           string
	AgentID             string
	StartedAt           time.Time
	LeaseTimeoutSeconds int
	LeaseExpiresAt      time.Time
	Timer               *time.Timer
}

type runSummary struct {
	TotalJobs       int
	SucceededJobs   int
	FailedJobs      int
	PendingJobs     int
	InFlightJobs    int
	AttemptsWritten int
}

func runCoordinator(ctx context.Context, cli coordinatorCLI) (int, error) {
	metadata, stateDir, resumed, err := resolveRunMetadata(cli)
	if err != nil {
		return 1, err
	}
	attemptsPath := stateDir + string(os.PathSeparator) + attemptsFileName
	if err := ensureAttemptsFile(attemptsPath); err != nil {
		return 1, err
	}

	coord, err := newCoordinator(metadata, stateDir, cli.Listen, attemptsPath)
	if err != nil {
		return 1, err
	}
	coord.ui.Start()
	defer coord.ui.Stop()

	if !coord.ui.enabled {
		fmt.Printf("state_dir=%s\n", stateDir)
		fmt.Printf("listen=%s\n", cli.Listen)
		fmt.Printf("agent_user=%s\n", metadata.Settings.AgentUser)
		fmt.Printf("password=%s\n", metadata.Settings.Password)
		if resumed {
			fmt.Printf("resume=true\n")
		} else {
			fmt.Printf("resume=false\n")
		}
	}
	coord.addLogf("coordinator started resume=%t listen=%s state_dir=%s", resumed, cli.Listen, stateDir)

	if coord.isDone() {
		summary := coord.summary()
		printSummary(summary)
		if summary.FailedJobs > 0 {
			return 1, nil
		}
		return 0, nil
	}

	server := &http.Server{
		Addr:    cli.Listen,
		Handler: coord.routes(),
	}
	serverErrCh := make(chan error, 1)
	go func() {
		err := server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
		close(serverErrCh)
	}()

	select {
	case <-coord.doneCh:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
		summary := coord.summary()
		printSummary(summary)
		if summary.FailedJobs > 0 {
			return 1, nil
		}
		return 0, nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
		return 1, ctx.Err()
	case err := <-serverErrCh:
		if err == nil {
			return 1, errors.New("coordinator server stopped unexpectedly")
		}
		return 1, err
	}
}

func newCoordinator(metadata runMetadata, stateDir, listen, attemptsPath string) (*coordinator, error) {
	records, err := parseAttemptRecords(attemptsPath)
	if err != nil {
		return nil, err
	}

	c := &coordinator{
		metadata:     metadata,
		stateDir:     stateDir,
		listen:       listen,
		attemptsPath: attemptsPath,
		jobs:         map[string]*jobState{},
		uniqueAgents: map[string]struct{}{},
		doneCh:       make(chan struct{}),
	}
	c.ui = newLiveView(c.renderDashboard)

	for i, inputKey := range metadata.InputKeys {
		jobID := formatJobID(i + 1)
		c.jobs[jobID] = &jobState{
			JobID:          jobID,
			InputKey:       inputKey,
			SourceKey:      metadata.Source.Prefix + inputKey,
			DestinationKey: metadata.Destination.Prefix + inputKey,
		}
	}

	hadSuccess := make(map[string]bool, len(c.jobs))
	for _, record := range records {
		job, ok := c.jobs[record.JobID]
		if !ok {
			return nil, fmt.Errorf("attempts.csv references unknown job id %q", record.JobID)
		}
		job.AttemptCount++
		if record.Status == statusSucceeded {
			hadSuccess[record.JobID] = true
		}
		if seq := parseAttemptSequence(record.AttemptID); seq >= c.nextAttemptSeq {
			c.nextAttemptSeq = seq + 1
		}
		if record.AgentID != "" {
			c.uniqueAgents[record.AgentID] = struct{}{}
		}
		if record.Status != statusExpired {
			c.totalReportedBytes += maxInt64(record.BytesTransferred, 0)
			c.totalUploadDuration += time.Duration(record.UploadDurationMs) * time.Millisecond
			c.reportedCompletions++
		}
	}
	if c.nextAttemptSeq == 0 {
		c.nextAttemptSeq = 1
	}

	for _, job := range c.jobs {
		switch {
		case hadSuccess[job.JobID]:
			job.Succeeded = true
			c.terminalJobs++
		case job.AttemptCount >= metadata.Settings.MaxAttempts:
			job.PermanentlyFailed = true
			c.terminalJobs++
			c.failedJobs++
		default:
			c.queue = append(c.queue, job.JobID)
		}
	}

	c.setDoneIfFinishedLocked()
	return c, nil
}

func (c *coordinator) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/jobs/claim", c.withAuth(c.handleClaim))
	mux.HandleFunc("/v1/jobs/extend", c.withAuth(c.handleExtend))
	mux.HandleFunc("/v1/jobs/complete", c.withAuth(c.handleComplete))
	return mux
}

func (c *coordinator) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || subtle.ConstantTimeCompare([]byte(user), []byte(c.metadata.Settings.AgentUser)) != 1 || subtle.ConstantTimeCompare([]byte(password), []byte(c.metadata.Settings.Password)) != 1 {
			c.addLogf("request path=%s status=401 remote=%s", r.URL.Path, r.RemoteAddr)
			w.Header().Set("WWW-Authenticate", `Basic realm="dcp"`)
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func (c *coordinator) handleClaim(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}

	var req claimRequest
	if err := decodeJSON(r, &req); err != nil {
		c.addLogf("claim status=400 error=%q", err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.AgentID) == "" {
		c.addLogf("claim status=400 error=%q", "agentId is required")
		http.Error(w, "agentId is required", http.StatusBadRequest)
		return
	}
	c.noteAgent(req.AgentID)

	job, err := c.claimJob(req.AgentID)
	if err != nil {
		c.addLogf("claim agent=%s status=500 error=%q", req.AgentID, err.Error())
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if job == nil {
		c.addLogf("claim agent=%s status=204", req.AgentID)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	c.addLogf("claim agent=%s status=200 job=%s attempt=%s", req.AgentID, job.JobID, job.AttemptID)
	writeJSON(w, http.StatusOK, claimResponse{Job: job})
}

func (c *coordinator) handleExtend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	var req extendRequest
	if err := decodeJSON(r, &req); err != nil {
		c.addLogf("extend status=400 error=%q", err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.AgentID) == "" || strings.TrimSpace(req.JobID) == "" || strings.TrimSpace(req.AttemptID) == "" {
		c.addLogf("extend status=400 error=%q", "agentId, jobId, and attemptId are required")
		http.Error(w, "agentId, jobId, and attemptId are required", http.StatusBadRequest)
		return
	}
	c.noteAgent(req.AgentID)

	response, accepted, err := c.extendLease(req)
	if err != nil {
		c.addLogf("extend agent=%s job=%s attempt=%s status=500 error=%q", req.AgentID, req.JobID, req.AttemptID, err.Error())
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !accepted {
		c.addLogf("extend agent=%s job=%s attempt=%s status=409", req.AgentID, req.JobID, req.AttemptID)
		w.WriteHeader(http.StatusConflict)
		return
	}
	c.addLogf("extend agent=%s job=%s attempt=%s status=200", req.AgentID, req.JobID, req.AttemptID)
	writeJSON(w, http.StatusOK, response)
}

func (c *coordinator) handleComplete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	var req completeRequest
	if err := decodeJSON(r, &req); err != nil {
		c.addLogf("complete status=400 error=%q", err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.AgentID) == "" || strings.TrimSpace(req.JobID) == "" || strings.TrimSpace(req.AttemptID) == "" {
		c.addLogf("complete status=400 error=%q", "agentId, jobId, and attemptId are required")
		http.Error(w, "agentId, jobId, and attemptId are required", http.StatusBadRequest)
		return
	}
	if err := req.Result.validate(); err != nil {
		c.addLogf("complete agent=%s job=%s attempt=%s status=400 error=%q", req.AgentID, req.JobID, req.AttemptID, err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c.noteAgent(req.AgentID)

	accepted, err := c.completeAttempt(req)
	if err != nil {
		c.addLogf("complete agent=%s job=%s attempt=%s status=500 error=%q", req.AgentID, req.JobID, req.AttemptID, err.Error())
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !accepted {
		c.addLogf("complete agent=%s job=%s attempt=%s status=409 result=%s", req.AgentID, req.JobID, req.AttemptID, req.Result.Status)
		w.WriteHeader(http.StatusConflict)
		return
	}
	c.addLogf("complete agent=%s job=%s attempt=%s status=200 result=%s bytes=%d", req.AgentID, req.JobID, req.AttemptID, req.Result.Status, req.Result.BytesTransferred)
	w.WriteHeader(http.StatusOK)
}

func (c *coordinator) claimJob(agentID string) (*jobLease, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.queue) == 0 {
		return nil, nil
	}

	jobID := c.queue[0]
	c.queue = c.queue[1:]
	job := c.jobs[jobID]
	job.AttemptCount++

	leaseTimeoutSeconds := int(c.metadata.Settings.JobDeadlineSeconds)
	startedAt := time.Now().UTC()
	expiresAt := startedAt.Add(time.Duration(leaseTimeoutSeconds) * time.Second)
	attemptID := formatAttemptID(c.nextAttemptSeq)
	c.nextAttemptSeq++

	attempt := &activeAttempt{
		AttemptID:           attemptID,
		AgentID:             agentID,
		StartedAt:           startedAt,
		LeaseTimeoutSeconds: leaseTimeoutSeconds,
		LeaseExpiresAt:      expiresAt,
	}
	attempt.Timer = time.AfterFunc(time.Until(expiresAt), func() {
		c.expireAttempt(jobID, attemptID)
	})
	job.Active = attempt

	return &jobLease{
		JobID:               job.JobID,
		AttemptID:           attempt.AttemptID,
		InputKey:            job.InputKey,
		SourceKey:           job.SourceKey,
		DestinationKey:      job.DestinationKey,
		MetadataMode:        c.metadata.Settings.MetadataMode,
		Source:              c.metadata.Source,
		Destination:         c.metadata.Destination,
		LeaseTimeoutSeconds: attempt.LeaseTimeoutSeconds,
		LeaseExpiresAt:      formatTimestamp(attempt.LeaseExpiresAt),
	}, nil
}

func (c *coordinator) extendLease(req extendRequest) (extendResponse, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	job := c.jobs[req.JobID]
	if job == nil || job.Active == nil || job.Active.AttemptID != req.AttemptID || job.Active.AgentID != req.AgentID {
		return extendResponse{}, false, nil
	}
	if time.Now().UTC().After(job.Active.LeaseExpiresAt) {
		if err := c.expireActiveJobLocked(job, time.Now().UTC()); err != nil {
			return extendResponse{}, false, err
		}
		return extendResponse{}, false, nil
	}

	if job.Active.Timer != nil {
		job.Active.Timer.Stop()
	}

	duration := time.Duration(job.Active.LeaseTimeoutSeconds) * time.Second
	job.Active.LeaseExpiresAt = time.Now().UTC().Add(duration)
	job.Active.Timer = time.AfterFunc(duration, func() {
		c.expireAttempt(job.JobID, req.AttemptID)
	})

	return extendResponse{
		LeaseTimeoutSeconds: job.Active.LeaseTimeoutSeconds,
		LeaseExpiresAt:      formatTimestamp(job.Active.LeaseExpiresAt),
	}, true, nil
}

func (c *coordinator) completeAttempt(req completeRequest) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	job := c.jobs[req.JobID]
	if job == nil || job.Active == nil || job.Active.AttemptID != req.AttemptID || job.Active.AgentID != req.AgentID {
		return false, nil
	}
	if time.Now().UTC().After(job.Active.LeaseExpiresAt) {
		if err := c.expireActiveJobLocked(job, time.Now().UTC()); err != nil {
			return false, err
		}
		return false, nil
	}

	if job.Active.Timer != nil {
		job.Active.Timer.Stop()
	}

	now := time.Now().UTC()
	record := attemptRecord{
		JobID:               job.JobID,
		AttemptID:           job.Active.AttemptID,
		AgentID:             req.AgentID,
		InputKey:            job.InputKey,
		SourceKey:           job.SourceKey,
		DestinationKey:      job.DestinationKey,
		Status:              req.Result.Status,
		Retryable:           req.Result.Retryable,
		ErrorCode:           req.Result.ErrorCode,
		ErrorMessage:        req.Result.ErrorMessage,
		StartedAt:           job.Active.StartedAt,
		FinishedAt:          now,
		LeaseTimeoutSeconds: job.Active.LeaseTimeoutSeconds,
		BytesTransferred:    req.Result.BytesTransferred,
		DownloadDurationMs:  req.Result.DownloadDurationMs,
		UploadDurationMs:    req.Result.UploadDurationMs,
		TotalDurationMs:     req.Result.TotalDurationMs,
		AvgDownloadBps:      req.Result.AvgDownloadBps,
		AvgUploadBps:        req.Result.AvgUploadBps,
		PctTimeDownloading:  req.Result.PctTimeDownloading,
		PctTimeUploading:    req.Result.PctTimeUploading,
	}
	if err := appendAttemptRecord(c.attemptsPath, record); err != nil {
		job.Active.Timer = time.AfterFunc(time.Until(job.Active.LeaseExpiresAt), func() {
			c.expireAttempt(job.JobID, req.AttemptID)
		})
		return false, err
	}

	c.totalReportedBytes += maxInt64(req.Result.BytesTransferred, 0)
	c.totalUploadDuration += time.Duration(req.Result.UploadDurationMs) * time.Millisecond
	c.reportedCompletions++

	job.Active = nil
	if req.Result.Status == statusSucceeded {
		job.Succeeded = true
		c.terminalJobs++
		c.setDoneIfFinishedLocked()
		return true, nil
	}

	if req.Result.Retryable && job.AttemptCount < c.metadata.Settings.MaxAttempts {
		c.queue = append(c.queue, job.JobID)
		return true, nil
	}

	job.PermanentlyFailed = true
	c.terminalJobs++
	c.failedJobs++
	c.setDoneIfFinishedLocked()
	return true, nil
}

func (c *coordinator) expireAttempt(jobID, attemptID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	job := c.jobs[jobID]
	if job == nil || job.Active == nil || job.Active.AttemptID != attemptID {
		return
	}
	if time.Now().UTC().Before(job.Active.LeaseExpiresAt) {
		remaining := time.Until(job.Active.LeaseExpiresAt)
		job.Active.Timer = time.AfterFunc(remaining, func() {
			c.expireAttempt(jobID, attemptID)
		})
		return
	}
	if err := c.expireActiveJobLocked(job, time.Now().UTC()); err != nil {
		fmt.Fprintf(os.Stderr, "failed to record expired attempt %s for job %s: %v\n", attemptID, jobID, err)
		job.Active.Timer = time.AfterFunc(time.Second, func() {
			c.expireAttempt(jobID, attemptID)
		})
		return
	}
	c.logs = appendLogLine(c.logs, fmt.Sprintf("%s expire job=%s attempt=%s", time.Now().Format("15:04:05"), jobID, attemptID))
}

func (c *coordinator) expireActiveJobLocked(job *jobState, finishedAt time.Time) error {
	if job.Active == nil {
		return nil
	}
	if job.Active.Timer != nil {
		job.Active.Timer.Stop()
	}
	record := attemptRecord{
		JobID:               job.JobID,
		AttemptID:           job.Active.AttemptID,
		AgentID:             job.Active.AgentID,
		InputKey:            job.InputKey,
		SourceKey:           job.SourceKey,
		DestinationKey:      job.DestinationKey,
		Status:              statusExpired,
		Retryable:           true,
		StartedAt:           job.Active.StartedAt,
		FinishedAt:          finishedAt.UTC(),
		LeaseTimeoutSeconds: job.Active.LeaseTimeoutSeconds,
	}
	if err := appendAttemptRecord(c.attemptsPath, record); err != nil {
		return err
	}
	job.Active = nil
	if job.AttemptCount < c.metadata.Settings.MaxAttempts {
		c.queue = append(c.queue, job.JobID)
		return nil
	}
	job.PermanentlyFailed = true
	c.terminalJobs++
	c.failedJobs++
	c.setDoneIfFinishedLocked()
	return nil
}

func (c *coordinator) setDoneIfFinishedLocked() {
	if c.terminalJobs >= len(c.jobs) {
		c.doneOnce.Do(func() {
			close(c.doneCh)
		})
	}
}

func (c *coordinator) isDone() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.terminalJobs >= len(c.jobs)
}

func (c *coordinator) summary() runSummary {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.summaryLocked()
}

func (c *coordinator) summaryLocked() runSummary {
	return runSummary{
		TotalJobs:       len(c.jobs),
		SucceededJobs:   c.terminalJobs - c.failedJobs,
		FailedJobs:      c.failedJobs,
		PendingJobs:     len(c.queue),
		InFlightJobs:    c.inFlightJobsLocked(),
		AttemptsWritten: countAttemptsLocked(c.jobs),
	}
}

func (c *coordinator) inFlightJobsLocked() int {
	inFlight := 0
	for _, job := range c.jobs {
		if job.Active != nil {
			inFlight++
		}
	}
	return inFlight
}

func countAttemptsLocked(jobs map[string]*jobState) int {
	total := 0
	for _, job := range jobs {
		total += job.AttemptCount
	}
	return total
}

func printSummary(summary runSummary) {
	fmt.Printf("summary total=%d succeeded=%d failed=%d pending=%d in_flight=%d attempts=%d\n",
		summary.TotalJobs,
		summary.SucceededJobs,
		summary.FailedJobs,
		summary.PendingJobs,
		summary.InFlightJobs,
		summary.AttemptsWritten,
	)
}

func (c *coordinator) noteAgent(agentID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if agentID != "" {
		c.uniqueAgents[agentID] = struct{}{}
	}
}

func (c *coordinator) addLogf(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	c.mu.Lock()
	c.logs = appendLogLine(c.logs, fmt.Sprintf("%s %s", time.Now().Format("15:04:05"), message))
	c.mu.Unlock()
}

func appendLogLine(lines []string, message string) []string {
	lines = append(lines, message)
	if len(lines) > 200 {
		lines = lines[len(lines)-200:]
	}
	return lines
}

func (c *coordinator) renderDashboard(width, height int) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	summary := c.summaryLocked()
	uniqueAgents := len(c.uniqueAgents)
	combinedSpeed := c.estimatedCombinedSpeedLocked(summary.InFlightJobs)
	eta := c.estimatedETALocked(summary.InFlightJobs)
	progress := 0.0
	if summary.TotalJobs > 0 {
		progress = float64(summary.SucceededJobs+summary.FailedJobs) / float64(summary.TotalJobs)
	}
	reservedRows := 6
	logRows := maxInt(height-reservedRows, 1)
	visibleLogs := c.logs
	if len(visibleLogs) > logRows {
		visibleLogs = visibleLogs[len(visibleLogs)-logRows:]
	}

	var builder strings.Builder
	builder.WriteString(ellipsizeRight(fmt.Sprintf("dcp coordinator  listen=%s  state_dir=%s", c.listen, c.stateDir), width))
	builder.WriteString("\n")
	builder.WriteString(ellipsizeRight(fmt.Sprintf("agent_user=%s  password=%s", c.metadata.Settings.AgentUser, c.metadata.Settings.Password), width))
	builder.WriteString("\n")
	builder.WriteString(ellipsizeRight(fmt.Sprintf("unique_agents=%d  upload_concurrency=%d  queued=%d  succeeded=%d  failed=%d  attempts=%d", uniqueAgents, summary.InFlightJobs, summary.PendingJobs, summary.SucceededJobs, summary.FailedJobs, summary.AttemptsWritten), width))
	builder.WriteString("\n")
	progressText := fmt.Sprintf("%d/%d jobs  speed=%s  eta=%s", summary.SucceededJobs+summary.FailedJobs, summary.TotalJobs, formatRate(combinedSpeed), formatETA(eta))
	barWidth := clampInt(width-len(progressText)-3, 10, 50)
	builder.WriteString(ellipsizeRight(fmt.Sprintf("%s %s", renderProgressBar(barWidth, progress), progressText), width))
	builder.WriteString("\n")
	builder.WriteString("logs:\n")
	if len(visibleLogs) == 0 {
		builder.WriteString("  waiting for requests...")
		return builder.String()
	}
	for i, line := range visibleLogs {
		builder.WriteString(ellipsizeRight("  "+line, width))
		if i < len(visibleLogs)-1 {
			builder.WriteString("\n")
		}
	}
	return builder.String()
}

func (c *coordinator) estimatedCombinedSpeedLocked(inFlight int) float64 {
	if inFlight <= 0 || c.totalUploadDuration <= 0 || c.totalReportedBytes <= 0 {
		return 0
	}
	averagePerThread := float64(c.totalReportedBytes) / c.totalUploadDuration.Seconds()
	return averagePerThread * float64(inFlight)
}

func (c *coordinator) estimatedETALocked(inFlight int) time.Duration {
	if inFlight <= 0 || c.reportedCompletions == 0 || c.totalReportedBytes <= 0 {
		return 0
	}
	remainingJobs := len(c.jobs) - c.terminalJobs
	if remainingJobs <= 0 {
		return 0
	}
	combinedSpeed := c.estimatedCombinedSpeedLocked(inFlight)
	if combinedSpeed <= 0 {
		return 0
	}
	averageBytesPerCompletion := float64(c.totalReportedBytes) / float64(c.reportedCompletions)
	remainingBytes := averageBytesPerCompletion * float64(remainingJobs)
	return time.Duration((remainingBytes / combinedSpeed) * float64(time.Second))
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func formatJobID(n int) string {
	return fmt.Sprintf("job_%06d", n)
}

func formatAttemptID(n int) string {
	return fmt.Sprintf("attempt_%06d", n)
}

func parseAttemptSequence(attemptID string) int {
	const prefix = "attempt_"
	if !strings.HasPrefix(attemptID, prefix) {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimPrefix(attemptID, prefix))
	if err != nil {
		return 0
	}
	return n
}

func decodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	return decoder.Decode(dst)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
