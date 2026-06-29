package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	metadataFileName = "metadata.json"
	attemptsFileName = "attempts.csv"

	statusSucceeded = "succeeded"
	statusFailed    = "failed"
	statusExpired   = "expired"
)

type metadataMode string

const (
	metadataModeNone   metadataMode = "none"
	metadataModeCommon metadataMode = "common"
	metadataModeAll    metadataMode = "all"
)

func (m metadataMode) validate() error {
	switch m {
	case metadataModeNone, metadataModeCommon, metadataModeAll:
		return nil
	default:
		return fmt.Errorf("invalid metadata mode %q", m)
	}
}

type locationSpec struct {
	Type            string `json:"type"`
	Endpoint        string `json:"endpoint"`
	Bucket          string `json:"bucket"`
	Region          string `json:"region,omitempty"`
	AccessKeyID     string `json:"accessKeyId"`
	SecretAccessKey string `json:"secretAccessKey"`
	SessionToken    string `json:"sessionToken,omitempty"`
	Prefix          string `json:"prefix,omitempty"`
}

func (s locationSpec) validate() error {
	if s.Type != "s3" {
		return fmt.Errorf("unsupported location type %q", s.Type)
	}
	if strings.TrimSpace(s.Endpoint) == "" {
		return errors.New("location endpoint is required")
	}
	if strings.TrimSpace(s.Bucket) == "" {
		return errors.New("location bucket is required")
	}
	if strings.TrimSpace(s.AccessKeyID) == "" {
		return errors.New("location accessKeyId is required")
	}
	if strings.TrimSpace(s.SecretAccessKey) == "" {
		return errors.New("location secretAccessKey is required")
	}
	return nil
}

type runSettings struct {
	JobDeadlineSeconds int64        `json:"jobDeadlineSeconds"`
	MaxAttempts        int          `json:"maxAttempts"`
	MetadataMode       metadataMode `json:"metadataMode"`
	AgentUser          string       `json:"agentUser"`
	Password           string       `json:"password"`
}

func (s runSettings) validate() error {
	if s.JobDeadlineSeconds <= 0 {
		return errors.New("job deadline must be positive")
	}
	if s.MaxAttempts <= 0 {
		return errors.New("max attempts must be positive")
	}
	if err := s.MetadataMode.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(s.AgentUser) == "" {
		return errors.New("agent user is required")
	}
	if strings.TrimSpace(s.Password) == "" {
		return errors.New("password is required")
	}
	return nil
}

type runMetadata struct {
	Source      locationSpec `json:"source"`
	Destination locationSpec `json:"destination"`
	InputKeys   []string     `json:"inputKeys"`
	CreatedAt   time.Time    `json:"createdAt"`
	Settings    runSettings  `json:"settings"`
}

func (m runMetadata) validate() error {
	if err := m.Source.validate(); err != nil {
		return fmt.Errorf("invalid source: %w", err)
	}
	if err := m.Destination.validate(); err != nil {
		return fmt.Errorf("invalid destination: %w", err)
	}
	if len(m.InputKeys) == 0 {
		return errors.New("at least one input key is required")
	}
	if err := m.Settings.validate(); err != nil {
		return fmt.Errorf("invalid settings: %w", err)
	}
	return nil
}

type claimRequest struct {
	AgentID string `json:"agentId"`
}

type claimResponse struct {
	Job *jobLease `json:"job,omitempty"`
}

type jobLease struct {
	JobID               string       `json:"jobId"`
	AttemptID           string       `json:"attemptId"`
	InputKey            string       `json:"inputKey"`
	SourceKey           string       `json:"sourceKey"`
	DestinationKey      string       `json:"destinationKey"`
	MetadataMode        metadataMode `json:"metadataMode"`
	Source              locationSpec `json:"source"`
	Destination         locationSpec `json:"destination"`
	LeaseTimeoutSeconds int          `json:"leaseTimeoutSeconds"`
	LeaseExpiresAt      string       `json:"leaseExpiresAt"`
}

type extendRequest struct {
	AgentID   string `json:"agentId"`
	JobID     string `json:"jobId"`
	AttemptID string `json:"attemptId"`
}

type extendResponse struct {
	LeaseTimeoutSeconds int    `json:"leaseTimeoutSeconds"`
	LeaseExpiresAt      string `json:"leaseExpiresAt"`
}

type completeRequest struct {
	AgentID   string           `json:"agentId"`
	JobID     string           `json:"jobId"`
	AttemptID string           `json:"attemptId"`
	Result    completionResult `json:"result"`
}

type completionResult struct {
	Status             string  `json:"status"`
	Retryable          bool    `json:"retryable"`
	ErrorCode          string  `json:"errorCode"`
	ErrorMessage       string  `json:"errorMessage"`
	BytesTransferred   int64   `json:"bytesTransferred"`
	DownloadDurationMs int64   `json:"downloadDurationMs"`
	UploadDurationMs   int64   `json:"uploadDurationMs"`
	TotalDurationMs    int64   `json:"totalDurationMs"`
	AvgDownloadBps     float64 `json:"avgDownloadBps"`
	AvgUploadBps       float64 `json:"avgUploadBps"`
	PctTimeDownloading float64 `json:"pctTimeDownloading"`
	PctTimeUploading   float64 `json:"pctTimeUploading"`
}

func (r completionResult) validate() error {
	if r.Status != statusSucceeded && r.Status != statusFailed {
		return fmt.Errorf("invalid result status %q", r.Status)
	}
	if r.Status == statusSucceeded && r.Retryable {
		return errors.New("successful result cannot be retryable")
	}
	return nil
}

type attemptRecord struct {
	JobID               string
	AttemptID           string
	AgentID             string
	InputKey            string
	SourceKey           string
	DestinationKey      string
	Status              string
	Retryable           bool
	ErrorCode           string
	ErrorMessage        string
	StartedAt           time.Time
	FinishedAt          time.Time
	LeaseTimeoutSeconds int
	BytesTransferred    int64
	DownloadDurationMs  int64
	UploadDurationMs    int64
	TotalDurationMs     int64
	AvgDownloadBps      float64
	AvgUploadBps        float64
	PctTimeDownloading  float64
	PctTimeUploading    float64
}

func attemptCSVHeader() []string {
	return []string{
		"job_id",
		"attempt_id",
		"agent_id",
		"input_key",
		"source_key",
		"destination_key",
		"status",
		"retryable",
		"error_code",
		"error_message",
		"started_at",
		"finished_at",
		"lease_timeout_seconds",
		"bytes_transferred",
		"download_duration_ms",
		"upload_duration_ms",
		"total_duration_ms",
		"avg_download_bps",
		"avg_upload_bps",
		"pct_time_downloading",
		"pct_time_uploading",
	}
}

func (r attemptRecord) toCSVRow() []string {
	return []string{
		r.JobID,
		r.AttemptID,
		r.AgentID,
		r.InputKey,
		r.SourceKey,
		r.DestinationKey,
		r.Status,
		strconv.FormatBool(r.Retryable),
		r.ErrorCode,
		r.ErrorMessage,
		formatTimestamp(r.StartedAt),
		formatTimestamp(r.FinishedAt),
		strconv.Itoa(r.LeaseTimeoutSeconds),
		strconv.FormatInt(r.BytesTransferred, 10),
		strconv.FormatInt(r.DownloadDurationMs, 10),
		strconv.FormatInt(r.UploadDurationMs, 10),
		strconv.FormatInt(r.TotalDurationMs, 10),
		formatFloat(r.AvgDownloadBps),
		formatFloat(r.AvgUploadBps),
		formatFloat(r.PctTimeDownloading),
		formatFloat(r.PctTimeUploading),
	}
}

func parseAttemptRecords(path string) ([]attemptRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.FieldsPerRecord = -1

	header, err := reader.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, err
	}

	index := map[string]int{}
	for i, name := range header {
		index[name] = i
	}

	get := func(row []string, name string) string {
		i, ok := index[name]
		if !ok || i >= len(row) {
			return ""
		}
		return row[i]
	}

	var records []attemptRecord
	for {
		row, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		record, err := attemptRecordFromCSV(get, row)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, nil
}

func attemptRecordFromCSV(get func([]string, string) string, row []string) (attemptRecord, error) {
	parseTimeValue := func(name string) (time.Time, error) {
		value := get(row, name)
		if value == "" {
			return time.Time{}, nil
		}
		return time.Parse(time.RFC3339, value)
	}
	parseIntValue := func(name string) (int64, error) {
		value := get(row, name)
		if value == "" {
			return 0, nil
		}
		return strconv.ParseInt(value, 10, 64)
	}
	parseFloatValue := func(name string) (float64, error) {
		value := get(row, name)
		if value == "" {
			return 0, nil
		}
		return strconv.ParseFloat(value, 64)
	}

	startedAt, err := parseTimeValue("started_at")
	if err != nil {
		return attemptRecord{}, err
	}
	finishedAt, err := parseTimeValue("finished_at")
	if err != nil {
		return attemptRecord{}, err
	}
	leaseTimeout, err := parseIntValue("lease_timeout_seconds")
	if err != nil {
		return attemptRecord{}, err
	}
	bytesTransferred, err := parseIntValue("bytes_transferred")
	if err != nil {
		return attemptRecord{}, err
	}
	downloadDurationMs, err := parseIntValue("download_duration_ms")
	if err != nil {
		return attemptRecord{}, err
	}
	uploadDurationMs, err := parseIntValue("upload_duration_ms")
	if err != nil {
		return attemptRecord{}, err
	}
	totalDurationMs, err := parseIntValue("total_duration_ms")
	if err != nil {
		return attemptRecord{}, err
	}
	avgDownloadBps, err := parseFloatValue("avg_download_bps")
	if err != nil {
		return attemptRecord{}, err
	}
	avgUploadBps, err := parseFloatValue("avg_upload_bps")
	if err != nil {
		return attemptRecord{}, err
	}
	pctTimeDownloading, err := parseFloatValue("pct_time_downloading")
	if err != nil {
		return attemptRecord{}, err
	}
	pctTimeUploading, err := parseFloatValue("pct_time_uploading")
	if err != nil {
		return attemptRecord{}, err
	}
	retryable, err := strconv.ParseBool(defaultString(get(row, "retryable"), "false"))
	if err != nil {
		return attemptRecord{}, err
	}

	return attemptRecord{
		JobID:               get(row, "job_id"),
		AttemptID:           get(row, "attempt_id"),
		AgentID:             get(row, "agent_id"),
		InputKey:            get(row, "input_key"),
		SourceKey:           get(row, "source_key"),
		DestinationKey:      get(row, "destination_key"),
		Status:              get(row, "status"),
		Retryable:           retryable,
		ErrorCode:           get(row, "error_code"),
		ErrorMessage:        get(row, "error_message"),
		StartedAt:           startedAt,
		FinishedAt:          finishedAt,
		LeaseTimeoutSeconds: int(leaseTimeout),
		BytesTransferred:    bytesTransferred,
		DownloadDurationMs:  downloadDurationMs,
		UploadDurationMs:    uploadDurationMs,
		TotalDurationMs:     totalDurationMs,
		AvgDownloadBps:      avgDownloadBps,
		AvgUploadBps:        avgUploadBps,
		PctTimeDownloading:  pctTimeDownloading,
		PctTimeUploading:    pctTimeUploading,
	}, nil
}

func ensureAttemptsFile(path string) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil
		}
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	if err := writer.Write(attemptCSVHeader()); err != nil {
		return err
	}
	writer.Flush()
	return writer.Error()
}

func appendAttemptRecord(path string, record attemptRecord) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	if err := writer.Write(record.toCSVRow()); err != nil {
		return err
	}
	writer.Flush()
	return writer.Error()
}

func formatTimestamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func defaultString(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}
