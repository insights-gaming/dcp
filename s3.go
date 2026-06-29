package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type transferFailure struct {
	Code      string
	Retryable bool
	Message   string
	Err       error
}

func (f transferFailure) Error() string {
	if f.Err == nil {
		return f.Message
	}
	return f.Message + ": " + f.Err.Error()
}

type transferMetrics struct {
	BytesTransferred   int64
	DownloadDurationMs int64
	UploadDurationMs   int64
	TotalDurationMs    int64
	AvgDownloadBps     float64
	AvgUploadBps       float64
	PctDownloading     float64
	PctUploading       float64
}

type transferHooks struct {
	OnSize     func(size int64)
	OnProgress func(bytesRead int64)
}

func transferObject(ctx context.Context, job *jobLease, mode metadataMode, hooks *transferHooks) (transferMetrics, *transferFailure) {
	startedAt := time.Now()
	sourceClient, err := newMinioClient(job.Source)
	if err != nil {
		return transferMetrics{}, &transferFailure{Code: "INVALID_CONFIGURATION", Retryable: false, Message: "invalid source configuration", Err: err}
	}
	destinationClient, err := newMinioClient(job.Destination)
	if err != nil {
		return transferMetrics{}, &transferFailure{Code: "INVALID_CONFIGURATION", Retryable: false, Message: "invalid destination configuration", Err: err}
	}

	sourceInfo, err := sourceClient.StatObject(ctx, job.Source.Bucket, job.SourceKey, minio.StatObjectOptions{})
	if err != nil {
		return transferMetrics{}, classifyS3Error("source", err, transferMetrics{})
	}
	if hooks != nil && hooks.OnSize != nil {
		hooks.OnSize(sourceInfo.Size)
	}

	reader, err := sourceClient.GetObject(ctx, job.Source.Bucket, job.SourceKey, minio.GetObjectOptions{})
	if err != nil {
		return transferMetrics{}, classifyS3Error("source", err, transferMetrics{})
	}
	defer reader.Close()

	instrumented := &timedReader{reader: reader}
	if hooks != nil {
		instrumented.onProgress = hooks.OnProgress
	}
	putOptions := buildPutObjectOptions(mode, sourceInfo)

	uploadStarted := time.Now()
	_, err = destinationClient.PutObject(ctx, job.Destination.Bucket, job.DestinationKey, instrumented, sourceInfo.Size, putOptions)
	uploadDuration := time.Since(uploadStarted)
	metrics := buildTransferMetrics(instrumented.bytesRead, instrumented.readDuration, uploadDuration, time.Since(startedAt))
	if err != nil {
		return metrics, classifyS3Error("destination", err, metrics)
	}

	destinationInfo, err := destinationClient.StatObject(ctx, job.Destination.Bucket, job.DestinationKey, minio.StatObjectOptions{})
	if err != nil {
		return metrics, classifyS3Error("destination", err, metrics)
	}
	if destinationInfo.Size != sourceInfo.Size {
		return metrics, &transferFailure{
			Code:      "UPLOAD_ERROR",
			Retryable: true,
			Message:   fmt.Sprintf("destination size mismatch: expected %d bytes, got %d", sourceInfo.Size, destinationInfo.Size),
		}
	}

	return metrics, nil
}

func newMinioClient(spec locationSpec) (*minio.Client, error) {
	parsed, err := url.Parse(spec.Endpoint)
	if err != nil {
		return nil, err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("endpoint %q must start with http:// or https://", spec.Endpoint)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("endpoint %q is missing host", spec.Endpoint)
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return nil, fmt.Errorf("endpoint %q must not include a path; bucket must be provided separately", spec.Endpoint)
	}

	client, err := minio.New(parsed.Host, &minio.Options{
		Creds:  credentials.NewStaticV4(spec.AccessKeyID, spec.SecretAccessKey, spec.SessionToken),
		Secure: parsed.Scheme == "https",
		Region: spec.Region,
	})
	if err != nil {
		return nil, err
	}
	client.SetAppInfo("dcp", "v1")
	return client, nil
}

func buildPutObjectOptions(mode metadataMode, sourceInfo minio.ObjectInfo) minio.PutObjectOptions {
	switch mode {
	case metadataModeNone:
		return minio.PutObjectOptions{}
	case metadataModeCommon:
		return commonPutOptions(sourceInfo)
	case metadataModeAll:
		options := commonPutOptions(sourceInfo)
		if len(sourceInfo.UserMetadata) > 0 {
			options.UserMetadata = make(map[string]string, len(sourceInfo.UserMetadata))
			for key, value := range sourceInfo.UserMetadata {
				options.UserMetadata[key] = value
			}
		} else {
			userMetadata := extractUserMetadata(sourceInfo.Metadata)
			if len(userMetadata) > 0 {
				options.UserMetadata = userMetadata
			}
		}
		if !sourceInfo.Expires.IsZero() {
			options.Expires = sourceInfo.Expires
		}
		if sourceInfo.StorageClass != "" {
			options.StorageClass = sourceInfo.StorageClass
		}
		return options
	default:
		return commonPutOptions(sourceInfo)
	}
}

func commonPutOptions(sourceInfo minio.ObjectInfo) minio.PutObjectOptions {
	return minio.PutObjectOptions{
		ContentType:        firstNonEmpty(sourceInfo.ContentType, headerValue(sourceInfo.Metadata, "Content-Type")),
		ContentEncoding:    firstNonEmpty(sourceInfo.ContentEncoding, headerValue(sourceInfo.Metadata, "Content-Encoding")),
		CacheControl:       headerValue(sourceInfo.Metadata, "Cache-Control"),
		ContentDisposition: headerValue(sourceInfo.Metadata, "Content-Disposition"),
		ContentLanguage:    headerValue(sourceInfo.Metadata, "Content-Language"),
	}
}

func extractUserMetadata(header http.Header) map[string]string {
	metadata := map[string]string{}
	for key, values := range header {
		lower := strings.ToLower(key)
		if !strings.HasPrefix(lower, "x-amz-meta-") || len(values) == 0 {
			continue
		}
		metadata[strings.TrimPrefix(lower, "x-amz-meta-")] = values[0]
	}
	if len(metadata) == 0 {
		return nil
	}
	return metadata
}

func headerValue(header http.Header, key string) string {
	if header == nil {
		return ""
	}
	return header.Get(key)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

type timedReader struct {
	reader       io.Reader
	bytesRead    int64
	readDuration time.Duration
	onProgress   func(bytesRead int64)
}

func (r *timedReader) Read(p []byte) (int, error) {
	started := time.Now()
	n, err := r.reader.Read(p)
	r.readDuration += time.Since(started)
	r.bytesRead += int64(n)
	if n > 0 && r.onProgress != nil {
		r.onProgress(r.bytesRead)
	}
	return n, err
}

func buildTransferMetrics(bytesTransferred int64, downloadDuration, uploadDuration, totalDuration time.Duration) transferMetrics {
	downloadMs := durationMs(downloadDuration)
	uploadMs := durationMs(uploadDuration)
	totalMs := durationMs(totalDuration)
	metrics := transferMetrics{
		BytesTransferred:   bytesTransferred,
		DownloadDurationMs: downloadMs,
		UploadDurationMs:   uploadMs,
		TotalDurationMs:    totalMs,
	}
	if downloadMs > 0 {
		metrics.AvgDownloadBps = float64(bytesTransferred) / (float64(downloadMs) / 1000)
	}
	if uploadMs > 0 {
		metrics.AvgUploadBps = float64(bytesTransferred) / (float64(uploadMs) / 1000)
	}
	if totalMs > 0 {
		metrics.PctDownloading = (float64(downloadMs) / float64(totalMs)) * 100
		metrics.PctUploading = (float64(uploadMs) / float64(totalMs)) * 100
	}
	return metrics
}

func durationMs(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return d.Milliseconds()
}

func classifyS3Error(side string, err error, metrics transferMetrics) *transferFailure {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return &transferFailure{Code: "TIMEOUT", Retryable: true, Message: "transfer canceled", Err: err}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &transferFailure{Code: "TIMEOUT", Retryable: true, Message: "transfer deadline exceeded", Err: err}
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		code := "NETWORK_ERROR"
		if netErr.Timeout() {
			code = "TIMEOUT"
		}
		return &transferFailure{Code: code, Retryable: true, Message: fmt.Sprintf("%s network error", side), Err: err}
	}

	response := minio.ToErrorResponse(err)
	if response.Code != "" || response.StatusCode != 0 {
		switch response.Code {
		case "NoSuchKey", "NoSuchObject", "NoSuchBucket", "NotFound":
			return &transferFailure{Code: "SOURCE_NOT_FOUND", Retryable: false, Message: response.Message, Err: err}
		case "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "AllAccessDisabled":
			if side == "source" {
				return &transferFailure{Code: "SOURCE_ACCESS_DENIED", Retryable: false, Message: response.Message, Err: err}
			}
			return &transferFailure{Code: "DESTINATION_ACCESS_DENIED", Retryable: false, Message: response.Message, Err: err}
		}
		if response.StatusCode >= 500 {
			return &transferFailure{Code: "NETWORK_ERROR", Retryable: true, Message: response.Message, Err: err}
		}
		if response.StatusCode == http.StatusRequestTimeout {
			return &transferFailure{Code: "TIMEOUT", Retryable: true, Message: response.Message, Err: err}
		}
		if side == "source" {
			return &transferFailure{Code: "DOWNLOAD_ERROR", Retryable: true, Message: response.Message, Err: err}
		}
		return &transferFailure{Code: "UPLOAD_ERROR", Retryable: true, Message: response.Message, Err: err}
	}

	if side == "source" {
		return &transferFailure{Code: "DOWNLOAD_ERROR", Retryable: true, Message: "source transfer failed", Err: err}
	}
	return &transferFailure{Code: "UPLOAD_ERROR", Retryable: true, Message: "destination transfer failed", Err: err}
}

func completionFromMetrics(metrics transferMetrics, failure *transferFailure) completionResult {
	result := completionResult{
		BytesTransferred:   metrics.BytesTransferred,
		DownloadDurationMs: metrics.DownloadDurationMs,
		UploadDurationMs:   metrics.UploadDurationMs,
		TotalDurationMs:    metrics.TotalDurationMs,
		AvgDownloadBps:     roundFloat(metrics.AvgDownloadBps),
		AvgUploadBps:       roundFloat(metrics.AvgUploadBps),
		PctTimeDownloading: roundFloat(metrics.PctDownloading),
		PctTimeUploading:   roundFloat(metrics.PctUploading),
	}
	if failure == nil {
		result.Status = statusSucceeded
		result.Retryable = false
		return result
	}
	result.Status = statusFailed
	result.Retryable = failure.Retryable
	result.ErrorCode = failure.Code
	result.ErrorMessage = failure.Message
	if failure.Err != nil {
		result.ErrorMessage = failure.Error()
	}
	return result
}

func roundFloat(v float64) float64 {
	return math.Round(v*100) / 100
}
