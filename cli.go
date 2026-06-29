package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type coordinatorCLI struct {
	Listen       string
	Password     string
	JobDeadline  time.Duration
	MaxAttempts  int
	MetadataMode metadataMode
	StateDir     string
	AgentUser    string
	Positionals  []string
}

type agentCLI struct {
	Concurrency     int
	AgentID         string
	AgentUser       string
	EndpointRewrite []hostRewriteRule
	Positionals     []string
}

func parseCoordinatorCLI(args []string) (coordinatorCLI, error) {
	cfg := coordinatorCLI{
		Listen:       "127.0.0.1:8080",
		JobDeadline:  5 * time.Minute,
		MaxAttempts:  3,
		MetadataMode: metadataModeCommon,
		AgentUser:    "dcp",
	}

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "--") {
			cfg.Positionals = append(cfg.Positionals, arg)
			continue
		}

		if i+1 >= len(args) {
			return cfg, fmt.Errorf("missing value for %s", arg)
		}
		value := args[i+1]
		i++

		switch arg {
		case "--listen":
			cfg.Listen = value
		case "--password":
			cfg.Password = value
		case "--job-deadline":
			d, err := time.ParseDuration(value)
			if err != nil {
				return cfg, fmt.Errorf("invalid --job-deadline: %w", err)
			}
			cfg.JobDeadline = d
		case "--max-attempts":
			n, err := strconv.Atoi(value)
			if err != nil {
				return cfg, fmt.Errorf("invalid --max-attempts: %w", err)
			}
			cfg.MaxAttempts = n
		case "--metadata":
			cfg.MetadataMode = metadataMode(value)
		case "--state-dir":
			cfg.StateDir = value
		case "--agent-user":
			cfg.AgentUser = value
		default:
			return cfg, fmt.Errorf("unknown coordinator flag %s", arg)
		}
	}

	if err := cfg.MetadataMode.validate(); err != nil {
		return cfg, err
	}
	if cfg.JobDeadline <= 0 {
		return cfg, errors.New("--job-deadline must be positive")
	}
	if cfg.MaxAttempts <= 0 {
		return cfg, errors.New("--max-attempts must be positive")
	}
	if strings.TrimSpace(cfg.AgentUser) == "" {
		return cfg, errors.New("--agent-user cannot be empty")
	}
	return cfg, nil
}

func parseAgentCLI(args []string) (agentCLI, error) {
	cfg := agentCLI{Concurrency: 1, AgentUser: "dcp"}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "--") {
			cfg.Positionals = append(cfg.Positionals, arg)
			continue
		}

		if i+1 >= len(args) {
			return cfg, fmt.Errorf("missing value for %s", arg)
		}
		value := args[i+1]
		i++

		switch arg {
		case "--concurrency", "--threads":
			n, err := strconv.Atoi(value)
			if err != nil {
				return cfg, fmt.Errorf("invalid %s: %w", arg, err)
			}
			cfg.Concurrency = n
		case "--agent-id":
			cfg.AgentID = value
		case "--agent-user":
			cfg.AgentUser = value
		case "--endpoint-rewrite":
			rule, err := parseHostRewriteRule(value)
			if err != nil {
				return cfg, err
			}
			cfg.EndpointRewrite = append(cfg.EndpointRewrite, rule)
		default:
			return cfg, fmt.Errorf("unknown agent flag %s", arg)
		}
	}

	if cfg.Concurrency <= 0 {
		return cfg, errors.New("--concurrency must be positive")
	}
	if strings.TrimSpace(cfg.AgentUser) == "" {
		return cfg, errors.New("--agent-user cannot be empty")
	}
	return cfg, nil
}

func resolveRunMetadata(cli coordinatorCLI) (runMetadata, string, bool, error) {
	stateDir, metadataPath, existing, err := resolveStateDir(cli.StateDir)
	if err != nil {
		return runMetadata{}, "", false, err
	}

	if existing {
		metadata, err := readRunMetadata(metadataPath)
		if err != nil {
			return runMetadata{}, "", false, err
		}
		return metadata, stateDir, true, nil
	}

	if len(cli.Positionals) < 3 {
		return runMetadata{}, "", false, errors.New("coordinator requires <source> <destination> <key-or-list>... unless resuming from an existing --state-dir")
	}

	stdinConsumed := false
	source, err := parseLocationArg(cli.Positionals[0], &stdinConsumed)
	if err != nil {
		return runMetadata{}, "", false, fmt.Errorf("invalid source: %w", err)
	}
	destination, err := parseLocationArg(cli.Positionals[1], &stdinConsumed)
	if err != nil {
		return runMetadata{}, "", false, fmt.Errorf("invalid destination: %w", err)
	}
	keys, err := expandKeyArgs(cli.Positionals[2:], &stdinConsumed)
	if err != nil {
		return runMetadata{}, "", false, err
	}
	if len(keys) == 0 {
		return runMetadata{}, "", false, errors.New("at least one input key is required")
	}

	password := cli.Password
	if strings.TrimSpace(password) == "" {
		generated, err := generatePassword()
		if err != nil {
			return runMetadata{}, "", false, err
		}
		password = generated
	}

	metadata := runMetadata{
		Source:      source,
		Destination: destination,
		InputKeys:   keys,
		CreatedAt:   time.Now().UTC(),
		Settings: runSettings{
			JobDeadlineSeconds: int64(cli.JobDeadline / time.Second),
			MaxAttempts:        cli.MaxAttempts,
			MetadataMode:       cli.MetadataMode,
			AgentUser:          cli.AgentUser,
			Password:           password,
		},
	}
	if err := metadata.validate(); err != nil {
		return runMetadata{}, "", false, err
	}

	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return runMetadata{}, "", false, err
	}
	if err := writeRunMetadata(metadataPath, metadata); err != nil {
		return runMetadata{}, "", false, err
	}
	return metadata, stateDir, false, nil
}

func resolveStateDir(cliValue string) (stateDir string, metadataPath string, existing bool, err error) {
	if strings.TrimSpace(cliValue) == "" {
		stateDir, err = createDefaultStateDir()
		if err != nil {
			return "", "", false, err
		}
		return stateDir, filepath.Join(stateDir, metadataFileName), false, nil
	}

	stateDir = cliValue
	metadataPath = filepath.Join(stateDir, metadataFileName)
	if _, statErr := os.Stat(metadataPath); statErr == nil {
		return stateDir, metadataPath, true, nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return "", "", false, statErr
	}
	return stateDir, metadataPath, false, nil
}

func createDefaultStateDir() (string, error) {
	base := fmt.Sprintf("dcp-run-%s", time.Now().UTC().Format("20060102-150405"))
	for i := 0; i < 1000; i++ {
		candidate := base
		if i > 0 {
			candidate = fmt.Sprintf("%s-%d", base, i)
		}
		if err := os.Mkdir(candidate, 0o755); err == nil {
			return candidate, nil
		} else if errors.Is(err, os.ErrExist) {
			continue
		} else {
			return "", err
		}
	}
	return "", errors.New("unable to allocate default state dir")
}

func readRunMetadata(path string) (runMetadata, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return runMetadata{}, err
	}
	var metadata runMetadata
	if err := json.Unmarshal(data, &metadata); err != nil {
		return runMetadata{}, err
	}
	if err := metadata.validate(); err != nil {
		return runMetadata{}, err
	}
	return metadata, nil
}

func writeRunMetadata(path string, metadata runMetadata) error {
	data, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

func parseLocationArg(arg string, stdinConsumed *bool) (locationSpec, error) {
	content, err := resolveInlineOrIndirectJSON(arg, stdinConsumed)
	if err != nil {
		return locationSpec{}, err
	}
	var spec locationSpec
	if err := json.Unmarshal([]byte(content), &spec); err != nil {
		return locationSpec{}, err
	}
	if err := spec.validate(); err != nil {
		return locationSpec{}, err
	}
	return spec, nil
}

func expandKeyArgs(args []string, stdinConsumed *bool) ([]string, error) {
	var keys []string
	for _, arg := range args {
		switch {
		case strings.HasPrefix(arg, "@@"):
			keys = append(keys, arg[1:])
		case strings.HasPrefix(arg, "@"):
			content, err := resolveTextIndirection(arg, stdinConsumed)
			if err != nil {
				return nil, err
			}
			for _, line := range splitLines(content) {
				if line == "" {
					continue
				}
				keys = append(keys, line)
			}
		default:
			keys = append(keys, arg)
		}
	}
	return keys, nil
}

func resolveInlineOrIndirectJSON(arg string, stdinConsumed *bool) (string, error) {
	if strings.HasPrefix(arg, "@") {
		return resolveTextIndirection(arg, stdinConsumed)
	}
	return arg, nil
}

func resolveTextIndirection(arg string, stdinConsumed *bool) (string, error) {
	if arg == "@-" {
		if *stdinConsumed {
			return "", errors.New("@- may appear at most once")
		}
		*stdinConsumed = true
		data, err := io.ReadAll(os.Stdin)
		if err != nil {
			return "", err
		}
		return string(data), nil
	}
	if !strings.HasPrefix(arg, "@") {
		return arg, nil
	}
	data, err := os.ReadFile(strings.TrimPrefix(arg, "@"))
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func splitLines(content string) []string {
	normalized := strings.ReplaceAll(content, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	return strings.Split(normalized, "\n")
}

func generatePassword() (string, error) {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}
