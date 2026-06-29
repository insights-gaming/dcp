package main

import (
	"fmt"
	"net/url"
	"strings"
)

type hostRewriteRule struct {
	From string
	To   string
}

func parseHostRewriteRule(value string) (hostRewriteRule, error) {
	parts := strings.SplitN(value, "=", 2)
	if len(parts) != 2 {
		return hostRewriteRule{}, fmt.Errorf("invalid rewrite %q: expected from=to", value)
	}
	from := strings.TrimSpace(parts[0])
	to := strings.TrimSpace(parts[1])
	if from == "" || to == "" {
		return hostRewriteRule{}, fmt.Errorf("invalid rewrite %q: both from and to must be non-empty", value)
	}
	return hostRewriteRule{From: strings.ToLower(from), To: strings.ToLower(to)}, nil
}

func applyEndpointRewrites(spec locationSpec, rules []hostRewriteRule) (locationSpec, error) {
	if len(rules) == 0 {
		return spec, nil
	}
	parsed, err := url.Parse(spec.Endpoint)
	if err != nil {
		return locationSpec{}, err
	}
	hostname := strings.ToLower(parsed.Hostname())
	if hostname == "" {
		return locationSpec{}, fmt.Errorf("endpoint %q is missing host", spec.Endpoint)
	}

	for _, rule := range rules {
		if hostname != rule.From {
			continue
		}
		port := parsed.Port()
		parsed.Host = rule.To
		if port != "" {
			parsed.Host = parsed.Host + ":" + port
		}
		spec.Endpoint = parsed.String()
		return spec, nil
	}
	return spec, nil
}
