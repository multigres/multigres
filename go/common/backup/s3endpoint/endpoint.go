// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package s3endpoint validates and extracts pgBackRest S3 endpoint authorities.
package s3endpoint

import (
	"errors"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

var hostLabel = regexp.MustCompile(`^[\pL\pN](?:[\pL\pN\pM-]*[\pL\pN\pM])?$`)

// Host returns the pgBackRest host[:port] for a bare authority or an
// HTTPS URL with an optional trailing slash. An empty endpoint is not valid;
// callers using the default AWS endpoint should skip this function.
func Host(endpoint string) (string, error) {
	invalidEndpoint := errors.New("S3 endpoint must be a host[:port] or HTTPS URL with no credentials, non-root path, query or fragment")
	if strings.ContainsAny(endpoint, "?#") || strings.ContainsFunc(endpoint, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return "", invalidEndpoint
	}
	if !strings.Contains(endpoint, "://") {
		if strings.Contains(endpoint, "/") {
			return "", invalidEndpoint
		}
		endpoint = "https://" + endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.User != nil || (u.Path != "" && u.EscapedPath() != "/") {
		return "", invalidEndpoint
	}

	host := u.Hostname()
	if strings.HasPrefix(u.Host, "[") {
		addr, err := netip.ParseAddr(host)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return "", invalidEndpoint
		}
	} else {
		for label := range strings.SplitSeq(strings.TrimSuffix(host, "."), ".") {
			if !hostLabel.MatchString(label) {
				return "", invalidEndpoint
			}
		}
	}
	if port := u.Port(); port != "" || strings.HasSuffix(u.Host, ":") {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return "", errors.New("invalid S3 endpoint port")
		}
	}
	return u.Host, nil
}
