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

package s3endpoint

import (
	"strings"
	"testing"
)

func TestHost(t *testing.T) {
	for _, tc := range []struct {
		name, endpoint, want string
	}{
		{"HTTPS URL", "https://s3.example", "s3.example"},
		{"HTTPS URL with port and slash", "https://s3.example:9000/", "s3.example:9000"},
		{"uppercase HTTPS scheme", "HTTPS://S3.example/", "S3.example"},
		{"bare hostname", "s3.example", "s3.example"},
		{"bare hostname with port", "s3.example:9000", "s3.example:9000"},
		{"bare IPv4", "127.0.0.1:1", "127.0.0.1:1"},
		{"bare IPv6", "[::1]", "[::1]"},
		{"bare IPv6 with port", "[::1]:9000", "[::1]:9000"},
		{"HTTPS IPv6 with port", "https://[::1]:65535/", "[::1]:65535"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, err := Host(tc.endpoint)
			if err != nil || host != tc.want {
				t.Fatalf("Host(%q) = %q, %v; want %q, nil", tc.endpoint, host, err, tc.want)
			}
		})
	}

	for _, tc := range []struct{ name, endpoint string }{
		{"empty", ""},
		{"empty HTTPS host", "https:///"},
		{"empty bare host with port", ":9000"},
		{"port zero", "https://s3.example:0"},
		{"port too large", "s3.example:65536"},
		{"empty port", "s3.example:"},
		{"nonnumeric port", "s3.example:secret"},
		{"HTTP", "http://s3.example"},
		{"other scheme", "ftp://s3.example"},
		{"scheme-relative", "//s3.example"},
		{"HTTPS path", "https://s3.example/secret"},
		{"encoded slash", "https://s3.example/%2f"},
		{"bare path", "s3.example/secret"},
		{"bare trailing slash", "s3.example/"},
		{"query", "s3.example?secret"},
		{"empty query", "https://s3.example?"},
		{"fragment", "https://s3.example#secret"},
		{"empty fragment", "s3.example#"},
		{"HTTPS userinfo", "https://user:secret@s3.example"},
		{"bare userinfo", "user:secret@s3.example"},
		{"leading space", " s3.example"},
		{"unicode space", "https://s3\u00a0example"},
		{"control character", "s3.example\nsecret"},
		{"unbracketed IPv6", "::1"},
		{"unterminated IPv6", "[::1"},
		{"malformed IPv6", "[::bad::1]:9000"},
		{"bracketed hostname", "[s3.example]:9000"},
		{"empty DNS label", "s3..example"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, err := Host(tc.endpoint)
			if err == nil || host != "" {
				t.Fatalf("Host(%q) = %q, %v; want an empty host and an error", tc.endpoint, host, err)
			}
			if strings.Contains(err.Error(), "secret") || (tc.endpoint != "" && strings.Contains(err.Error(), tc.endpoint)) {
				t.Errorf("error exposes endpoint input: %v", err)
			}
		})
	}
}
