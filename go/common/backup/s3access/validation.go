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

// Package s3access checks access to S3 backup repositories.
package s3access

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/multigres/multigres/go/common/backup/s3endpoint"
	s3tools "github.com/multigres/multigres/go/tools/s3"
)

// ValidationConfig contains the configuration for S3 validation
type ValidationConfig struct {
	Bucket        string
	Region        string
	Endpoint      string // Optional: for S3-compatible storage (e.g., s3mock)
	KeyPrefix     string // Optional: prefix for test object
	AccessKey     string
	SecretKey     string
	SessionToken  string // Optional: for temporary credentials (AWS STS)
	CAFile        string
	SkipTLSVerify bool
}

// ValidateEndpoint accepts an empty endpoint for AWS, or a bare host[:port] or HTTPS URL.
func ValidateEndpoint(endpoint string) error {
	_, err := endpointHost(endpoint)
	return err
}

func endpointHost(endpoint string) (string, error) {
	if endpoint == "" {
		return "", nil
	}
	return s3endpoint.Host(endpoint)
}

// ValidateAccess tests S3 bucket access by writing and deleting a test object
func ValidateAccess(ctx context.Context, cfg ValidationConfig) error {
	if cfg.Bucket == "" {
		return errors.New("bucket is required")
	}
	if err := s3tools.ValidateBucketName(cfg.Bucket); err != nil {
		return fmt.Errorf("invalid bucket name: %w", err)
	}
	if cfg.Region == "" {
		return errors.New("region is required")
	}
	if cfg.AccessKey == "" {
		return errors.New("access key is required")
	}
	if cfg.SecretKey == "" {
		return errors.New("secret key is required")
	}

	// Create AWS config with explicit credentials
	awsCfg := aws.Config{
		Region: cfg.Region,
		Credentials: credentials.NewStaticCredentialsProvider(
			cfg.AccessKey,
			cfg.SecretKey,
			cfg.SessionToken, // session token for temporary credentials (AWS STS)
		),
	}

	host, err := endpointHost(cfg.Endpoint)
	if err != nil {
		return err
	}
	if cfg.CAFile != "" && cfg.SkipTLSVerify {
		return errors.New("a CA file and skipping TLS verification cannot be combined")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: cfg.SkipTLSVerify} //nolint:gosec // explicit CLI option
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return fmt.Errorf("read CA file: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return errors.New("S3 CA file contains no PEM certificate")
		}
		transport.TLSClientConfig.RootCAs = roots
	}
	awsCfg.HTTPClient = &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	if host != "" {
		endpoint := url.URL{Scheme: "https", Host: host}
		awsCfg.BaseEndpoint = aws.String(endpoint.String())
	}

	// Create S3 client
	// When using custom endpoints (s3mock, etc.), use path-style addressing
	// This is required for S3-compatible storage that doesn't support virtual-hosted-style
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if host != "" {
			o.UsePathStyle = true
		}
	})

	// 1. HeadBucket - verify bucket exists and we have access
	_, err = client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(cfg.Bucket),
	})
	if err != nil {
		return fmt.Errorf("bucket '%s' not accessible: %w", cfg.Bucket, err)
	}

	// 2. PutObject - write test file to verify write permissions
	testKey := fmt.Sprintf(".multigres-cluster-init-%d", time.Now().Unix())
	if cfg.KeyPrefix != "" {
		testKey = strings.TrimSuffix(cfg.KeyPrefix, "/") + "/" + testKey
	}

	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(cfg.Bucket),
		Key:    aws.String(testKey),
		Body:   strings.NewReader("multigres cluster init test"),
	})
	if err != nil {
		return fmt.Errorf("failed to write test object to bucket '%s': %w", cfg.Bucket, err)
	}

	// 3. DeleteObject - clean up test file
	_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(cfg.Bucket),
		Key:    aws.String(testKey),
	})
	if err != nil {
		// Don't fail if delete fails - write succeeded which is what matters
		return fmt.Errorf("test object written successfully but failed to clean up (bucket: %s, key: %s): %w", cfg.Bucket, testKey, err)
	}

	return nil
}
