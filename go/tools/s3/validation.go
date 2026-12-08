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

package s3

import (
	"errors"
	"regexp"
)

// ValidateBucketName validates S3 bucket naming rules
//
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html
func ValidateBucketName(bucket string) error {
	if len(bucket) < 3 || len(bucket) > 63 {
		return errors.New("bucket name must be between 3 and 63 characters")
	}
	// Basic validation - lowercase, numbers, hyphens, dots
	matched, _ := regexp.MatchString("^[a-z0-9][a-z0-9.-]*[a-z0-9]$", bucket)
	if !matched {
		return errors.New("bucket name must contain only lowercase letters, numbers, hyphens, and dots")
	}
	return nil
}
