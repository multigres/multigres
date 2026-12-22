#!/bin/bash
# Copyright 2026 Supabase, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# postgres_version.sh - the PostgreSQL version the tests and images run on.

# The variables are read by the scripts that source this file.
# shellcheck disable=SC2034
#
# Source this file; it only sets variables. It is the single source of truth
# for the PostgreSQL minor version used by:
#   - .github/scripts/setup-test-environment.sh (apt packages for CI jobs)
#   - Dockerfile.cluster, docker-compose.yml, Dockerfile.pgctld (base image)
#   - go/test/endtoend/pgbuilder (PostgresVersion, the git tag built from source)
# Dockerfiles and Go constants cannot read this file, so
# go/test/endtoend/pgbuilder/version_test.go fails when any of them drift from it.
#
# To move to a new minor version, update every value below together, then
# update the copies that the version test names.

# PostgreSQL major.minor version.
POSTGRES_VERSION="17.12"

# PGDG apt version of postgresql-17 and postgresql-client-17 for Ubuntu 24.04
# (noble). The main PGDG repository only serves the newest minor, so CI also
# reads apt-archive.postgresql.org, which keeps every published version.
POSTGRES_APT_VERSION="17.12-1.pgdg24.04+1"

# Official postgres Docker image, pinned by its multi-arch index digest.
POSTGRES_IMAGE="postgres:17.12@sha256:2c8b5bd9fc09bfde001dd6a6f7cd19294a20be098d555b64c945a1de8a233a49"
