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

# postgres_version.sh - the PostgreSQL versions the tests and images run on.

# The variables are read by the scripts that source this file.
# shellcheck disable=SC2034
#
# Source this file; it only sets variables. It is the single source of truth
# for the pinned PostgreSQL minor of each major, used by:
#   - .github/scripts/setup-test-environment.sh (apt packages for CI jobs)
#   - Dockerfile.cluster, docker-compose.yml, Dockerfile.pgctld (base image)
#   - go/test/endtoend/pgbuilder (DefaultPostgresVersion, built from source)
# Dockerfiles and Go constants cannot read this file, so
# go/test/endtoend/pgbuilder/version_test.go fails when any of them drift from it.
#
# Each major N has POSTGRES_N_VERSION (major.minor) and POSTGRES_N_APT_VERSION,
# the PGDG apt version of postgresql-N and postgresql-client-N for Ubuntu 24.04
# (noble). The main PGDG repository only serves the newest minor, so CI also
# reads apt-archive.postgresql.org, which keeps every published version.
# POSTGRES_N_IMAGE, when a major has one, is the official postgres Docker image
# of that minor, pinned by its multi-arch index digest.
#
# To move a major to a new minor, update its values together, then update the
# copies that the version test names.

# The major that CI, the images and the source builds use unless told
# otherwise. Its pins must include POSTGRES_N_IMAGE.
POSTGRES_DEFAULT_MAJOR="17"

# PostgreSQL 17.
POSTGRES_17_VERSION="17.12"
POSTGRES_17_APT_VERSION="17.12-1.pgdg24.04+1"
# Official postgres Docker image, pinned by its multi-arch index digest.
POSTGRES_17_IMAGE="postgres:17.12@sha256:2c8b5bd9fc09bfde001dd6a6f7cd19294a20be098d555b64c945a1de8a233a49"

# PostgreSQL 18, for the non-blocking PG18 jobs of the integration tests, the
# source-built suites and the compose smoke test. setup-test-environment.sh and
# docker-compose-ci.yml read these when POSTGRES_MAJOR=18, and pass the version
# on as MULTIGRES_TEST_POSTGRES_VERSION. Nothing uses it by default.
POSTGRES_18_VERSION="18.7"
POSTGRES_18_APT_VERSION="18.7-1.pgdg24.04+5"
POSTGRES_18_IMAGE="postgres:18.7@sha256:5bf055c7e002b432aea71501b03b09c53097f68e4456a87529efb48637fae579"
