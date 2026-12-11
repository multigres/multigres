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
#   - .github/workflows/test-postgrest.yml (PostGIS package)
#   - Dockerfile.cluster, docker-compose.yml, Dockerfile.pgctld (base image)
#   - go/test/endtoend/pgbuilder (PostgresVersion, the git tag built from source)
# Dockerfiles and Go constants cannot read this file, so
# go/test/endtoend/pgbuilder/version_test.go fails when any of them drift from it.
#
# To move to a new minor version, update every value below together, then
# update the copies that the version test names.

# PostgreSQL major.minor version.
POSTGRES_VERSION="17.6"

# PGDG apt version of postgresql-17 and postgresql-client-17 for Ubuntu 24.04
# (noble). The main PGDG repository only serves the newest minor, so CI also
# reads apt-archive.postgresql.org, which keeps every published version.
POSTGRES_APT_VERSION="17.6-2.pgdg24.04+1"

# PostgreSQL 17.12 changed the server ABI: extensions built against it fail to
# load on older minors (for example "undefined symbol: heap_datum_check"), and
# PGDG's rebuilds since then depend on postgresql-17 (>> 17.12). Extension
# versions below must be builds made before 17.12.

# PGDG apt version of postgresql-17-postgis-3 and its -scripts package for
# Ubuntu 24.04 (noble), used by the PostgREST job.
POSTGIS_APT_VERSION="3.7.0+dfsg-1.pgdg24.04+1"

# PGDG apt version of postgresql-17-pgvector for Debian 13 (trixie), the base
# of POSTGRES_IMAGE. Dockerfile.cluster installs it.
PGVECTOR_IMAGE_APT_VERSION="0.8.7-1.pgdg13+1"

# Official postgres Docker image, pinned by its multi-arch index digest.
POSTGRES_IMAGE="postgres:17.6@sha256:00bc86618629af00d2937fdc5a5d63db3ff8450acf52f0636ec813c7f4902929"
