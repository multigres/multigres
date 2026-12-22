#!/usr/bin/env bash
# Copyright 2025 Supabase, Inc.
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

# Shared setup script for GitHub Actions test environments.
# Sets up PostgreSQL, etcd, and other dependencies needed for integration tests.

set -euo pipefail

echo "==========================================="
echo "Setting up test environment"
echo "==========================================="

# POSTGRES_VERSION, POSTGRES_APT_VERSION: the pinned PostgreSQL minor.
# shellcheck source=tools/postgres_version.sh
source tools/postgres_version.sh

# Install PostgreSQL and pgBackRest from PGDG.
# Ubuntu 24.04's default `postgresql` metapackage is PG 16, but multigres
# requires PG 17.x — `multigres cluster start` rejects other majors.
#
# The PostgreSQL minor is pinned so a PGDG upload can't change what the tests
# run against. PGDG's main repository only serves the newest minor, so add
# apt-archive.postgresql.org, which keeps every version and is signed with the
# same key. Its low pin priority means only the packages we ask for by exact
# version come from it.
echo "Installing PostgreSQL ${POSTGRES_VERSION} and pgBackRest from PGDG..."
sudo apt-get update
sudo apt-get install -y postgresql-common
sudo /usr/share/postgresql-common/pgdg/apt.postgresql.org.sh -y
CODENAME="$(. /etc/os-release && echo "$VERSION_CODENAME")"
echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt-archive.postgresql.org/pub/repos/apt ${CODENAME}-pgdg-archive main" |
  sudo tee /etc/apt/sources.list.d/pgdg-archive.list >/dev/null
sudo tee /etc/apt/preferences.d/pgdg-archive >/dev/null <<'EOF'
Package: *
Pin: origin apt-archive.postgresql.org
Pin-Priority: 100
EOF
sudo apt-get update
# postgresql-17 provides postgresql-contrib-17. --allow-downgrades covers a
# runner image that already has a newer postgresql-17 installed.
sudo apt-get install -y --allow-downgrades \
  "postgresql-17=${POSTGRES_APT_VERSION}" \
  "postgresql-client-17=${POSTGRES_APT_VERSION}" \
  pgbackrest
# Keep later apt steps in the job from upgrading the server or client.
sudo apt-mark hold postgresql-17 postgresql-client-17
pgbackrest version

# Set up postgres user password for tests
echo "Configuring PostgreSQL authentication..."
sudo -u postgres psql -c "ALTER USER postgres PASSWORD 'postgres';" || true

# Add PostgreSQL 17 binaries to PATH for subsequent commands
POSTGRES_BIN="/usr/lib/postgresql/17/bin"
export PATH="$POSTGRES_BIN:$PATH"
echo "$POSTGRES_BIN" >>"$GITHUB_PATH"

# Verify PostgreSQL installation
echo "Verifying PostgreSQL installation..."
postgres --version
initdb --version
pg_ctl --version
pg_isready --version
psql --version

# Fail the job if any binary the tests use is not the pinned minor, for
# example because another package or PATH entry shadows it.
for bin in postgres initdb pg_ctl psql pg_dump; do
  got="$("$bin" --version)"
  # Output looks like "postgres (PostgreSQL) 17.12 (Ubuntu 17.12-1.pgdg24.04+1)".
  if [[ ! "$got" =~ ^[a-z_]+\ \(PostgreSQL\)\ ${POSTGRES_VERSION//./\\.}([^0-9.]|$) ]]; then
    echo "ERROR: expected $bin from PostgreSQL ${POSTGRES_VERSION}, got: $got" >&2
    exit 1
  fi
done
echo "PostgreSQL ${POSTGRES_VERSION} verified"

# Install etcd binary
echo "Installing etcd..."
tools/download_tool.sh etcd v3.6.4 linux-amd64 etcd.tar.gz
echo "Extracting etcd binary..."
tar xzf etcd.tar.gz
sudo cp etcd-v3.6.4-linux-amd64/etcd /usr/local/bin/
rm -rf etcd-v3.6.4-linux-amd64 etcd.tar.gz
echo "✅ etcd binary installed successfully"
etcd --version

# Set environment variables for tests
echo "PGCONNECT_TIMEOUT=5" >>"$GITHUB_ENV"

echo "==========================================="
echo "Test environment setup complete"
echo "==========================================="
