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

# The pinned PostgreSQL minor of each major.
# shellcheck source=tools/postgres_version.sh
source tools/postgres_version.sh

# POSTGRES_MAJOR selects the major to install, and defaults to
# POSTGRES_DEFAULT_MAJOR. The integration test matrix also runs newer majors,
# without blocking merges, to find what breaks there.
POSTGRES_MAJOR="${POSTGRES_MAJOR:-$POSTGRES_DEFAULT_MAJOR}"
if [[ ! "$POSTGRES_MAJOR" =~ ^[0-9]+$ ]]; then
  echo "ERROR: POSTGRES_MAJOR must be a number, got '${POSTGRES_MAJOR}'" >&2
  exit 1
fi
version_var="POSTGRES_${POSTGRES_MAJOR}_VERSION"
apt_version_var="POSTGRES_${POSTGRES_MAJOR}_APT_VERSION"
PG_PIN_VERSION="${!version_var:-}"
PG_PIN_APT_VERSION="${!apt_version_var:-}"
if [[ -z "$PG_PIN_VERSION" || -z "$PG_PIN_APT_VERSION" ]]; then
  echo "ERROR: tools/postgres_version.sh has no pins for PostgreSQL ${POSTGRES_MAJOR}" >&2
  exit 1
fi

# Install PostgreSQL and pgBackRest from PGDG.
# Ubuntu 24.04's default `postgresql` metapackage is PG 16, so the major comes
# from PGDG. `multigres cluster start` rejects majors other than 17, unless
# MULTIGRES_TEST_POSTGRES_VERSION (set below) names another.
#
# The PostgreSQL minor is pinned so a PGDG upload can't change what the tests
# run against. PGDG's main repository only serves the newest minor, so add
# apt-archive.postgresql.org, which keeps every version and is signed with the
# same key. Its low pin priority means only the packages we ask for by exact
# version come from it.
echo "Installing PostgreSQL ${PG_PIN_VERSION} and pgBackRest from PGDG..."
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
# postgresql-N provides postgresql-contrib-N. --allow-downgrades covers a
# runner image that already has a newer postgresql-N installed.
sudo apt-get install -y --allow-downgrades \
  "postgresql-${POSTGRES_MAJOR}=${PG_PIN_APT_VERSION}" \
  "postgresql-client-${POSTGRES_MAJOR}=${PG_PIN_APT_VERSION}" \
  pgbackrest
# Keep later apt steps in the job from upgrading the server or client.
sudo apt-mark hold "postgresql-${POSTGRES_MAJOR}" "postgresql-client-${POSTGRES_MAJOR}"
pgbackrest version

# Set up postgres user password for tests
echo "Configuring PostgreSQL authentication..."
sudo -u postgres psql -c "ALTER USER postgres PASSWORD 'postgres';" || true

# Add the PostgreSQL binaries to PATH for subsequent commands
POSTGRES_BIN="/usr/lib/postgresql/${POSTGRES_MAJOR}/bin"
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
  if [[ ! "$got" =~ ^[a-z_]+\ \(PostgreSQL\)\ ${PG_PIN_VERSION//./\\.}([^0-9.]|$) ]]; then
    echo "ERROR: expected $bin from PostgreSQL ${PG_PIN_VERSION}, got: $got" >&2
    exit 1
  fi
done
echo "PostgreSQL ${PG_PIN_VERSION} verified"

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
# The version the local provisioner accepts and the source-built suites build.
echo "MULTIGRES_TEST_POSTGRES_VERSION=${PG_PIN_VERSION}" >>"$GITHUB_ENV"

echo "==========================================="
echo "Test environment setup complete"
echo "==========================================="
