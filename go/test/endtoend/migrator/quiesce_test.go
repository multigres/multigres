// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migrator

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/pgprotocol/client"
	clustermetadatapb "github.com/multigres/multigres/go/pb/clustermetadata"
	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
	"github.com/multigres/multigres/go/tools/executil"
)

// TestActivateHardQuiesceCutsOffSourceWriter proves the hardened source quiesce at
// the ACTIVATE cutover: an application role writing continuously to the source is
// cut off at the switch (its live backend terminated and CONNECT revoked, so it
// cannot reconnect and write once the source becomes a subscriber), and the source
// and target end byte-identical — no stray subscriber-side write diverges. It is
// the real-Postgres complement to the coordinator orchestration unit tests, which
// assert the call sequencing but cannot exercise the actual PostgreSQL fence.
func TestActivateHardQuiesceCutsOffSourceWriter(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator quiesce e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(
		t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)

	// An application role — separate from the migrator's superuser DSN — that writes
	// to the source and is the one fenced by the quiesce. It must exist before create
	// (create validates the quiesce roles), and it gets CONNECT only via PUBLIC, so
	// the barrier's REVOKE ... FROM PUBLIC + FROM <role> fully fences it.
	const appRole, appPass = "appwriter", "apppass"
	admin := dialSource(t, ctx, srcPort)
	for _, stmt := range []string{
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", appRole, appPass),
		"GRANT INSERT, SELECT ON public.orders TO " + appRole,
		"GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO " + appRole,
	} {
		_, err := admin.Query(ctx, stmt)
		require.NoError(t, err, "prepare app role: %s", stmt)
	}
	admin.Close()

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()

	createResp, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:         &clustermetadatapb.ShardRef{Database: targetDB},
			ConnectionName: createTestConnection(t, ctx, mt, sourceDSN(srcPort)),
			Objects:        objs("public.orders"),
		},
		QuiesceRoles: []string{appRole},
	})
	require.NoError(t, err)
	id := createResp.GetMigration().GetId()
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_IMPORT})
	require.NoError(t, err)

	// A continuous writer as the app role, hammering the source across the cutover.
	w := &sourceWriter{port: srcPort, user: appRole, pass: appPass}
	w.start(ctx)
	defer w.stop()
	var cutoverReturnedAt time.Time
	defer func() {
		if t.Failed() {
			dumpQuiesceDiagnostics(t, srcPort, primary, targetDB, w, cutoverReturnedAt)
		}
	}()

	// The writer must actually be committing before we proceed, so the cut-off later
	// is meaningful.
	require.Eventually(t, func() bool { return w.stats().ok >= 5 }, 30*time.Second, 200*time.Millisecond,
		"writer must be inserting on the source before activation")

	require.Eventually(t, func() bool {
		resp, err := mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: idRef(id)})
		return err == nil && resp.GetStatus().GetCaughtUp()
	}, 60*time.Second, 500*time.Millisecond, "IMPORT must catch up")

	// Activate — the hard quiesce fences appRole (REVOKE CONNECT) and terminates its
	// live backend before capturing the barrier LSN.
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{Ref: idRef(id), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT})
	require.NoError(t, err)

	// Once the switch has returned, the source is a subscriber and the app role is
	// fenced: no further write may succeed. Snapshot successes, let the writer keep
	// trying, then assert it made no progress and observed the cut-off.
	cutoverReturnedAt = time.Now()
	okAtCutover := w.stats().ok
	time.Sleep(3 * time.Second)
	after := w.stats()
	require.Equal(t, okAtCutover, after.ok, "no source write may succeed after the cutover (writer must be cut off)")
	require.NotEmpty(t, after.lastErr, "the writer must observe its writes failing after the cutover")
	require.True(t, isFenceError(after.lastErr),
		"the cut-off must be a fence (terminated / CONNECT revoked / read-only); got %q", after.lastErr)
	w.stop()

	// No divergence: source and target must be byte-identical — same row count and
	// the same order-independent content checksum (sum of per-row hashtextextended).
	tc := targetConn(t, ctx, primary, targetDB)
	defer tc.Close()
	sc := dialSource(t, ctx, srcPort) // superuser DSN: unaffected by the app-role fence
	defer sc.Close()
	require.Eventually(t, func() bool {
		sSig, sOK := contentSig(ctx, sc, "public.orders")
		tSig, tOK := contentSig(ctx, tc, "public.orders")
		sCount, cOK := countRows(t, ctx, sc, "public.orders")
		t.Logf("source sig=%q target sig=%q count=%d", sSig, tSig, sCount)
		return sOK && tOK && cOK && sCount > 3 && sSig == tSig
	}, 30*time.Second, 500*time.Millisecond,
		"source and target must end byte-identical (no divergence from a stray subscriber-side write)")

	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(id), Force: true})
	require.NoError(t, err)
}

// TestCreateMigration_RejectsSuperuserQuiesceRole is the regression test for the
// finding this guards against: a superuser bypasses both REVOKE CONNECT and
// CONNECTION LIMIT entirely, so naming one in quiesce_roles would silently fail to
// fence it at the ACTIVATE cutover — reconnecting writes could diverge source and
// target after activation. checkQuiesceRoles must reject it at create time instead.
func TestCreateMigration_RejectsSuperuserQuiesceRole(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(
		t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)

	const superRole = "otheradmin"
	admin := dialSource(t, ctx, srcPort)
	_, err := admin.Query(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN SUPERUSER PASSWORD 'x'", superRole))
	require.NoError(t, err, "prepare superuser role")
	admin.Close()

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()

	_, err = mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:         &clustermetadatapb.ShardRef{Database: targetDB},
			ConnectionName: createTestConnection(t, ctx, mt, sourceDSN(srcPort)),
			Objects:        objs("public.orders"),
		},
		QuiesceRoles: []string{superRole},
	})
	require.ErrorContains(t, err, "superuser",
		"a superuser quiesce role cannot be fenced by REVOKE CONNECT/CONNECTION LIMIT and must be rejected at create time")
}

// TestCreateMigration_RejectsMissingQuiesceRole covers checkQuiesceRoles'
// existence check: a quiesce role that does not exist on the source must be
// rejected at create time, not discovered mid-cutover when RevokeConnect
// would otherwise fail against a bad role name.
func TestCreateMigration_RejectsMissingQuiesceRole(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(
		t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()

	_, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:         &clustermetadatapb.ShardRef{Database: targetDB},
			ConnectionName: createTestConnection(t, ctx, mt, sourceDSN(srcPort)),
			Objects:        objs("public.orders"),
		},
		QuiesceRoles: []string{"no-such-role"},
	})
	require.ErrorContains(t, err, "do not exist",
		"a quiesce role that does not exist on the source must be rejected at create time")
}

// TestCreateMigration_RejectsOwnRoleAsQuiesceRole covers checkQuiesceRoles'
// self-lockout guard: naming the DSN's own role as a quiesce role must be
// rejected at create time, since revoking its CONNECT would lock the
// migrator itself out if that role is not a superuser.
func TestCreateMigration_RejectsOwnRoleAsQuiesceRole(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(
		t,
		shardsetup.WithMultipoolerCount(2),
		shardsetup.WithMultipoolerExtraArgs("--enable-slot-based-replication=true"),
	)
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()

	// sourceDSN connects as "postgres" (see sourceDSN), so naming it as a
	// quiesce role must be rejected as the DSN's own role.
	_, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Target:         &clustermetadatapb.ShardRef{Database: targetDB},
			ConnectionName: createTestConnection(t, ctx, mt, sourceDSN(srcPort)),
			Objects:        objs("public.orders"),
		},
		QuiesceRoles: []string{"postgres"},
	})
	require.ErrorContains(t, err, "own role",
		"the DSN's own role cannot be a quiesce role; revoking its CONNECT would lock out the migrator")
}

// sourceWriter is a background client that inserts into public.orders on the source
// as a given role, reconnecting on failure, until stopped. It records how many
// inserts committed and the most recent error, so a test can prove the writer was
// cut off at the cutover.
type sourceWriter struct {
	port       int
	user, pass string

	mu      sync.Mutex
	ok      int
	lastErr string
	commits []writerCommit

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// writerCommit is one acknowledged insert. insertLSN is the source's WAL insert
// position read before the commit (inside the INSERT statement) and afterLSN the
// one read right after the acknowledgement, so the commit record lies between
// them. They are compared with the barrier LSN the migrator logs.
type writerCommit struct {
	id        string
	ackedAt   time.Time
	insertLSN string
	afterLSN  string
}

type writerStats struct {
	ok      int
	lastErr string
}

func (w *sourceWriter) stats() writerStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return writerStats{ok: w.ok, lastErr: w.lastErr}
}

func (w *sourceWriter) recordOK(c writerCommit) {
	w.mu.Lock()
	w.ok++
	w.commits = append(w.commits, c)
	w.mu.Unlock()
}

func (w *sourceWriter) commitLog() []writerCommit {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]writerCommit(nil), w.commits...)
}

func (w *sourceWriter) recordErr(err error) {
	w.mu.Lock()
	w.lastErr = err.Error()
	w.mu.Unlock()
}

func (w *sourceWriter) start(ctx context.Context) {
	w.stopCh = make(chan struct{})
	w.doneCh = make(chan struct{})
	go func() {
		defer close(w.doneCh)
		for {
			select {
			case <-w.stopCh:
				return
			default:
			}
			conn, err := client.Connect(ctx, ctx, &client.Config{
				Host:        "127.0.0.1",
				Port:        w.port,
				User:        w.user,
				Password:    w.pass,
				Database:    "postgres",
				SSLMode:     client.SSLModeDisable,
				DialTimeout: 2 * time.Second,
			})
			if err != nil {
				w.recordErr(err)
				if !sleepOrStop(w.stopCh, 100*time.Millisecond) {
					return
				}
				continue
			}
			for {
				select {
				case <-w.stopCh:
					conn.Close()
					return
				default:
				}
				res, err := conn.Query(ctx, "INSERT INTO public.orders (v) VALUES ('w') RETURNING id, pg_current_wal_insert_lsn()::text")
				if err != nil {
					w.recordErr(err)
					break // drop the connection and try to reconnect
				}
				c := writerCommit{ackedAt: time.Now()}
				if len(res) > 0 && len(res[0].Rows) > 0 && len(res[0].Rows[0].Values) == 2 {
					c.id = string(res[0].Rows[0].Values[0])
					c.insertLSN = string(res[0].Rows[0].Values[1])
				}
				if after, err := conn.Query(ctx, "SELECT pg_current_wal_insert_lsn()::text"); err == nil && len(after) > 0 && len(after[0].Rows) > 0 {
					c.afterLSN = string(after[0].Rows[0].Values[0])
				}
				w.recordOK(c)
				if !sleepOrStop(w.stopCh, 50*time.Millisecond) {
					conn.Close()
					return
				}
			}
			conn.Close()
		}
	}()
}

func (w *sourceWriter) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.doneCh
}

// sleepOrStop waits for d or until stop is closed; it returns false if stopped.
func sleepOrStop(stop <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-stop:
		return false
	case <-t.C:
		return true
	}
}

// isFenceError reports whether an error message indicates the source rejected or
// severed the writer at the quiesce: a terminated backend, a lost connection, a
// revoked CONNECT privilege, or a read-only transaction.
func isFenceError(msg string) bool {
	msg = strings.ToLower(msg)
	for _, needle := range []string{
		"terminat",           // terminating connection due to administrator command
		"connect privilege",  // permission denied for database ... CONNECT privilege
		"permission denied",  // permission denied for database
		"read-only",          // cannot execute INSERT in a read-only transaction
		"connection",         // connection reset/closed/refused
		"eof",                // server hung up mid-statement
		"server closed",      // server closed the connection
		"cannot_connect_now", // 57P03
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

// contentSig returns a byte-content signature of a table: "<rowcount>:<checksum>",
// where checksum is the order-independent sum of hashtextextended over each row's
// text image. Two tables with identical rows produce identical signatures.
func contentSig(ctx context.Context, conn *client.Conn, table string) (string, bool) {
	res, err := conn.Query(ctx,
		"SELECT count(*)::text || ':' || COALESCE(sum(hashtextextended(t::text, 0))::text, '0') FROM "+table+" t")
	if err != nil || len(res) == 0 || len(res[0].Rows) == 0 {
		return "", false
	}
	sig := string(res[0].Rows[0].Values[0])
	if _, err := strconv.Atoi(strings.SplitN(sig, ":", 2)[0]); err != nil {
		return "", false
	}
	return sig, true
}

// dumpQuiesceDiagnostics logs what is needed to tell, after a divergence, whether
// the missing source rows were committed before or after the migrator's barrier
// LSN: both sides' rows, the migration journal (the ACTIVATE entry's from_lsn is
// the barrier), the source's WAL positions and WAL tail, and each acknowledged
// insert with the WAL insert position around its commit. Best effort: it only
// logs, and runs after the test has already failed.
func dumpQuiesceDiagnostics(t *testing.T, srcPort int, primary *shardsetup.MultipoolerInstance, targetDB string, w *sourceWriter, cutoverReturnedAt time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	query := func(c *client.Conn, sql string) string {
		res, err := c.Query(ctx, sql)
		if err != nil {
			return "error: " + err.Error()
		}
		if len(res) == 0 {
			return ""
		}
		var rows []string
		for _, r := range res[0].Rows {
			cols := make([]string, len(r.Values))
			for i, v := range r.Values {
				cols[i] = string(v)
			}
			rows = append(rows, strings.Join(cols, "|"))
		}
		return strings.Join(rows, "\n    ")
	}

	sc, err := client.Connect(ctx, ctx, &client.Config{Host: "127.0.0.1", Port: srcPort, User: "postgres", Password: sourcePassword, Database: "postgres", SSLMode: client.SSLModeDisable, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Logf("DIAG source dial failed: %v", err)
		return
	}
	defer sc.Close()

	t.Logf("DIAG source rows (id|v|xmin):\n    %s", query(sc, "SELECT id, v, xmin::text FROM public.orders ORDER BY id"))
	t.Logf("DIAG source WAL write|insert|flush: %s", query(sc, "SELECT pg_current_wal_lsn()::text, pg_current_wal_insert_lsn()::text, pg_current_wal_flush_lsn()::text"))
	t.Logf("DIAG source slots (name|confirmed_flush|restart):\n    %s", query(sc, "SELECT slot_name, confirmed_flush_lsn::text, restart_lsn::text FROM pg_replication_slots"))
	t.Logf("DIAG source settings (synchronous_commit|wal_writer_delay): %s", query(sc, "SELECT current_setting('synchronous_commit'), current_setting('wal_writer_delay')"))

	var lines []string
	for _, c := range w.commitLog() {
		lines = append(lines, fmt.Sprintf("id=%s acked=%s insert_lsn=%s after_lsn=%s", c.id, c.ackedAt.Format("15:04:05.000"), c.insertLSN, c.afterLSN))
	}
	t.Logf("DIAG writer commits (WAL insert position before and after each acked commit); cutover returned %s:\n    %s",
		cutoverReturnedAt.Format("15:04:05.000"), strings.Join(lines, "\n    "))

	if dd := query(sc, "SHOW data_directory"); !strings.HasPrefix(dd, "error") {
		walDir := dd + "/pg_wal"
		out, err := executil.Command(ctx, "sh", "-c",
			"pg_waldump -p '"+walDir+"' $(ls '"+walDir+"' | grep -E '^[0-9A-F]{24}$' | head -1) 2>&1 | grep -E 'INSERT|COMMIT|LOGICAL_MESSAGE|CHECKPOINT' | tail -40").CombinedOutput()
		t.Logf("DIAG source WAL tail (err=%v):\n%s", err, out)
	}

	tc, err := client.Connect(ctx, ctx, &client.Config{Host: "localhost", Port: primary.Pgctld.PgPort, User: constants.DefaultPostgresUser, Password: shardsetup.TestPostgresPassword, Database: targetDB, SSLMode: client.SSLModeDisable, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Logf("DIAG target dial failed: %v", err)
		return
	}
	defer tc.Close()
	t.Logf("DIAG target rows (id|v|xmin):\n    %s", query(tc, "SELECT id, v, xmin::text FROM public.orders ORDER BY id"))
	t.Logf("DIAG migration journal (seq|event|from_lsn|to_lsn):\n    %s", query(tc, "SELECT seq, event, from_lsn, to_lsn FROM multigres.migration_journal ORDER BY seq"))
	t.Logf("DIAG target replication origins (name|remote_lsn|local_lsn):\n    %s", query(tc, "SELECT external_id, remote_lsn::text, local_lsn::text FROM pg_replication_origin_status"))
}
