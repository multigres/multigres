# Backups

This is how Multigres backs up and restores PostgreSQL via pgBackRest: who talks to
whom, what crosses the network, how it's authenticated and encrypted, and
where the safety rails are.

## Request path: multiadmin → multipooler → pgbackrestd

`multiadmin` selects a pooler and sends it a backup request. Clients poll
multiadmin by job ID, and multiadmin asks the pooler for status. The pooler
coordinates the job and calls its local `pgbackrestd` sidecar over the Unix
control socket. The sidecar runs the pgBackRest commands; `pgctld` manages
Postgres, not pgBackRest.

```mermaid
sequenceDiagram
    actor Operator as Operator / CLI
    participant MA as multiadmin
    participant MP as multipooler (replica)
    participant BR as pgbackrestd (replica)
    participant PG as Postgres (replica)
    participant TLS as pgBackRest TLS server (primary)
    participant Repo as Backup repository

    Operator->>MA: Backup(database, shard)
    MA->>MP: Backup RPC (job_id)
    MP->>MP: acquire distributed backup lease
    MP->>BR: Run backup (Unix control socket)
    BR->>PG: read local data (pg1)
    BR->>TLS: reconcile with the primary (pg2, mutual TLS)
    BR->>Repo: write backup (S3 or filesystem)
    Operator->>MA: poll status (job_id)
    MA->>MP: get job status
```

## Backup and restore in cluster bootstrap

There's no "empty shard" state in Multigres: every pooler in a new shard
does run `initdb` and start Postgres locally, but that local instance is
never what ends up serving traffic. Only one pooler (decided by a
distributed lease, so it's safe if several start at once) is allowed to turn
its local instance into the shard's first backup. Every pooler, including
that winner, then wipes its own local data directory and restores from that
shared backup, so every replica (and eventually the primary) boots from one
common backup rather than N independently-initialized Postgres instances.

### The multipooler auto-restore loop

Each multipooler runs a monitor loop that watches whether its local Postgres
is running. If it isn't, and there's genuinely no data directory (not just
an empty folder, it checks for Postgres's own version marker file) but a
completed backup exists, the loop restores from the latest backup and starts
Postgres as a standby. If there's no data directory _and_ no backup yet, it
falls into the bootstrap race described above.

## Sidecar configuration and peer TLS

`pgbackrestd` owns the generated client and server configuration under its
state directory (`conf/pgbackrest.conf` and `conf/pgbackrest-server.conf`).
The launcher supplies the repository location and TLS material. Before managed
Postgres starts, multipooler checks that the sidecar reports the same shard
repository fingerprint as topology and configures it if needed. This startup
check uses the control socket; it does not probe S3, the stanza or the TLS listener.

The sidecar's only TCP listener serves pgBackRest peers (port 8432 in managed
deployments). The sidecar manages `pgbackrest server` and uses provisioned
cert/key/CA material for mutual TLS. For a replica backup, multipooler resolves the
current primary from topology and passes its pgBackRest host and port.
The sidecar supplies the peer data path and TLS options from its trusted
configuration. `pg1` is always the local Postgres instance. `pg2` is the
primary and is only used by a replica backup; a local primary backup has
no peer. There is no plaintext peer fallback.

## WAL archiving

Postgres runs the `pgbackrest-archive-wal` executable in `archive_command`
and `pgbackrest-restore-wal` in `restore_command` when archive recovery is
configured. The executables use the Unix WAL socket to ask `pgbackrestd`
to archive or fetch a segment. The WAL and control sockets live in separate
directories; Postgres is given only the WAL socket. Neither API listens on TCP.

The sidecar runs pgBackRest with asynchronous WAL archiving. It acknowledges
a push only after pgBackRest reports success; failed pushes return a nonzero
exit to Postgres, which keeps the WAL for retry. The push queue is not capped
with `archive-push-queue-max`: pgBackRest can drop WAL and report success if
that cap is exceeded. During a prolonged repository outage, retained WAL can
fill the primary's disk. Watch `pg_stat_archiver` and the `pg_wal/archive_status`
backlog on the primary.

The sidecar owns the spool and lock directories. First-backup bootstrap resets
the archive spool before archiving a newly initialized instance so an old
acknowledgement cannot be reused. Archive recovery prefetches into a bounded
spool; the restore executable publishes a destination only after receiving a
complete segment.

## Ongoing backups default to replicas

Ad hoc and scheduled backups both go through the same path: the `multigres`
CLI is just another client of the same `multiadmin` request path shown
above; there's no separate CLI-to-pooler shortcut.

Multigres actively avoids putting backup load on the primary: multiadmin's
pooler-selection logic prefers a replica, and even if a caller pointed a
backup request directly at the primary pooler, it would refuse the request
unless explicitly told to force it. This is a deliberate operational
choice, since backups are I/O and CPU work you generally don't want
competing with production writes. Forcing a primary-side backup is
supported (e.g. single-node shards with no replica yet, or during
bootstrap) but is the exception, not the default.

A static leader (Minigres) is the exception to the exception: it is the only
pooler of its shard, so it backs itself up without being forced, multiadmin
sends its shard's backup operations to it, and it takes no etcd backup lease.
It publishes this as `leadership_mode: LEADERSHIP_MODE_STATIC` in its topology
record. See [Minigres](minigres.md#backups).

## Encryption

Multigres relies entirely on pgBackRest's own repository encryption
(AES-256-CBC); there is no additional Multigres-side encryption layer on
top. What Multigres owns is passphrase lifecycle: cipher passphrases are
supplied via a mounted secrets file, keyed by repository "generation" (so
rotating to a new repo/cipher doesn't invalidate old backups). Because
pgBackRest fixes a repo's cipher permanently the moment it's created,
Multigres checks up front that a usable passphrase exists before that
point, and only ever records/logs a fingerprint of the passphrase, never
the passphrase itself.

In production environments, the pgBackRest repository typically resides
in an object store, such as AWS S3. These tend to provide encryption at
rest for further security.

## No in-place restores

Restore is guarded so it can only run against a data directory that is
genuinely empty or absent, not stopped-but-populated, not corrupted, just
gone. Attempting to restore over an existing data directory fails outright
rather than overwriting anything. Restore is also refused on a pooler that's
currently the primary.

Combined with there being no operator-facing restore RPC (see the
auto-restore loop above), this means restore in Multigres exists for exactly
one purpose: bringing up a new (or being-rebuilt) replica from a known-good
backup. It is intentionally **not** a disaster-recovery "restore on top of
a live primary" tool, and not a point-in-time-recovery workflow against an
existing cluster.
