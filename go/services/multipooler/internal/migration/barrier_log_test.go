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

package migration

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

func captureLogs(tc *testCoord) *bytes.Buffer {
	var buf bytes.Buffer
	tc.c.logger = slog.New(slog.NewTextHandler(&buf, nil))
	return &buf
}

func TestLogBarrierCaptured(t *testing.T) {
	m := &Migration{ID: 7}

	t.Run("records the barrier next to the WAL positions", func(t *testing.T) {
		tc := newTestCoord(t)
		buf := captureLogs(tc)
		tc.src.walPositions = &WALPositions{Write: "0/1000", Insert: "0/1200", Flush: "0/1000"}

		tc.c.logBarrierCaptured(context.Background(), m, tc.src, "0/1100", true)

		out := buf.String()
		require.Contains(t, out, "level=INFO")
		require.Contains(t, out, `msg="migration barrier captured"`)
		require.Contains(t, out, "id=7")
		require.Contains(t, out, "barrier_lsn=0/1100")
		require.Contains(t, out, "hard=true")
		require.Contains(t, out, "wal_write_lsn=0/1000")
		require.Contains(t, out, "wal_insert_lsn=0/1200")
		require.Contains(t, out, "wal_flush_lsn=0/1000")
	})

	t.Run("a failed WAL read is logged and never fails the cutover", func(t *testing.T) {
		tc := newTestCoord(t)
		buf := captureLogs(tc)
		tc.src.walPositionsErr = errors.New("connection reset")

		tc.c.logBarrierCaptured(context.Background(), m, tc.src, "0/1100", false)

		out := buf.String()
		require.Contains(t, out, "level=WARN")
		require.Contains(t, out, "WAL positions unavailable")
		require.Contains(t, out, "barrier_lsn=0/1100")
		require.Contains(t, out, "connection reset")
	})
}

func TestLogBarrierConfirmed(t *testing.T) {
	m := &Migration{ID: 7}

	t.Run("records the slot and walsender progress", func(t *testing.T) {
		tc := newTestCoord(t)
		buf := captureLogs(tc)
		tc.src.slotProgress = &SlotProgress{
			ConfirmedFlushLSN: "0/1300", RestartLSN: "0/1000",
			WalsenderFlushLSN: "0/1300", WalsenderReplay: "0/1300", Active: true,
		}

		tc.c.logBarrierConfirmed(context.Background(), m, tc.src, "0/1100")

		out := buf.String()
		require.Contains(t, out, "level=INFO")
		require.Contains(t, out, `msg="migration barrier confirmed"`)
		require.Contains(t, out, "barrier_lsn=0/1100")
		require.Contains(t, out, "confirmed_flush_lsn=0/1300")
		require.Contains(t, out, "restart_lsn=0/1000")
		require.Contains(t, out, "walsender_flush_lsn=0/1300")
		require.Contains(t, out, "walsender_replay_lsn=0/1300")
		require.Contains(t, out, "slot_active=true")
	})

	t.Run("a failed slot read is logged and never fails the cutover", func(t *testing.T) {
		tc := newTestCoord(t)
		buf := captureLogs(tc)
		tc.src.slotProgressErr = errors.New("connection reset")

		tc.c.logBarrierConfirmed(context.Background(), m, tc.src, "0/1100")

		out := buf.String()
		require.Contains(t, out, "level=WARN")
		require.Contains(t, out, "slot progress unavailable")
		require.Contains(t, out, "connection reset")
	})
}

func TestLogApplyProgressBeforeDrop(t *testing.T) {
	m := &Migration{ID: 7}

	t.Run("records the apply worker position", func(t *testing.T) {
		tc := newTestCoord(t)
		buf := captureLogs(tc)
		tc.tgt.applyProgress = &ApplyProgress{OriginRemoteLSN: "0/1100", OriginLocalLSN: "0/2000", ReceivedLSN: "0/1200", LatestEndLSN: "0/1200"}

		tc.c.logApplyProgressBeforeDrop(context.Background(), m)

		out := buf.String()
		require.Contains(t, out, "level=INFO")
		require.Contains(t, out, `msg="dropping forward subscription"`)
		require.Contains(t, out, "origin_remote_lsn=0/1100")
		require.Contains(t, out, "origin_local_lsn=0/2000")
		require.Contains(t, out, "received_lsn=0/1200")
		require.Contains(t, out, "latest_end_lsn=0/1200")
	})

	t.Run("a failed read is logged and never fails the cutover", func(t *testing.T) {
		tc := newTestCoord(t)
		buf := captureLogs(tc)
		tc.tgt.applyProgressErr = errors.New("permission denied")

		tc.c.logApplyProgressBeforeDrop(context.Background(), m)

		out := buf.String()
		require.Contains(t, out, "level=WARN")
		require.Contains(t, out, "apply progress unavailable before drop")
		require.Contains(t, out, "permission denied")
	})
}
