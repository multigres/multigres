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
	"fmt"
	"strings"
)

// maxNamedSlots is how many replication slots the CREATE MIGRATION notice
// names.
const maxNamedSlots = 20

// ReplicationSlot is a replication slot on the source.
type ReplicationSlot struct {
	Name string
	// Type is "logical" or "physical".
	Type      string
	Temporary bool
}

// otherReplicationSlotsSQL lists the source's replication slots, other than
// the ones a migration's subscription creates, which are named after it
// (see Migration.SubscriptionName).
const otherReplicationSlotsSQL = `SELECT slot_name::text, slot_type, temporary FROM pg_catalog.pg_replication_slots
 WHERE slot_name NOT LIKE 'mt\_sub\_%' ORDER BY 1`

// OtherReplicationSlots returns the source's replication slots that no
// migration owns, sorted by name.
func (s *source) OtherReplicationSlots() ([]ReplicationSlot, error) {
	rows, err := s.conn.Query(s.ctx, otherReplicationSlotsSQL)
	if err != nil {
		return nil, fmt.Errorf("read the source's replication slots: %w", err)
	}
	defer rows.Close()
	var out []ReplicationSlot
	for rows.Next() {
		var r ReplicationSlot
		if err := rows.Scan(&r.Name, &r.Type, &r.Temporary); err != nil {
			return nil, fmt.Errorf("read the source's replication slots: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the source's replication slots: %w", err)
	}
	return out, nil
}

// otherSlotsNotice is the CREATE MIGRATION notice that names the source's
// replication slots the migration does not own, or empty when there are
// none.
func otherSlotsNotice(slots []ReplicationSlot) string {
	if len(slots) == 0 {
		return ""
	}
	named := make([]string, 0, min(len(slots), maxNamedSlots))
	for _, s := range slots[:min(len(slots), maxNamedSlots)] {
		kind := s.Type
		if s.Temporary {
			kind += ", temporary"
		}
		named = append(named, fmt.Sprintf("%s (%s)", s.Name, kind))
	}
	list := strings.Join(named, ", ")
	if len(slots) > maxNamedSlots {
		list += fmt.Sprintf(", and %d more", len(slots)-maxNamedSlots)
	}
	return "the source has replication slots the migration does not own: " + list +
		". The migration leaves them alone; their consumers are not moved to the default tablegroup."
}
