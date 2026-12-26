// PostgreSQL Database Management System
// (also known as Postgres, formerly known as Postgres95)
//
//	Portions Copyright (c) 2026, Supabase, Inc
//
//	Portions Copyright (c) 1996-2025, PostgreSQL Global Development Group
//
//	Portions Copyright (c) 1994, The Regents of the University of California
//
// Permission to use, copy, modify, and distribute this software and its
// documentation for any purpose, without fee, and without a written agreement
// is hereby granted, provided that the above copyright notice and this
// paragraph and the following two paragraphs appear in all copies.
//
// IN NO EVENT SHALL THE UNIVERSITY OF CALIFORNIA BE LIABLE TO ANY PARTY FOR
// DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
// LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS
// DOCUMENTATION, EVEN IF THE UNIVERSITY OF CALIFORNIA HAS BEEN ADVISED OF THE
// POSSIBILITY OF SUCH DAMAGE.
//
// THE UNIVERSITY OF CALIFORNIA SPECIFICALLY DISCLAIMS ANY WARRANTIES,
// INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
// AND FITNESS FOR A PARTICULAR PURPOSE.  THE SOFTWARE PROVIDED HEREUNDER IS
// ON AN "AS IS" BASIS, AND THE UNIVERSITY OF CALIFORNIA HAS NO OBLIGATIONS TO
// PROVIDE MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.

package funcs

import (
	"github.com/multigres/multigres/go/common/parser/datum"
	"github.com/multigres/multigres/go/common/pgeval/fmgr"
)

// The text type's I/O from varlena.c. Text and cstring are both
// length-delimited byte payloads here (see cstringArg), so each direction
// is the copy cstring_to_text / text_to_cstring performs, minus the varlena
// header the gateway's Datum does not carry.

func init() {
	fmgr.RegisterBuiltin("textin", textin)
	fmgr.RegisterBuiltin("textout", textout)
}

// textin converts a string to internal representation - varlena.c:579.
func textin(fcinfo fmgr.FunctionCallInfo) datum.Datum {
	return datum.BytesGetDatum([]byte(cstringArg(fcinfo)))
}

// textout converts internal representation to a string - varlena.c:590.
func textout(fcinfo fmgr.FunctionCallInfo) datum.Datum {
	return datum.BytesGetDatum(append([]byte(nil), fcinfo.GetArgBytes(0)...))
}
