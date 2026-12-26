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

package analyze

import (
	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/parser/ast"
	"github.com/multigres/multigres/go/common/parser/pgoid"
)

// This file ports the slice of tcop/postgres.c that drives parse analysis.

// PgAnalyzeAndRewriteVarparams does parse analysis and rule rewriting for a
// single parsetree - postgres.c:714 (pg_analyze_and_rewrite_varparams).
// This variant is used when the caller supplies parameter types that may be
// extended and completed, as the Parse message does; every parameter type
// must be determined by the end, or the statement fails with
// indeterminate_datatype (42P18). The result holds the final parameter
// types.
//
// Upstream returns the list of Queries that rule rewriting (step 2)
// produces. pg_rewrite_query is not ported, so the single analyzed Query is
// returned as is.
func PgAnalyzeAndRewriteVarparams(parseTree ast.Stmt, paramTypes []Oid) (*ast.Query, []Oid, error) {
	// (1) Perform parse analysis.
	query, paramTypes, err := ParseAnalyzeVarparams(parseTree, paramTypes)
	if err != nil {
		return nil, nil, err
	}

	// Check all parameter types got determined.
	err = recoverErr(func() {
		for i, ptype := range paramTypes {
			if ptype == pgoid.InvalidOid || ptype == pgoid.UNKNOWNOID {
				ereport(mterrors.PgSSIndeterminateDatatype,
					"could not determine data type of parameter $%d", i+1)
			}
		}
	})
	if err != nil {
		return nil, nil, err
	}

	// (2) Rewrite the queries, as necessary: pg_rewrite_query is not ported.

	return query, paramTypes, nil
}
