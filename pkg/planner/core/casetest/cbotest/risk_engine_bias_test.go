// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cbotest

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestRiskEngineBias(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, c int, d varchar(100), key a(a))")
	insert := func(from, to int) {
		for start := from; start < to; start += 2000 {
			values := make([]string, 0, 2000)
			for i := start; i < start+2000; i++ {
				values = append(values, fmt.Sprintf("(%d, %d, %d, 'xxxxxxxxxxxxxxxxxxxx')", i, i%20, i))
			}
			tk.MustExec("insert into t values " + strings.Join(values, ","))
		}
	}
	insert(0, 20000)
	tk.MustExec("analyze table t all columns")
	insert(20000, 26000)
	tk.MustExec("flush stats_delta *.*")
	if err := dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()); err != nil {
		t.Fatal(err)
	}
	testkit.SetTiFlashReplica(t, dom, "test", "t")
	tk.MustExec("set tidb_cost_model_version = 2")

	engine := func(bias, sql string) string {
		tk.MustExec("set tidb_opt_risk_engine_bias = " + bias)
		plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + sql).Rows())
		if strings.Contains(plan, "tiflash") {
			require.NotContains(t, plan, "tikv")
			return "tiflash"
		}
		return "tikv"
	}

	// An index lookup of about 14 rows is 4 times cheaper than the TiFlash scan. The range lies
	// inside one histogram bucket, so its worst case is 7 times the estimate.
	inBucket := "select c, d from t where a between 100 and 110"
	require.Equal(t, "tikv", engine("0", inBucket))
	require.Equal(t, "tiflash", engine("1", inBucket)) // compared at the worst case, TiKV loses
	require.Equal(t, "tikv", engine("0.5", inBucket))  // a weaker bias is not enough
	require.Equal(t, "tikv", engine("-1", inBucket))   // already on TiKV

	// The rows above 20000 were inserted after ANALYZE, so ranges there are estimated from the
	// modify count, with a worst case 4 times the estimate.
	// One row is estimated: TiKV is 40 times cheaper, and no bias moves it.
	tiny := "select c, d from t where a between 21000 and 21010"
	require.Equal(t, "tikv", engine("0", tiny))
	require.Equal(t, "tikv", engine("1", tiny))
	// TiFlash is cheaper by less than the risk ratio: a bias toward TiKV keeps the access there.
	wide := "select c, d from t where a between 21000 and 22000"
	require.Equal(t, "tiflash", engine("0", wide))
	require.Equal(t, "tiflash", engine("1", wide))
	require.Equal(t, "tikv", engine("-1", wide))
	// TiFlash is cheaper by more than the risk ratio: it stays on TiFlash.
	wider := "select c, d from t where a between 21000 and 23000"
	require.Equal(t, "tiflash", engine("0", wider))
	require.Equal(t, "tiflash", engine("-1", wider))

	// The variable is reported as relevant when both engines can serve the access.
	tk.MustExec("set tidb_opt_risk_engine_bias = 0")
	require.Contains(t, fmt.Sprint(tk.MustQuery("explain format='vars' "+inBucket).Rows()), "tidb_opt_risk_engine_bias")
	tk.MustExec("set tidb_isolation_read_engines = 'tikv'")
	require.NotContains(t, fmt.Sprint(tk.MustQuery("explain format='vars' "+inBucket).Rows()), "tidb_opt_risk_engine_bias")
}
