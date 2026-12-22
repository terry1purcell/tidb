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
	tk.MustExec("create table t (a int, b int, c int, d varchar(100), key a(a), key bac(b, a, c))")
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

	check := func(sql string, cases ...[2]string) {
		for _, c := range cases {
			require.Equal(t, c[1], engine(c[0], sql), "bias %s: %s", c[0], sql)
		}
	}

	// The index bac serves b = 3 in the order of a, so the LIMIT stops the scan early. c < 20 is a
	// filter on the index, estimated to leave about 76 of the 1300 rows; if it removed nothing all
	// 1300 would be looked up, so the access is high-risk. The TiFlash plan costs about 17 times
	// more: a tolerance of 30 moves the query there, 10 does not.
	check("select a, d from t where b = 3 and c < 20 order by a limit 5",
		[2]string{"0", "tikv"}, [2]string{"10", "tikv"}, [2]string{"30", "tiflash"}, [2]string{"-30", "tikv"})

	// The range lies inside one histogram bucket: the worst case is 7 times the estimate but only
	// about 100 rows, so the access is not high-risk and no tolerance moves it.
	inBucket := "select c, d from t where a between 100 and 110"
	check(inBucket, [2]string{"0", "tikv"}, [2]string{"100", "tikv"})

	// The rows above 20000 were inserted after ANALYZE: the worst case is 4 times the estimate
	// and above 1000 rows. The TiKV plan costs about 4.6 times more than the TiFlash plan, so a
	// tolerance of 5 keeps the access on TiKV and 3 does not.
	check("select c, d from t where a between 21000 and 23000",
		[2]string{"0", "tiflash"}, [2]string{"-3", "tiflash"}, [2]string{"-5", "tikv"}, [2]string{"5", "tiflash"})

	// A range across many buckets inside the analyzed data has no identified risk.
	check("select c, d from t where a between 1000 and 3000", [2]string{"0", "tiflash"}, [2]string{"-100", "tiflash"})

	// The variable is reported as relevant when both engines can serve the access.
	tk.MustExec("set tidb_opt_risk_engine_bias = 0")
	require.Contains(t, fmt.Sprint(tk.MustQuery("explain format='vars' "+inBucket).Rows()), "tidb_opt_risk_engine_bias")
	tk.MustExec("set tidb_isolation_read_engines = 'tikv'")
	require.NotContains(t, fmt.Sprint(tk.MustQuery("explain format='vars' "+inBucket).Rows()), "tidb_opt_risk_engine_bias")
}
