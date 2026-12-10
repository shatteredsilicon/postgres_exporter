// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package collector

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestPGProcessIdleCollectorMultipleRowsAndEmpty(t *testing.T) {
	t.Run("multiple groups emitted", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("Error opening a stub db connection: %s", err)
		}
		defer db.Close()

		rows := sqlmock.NewRows([]string{"state", "application_name", "seconds_sum", "seconds_count", "seconds", "seconds_bucket"}).
			AddRow("idle", "app1", 10.5, 2, "{1,5,15}", "{1,2,2}").
			AddRow("idle in transaction", "app2", 30.0, 1, "{1,5,15}", "{0,0,0}")
		mock.ExpectQuery("WITH").WillReturnRows(rows)

		ch := make(chan prometheus.Metric, 4)
		if err := (PGProcessIdleCollector{}).Update(context.Background(), &instance{db: db}, ch); err != nil {
			t.Fatalf("Update() unexpected error: %v", err)
		}
		close(ch)

		var got []*dto.Metric
		for m := range ch {
			pb := &dto.Metric{}
			if err := m.Write(pb); err != nil {
				t.Fatalf("Write() error: %v", err)
			}
			got = append(got, pb)
		}
		if len(got) != 2 {
			t.Fatalf("got %d histogram metrics, want 2", len(got))
		}
		if got[0].GetHistogram().GetSampleCount() != 2 || got[1].GetHistogram().GetSampleCount() != 1 {
			t.Fatalf("unexpected sample counts: %d, %d", got[0].GetHistogram().GetSampleCount(), got[1].GetHistogram().GetSampleCount())
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet expectations: %v", err)
		}
	})

	t.Run("no idle processes returns nil", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("Error opening a stub db connection: %s", err)
		}
		defer db.Close()

		rows := sqlmock.NewRows([]string{"state", "application_name", "seconds_sum", "seconds_count", "seconds", "seconds_bucket"})
		mock.ExpectQuery("WITH").WillReturnRows(rows)

		ch := make(chan prometheus.Metric, 1)
		if err := (PGProcessIdleCollector{}).Update(context.Background(), &instance{db: db}, ch); err != nil {
			t.Fatalf("Update() unexpected error on empty result: %v", err)
		}
		if len(ch) != 0 {
			t.Fatalf("expected 0 metrics, got %d", len(ch))
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet expectations: %v", err)
		}
	})
}
