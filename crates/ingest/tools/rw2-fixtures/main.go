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

// Generates Go reference Remote Write 2.0 wire fixtures (raw protobuf, snappy,
// and zstd) plus expected decoded rows for prometheus-ingest tests.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/gogo/protobuf/proto"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/model/value"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
)

type expectedRow struct {
	Name      string            `json:"name"`
	Timestamp int64             `json:"timestamp_ms"`
	ValueBits uint64            `json:"value_bits"`
	StaleNaN  bool              `json:"stale_nan"`
	Labels    map[string]string `json:"labels"`
}

type expectedFixture struct {
	PrometheusModule string        `json:"prometheus_module"`
	WrittenSamples   uint64        `json:"written_samples"`
	SkippedHistogram uint64        `json:"skipped_histograms"`
	SkippedExemplars uint64        `json:"skipped_exemplars"`
	Rows             []expectedRow `json:"rows"`
}

func main() {
	outDir := flag.String("out", ".", "output directory for generated RW 2.0 fixtures")
	flag.Parse()

	st := writev2.NewSymbolTable()
	addLabels := func(kv ...string) []uint32 {
		refs := make([]uint32, 0, len(kv))
		for _, s := range kv {
			refs = append(refs, st.Symbolize(s))
		}
		return refs
	}

	req := &writev2.Request{
		Timeseries: []writev2.TimeSeries{
			{
				// Standard counter with multiple samples, HA replica label, and exemplar.
				LabelsRefs: addLabels(
					"__name__", "http_requests_total",
					"job", "api",
					"method", "GET",
					"replica", "ha-a",
					"status", "200",
				),
				Samples: []writev2.Sample{
					{Value: 42.5, Timestamp: 1700000000000, StartTimestamp: 1699999000000},
					{Value: 50.0, Timestamp: 1700000015000, StartTimestamp: 1699999000000},
				},
				Exemplars: []writev2.Exemplar{
					{
						LabelsRefs: addLabels("trace_id", "abc123"),
						Value:      0.125,
						Timestamp:  1700000015000,
					},
				},
				Metadata: writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_COUNTER,
					HelpRef: st.Symbolize("Total HTTP requests."),
					UnitRef: st.Symbolize("requests"),
				},
			},
			{
				// Same canonical series from HA replica B with out-of-order timestamps + StaleNaN.
				LabelsRefs: addLabels(
					"__name__", "http_requests_total",
					"job", "api",
					"method", "GET",
					"replica", "ha-b",
					"status", "200",
				),
				Samples: []writev2.Sample{
					{Value: math.Float64frombits(value.StaleNaN), Timestamp: 1700000030000},
					{Value: 42.5, Timestamp: 1700000000000},
				},
			},
			{
				// UTF-8 metric name and UTF-8 label name/value + sparse label.
				LabelsRefs: addLabels(
					"__name__", "http.server.duration.seconds",
					"env", "prod",
					"service.name", "checkout-π",
				),
				Samples: []writev2.Sample{
					{Value: -0.125, Timestamp: 1700000005000},
					{Value: 3.141592653589793, Timestamp: 1700000020000},
				},
			},
			{
				// Native histogram series (skipped in float-only MVP, counted in stats).
				LabelsRefs: addLabels(
					"__name__", "rpc_duration_seconds",
					"job", "api",
				),
				Histograms: []writev2.Histogram{
					{
						Count:         &writev2.Histogram_CountInt{CountInt: 10},
						Sum:           1.5,
						Schema:        1,
						ZeroThreshold: 0.001,
						Timestamp:     1700000015000,
					},
				},
			},
		},
	}
	req.Symbols = st.Symbols()

	raw, err := proto.Marshal(req)
	if err != nil {
		panic(fmt.Errorf("marshal rw2 request: %w", err))
	}

	snappyBytes := snappy.Encode(nil, raw)

	enc, err := zstd.NewWriter(nil)
	if err != nil {
		panic(err)
	}
	zstdBytes := enc.EncodeAll(raw, nil)
	_ = enc.Close()

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		panic(err)
	}
	mustWrite := func(name string, data []byte) {
		if err := os.WriteFile(filepath.Join(*outDir, name), data, 0o644); err != nil {
			panic(err)
		}
	}
	mustWrite("basic.pb", raw)
	mustWrite("basic.snappy.bin", snappyBytes)
	mustWrite("basic.zstd.bin", zstdBytes)

	exp := expectedFixture{
		PrometheusModule: "github.com/prometheus/prometheus@v0.317.0",
		WrittenSamples:   6,
		SkippedHistogram: 1,
		SkippedExemplars: 1,
		Rows: []expectedRow{
			{
				Name:      "http_requests_total",
				Timestamp: 1700000000000,
				ValueBits: math.Float64bits(42.5),
				Labels:    map[string]string{"job": "api", "method": "GET", "status": "200"},
			},
			{
				Name:      "http_requests_total",
				Timestamp: 1700000015000,
				ValueBits: math.Float64bits(50.0),
				Labels:    map[string]string{"job": "api", "method": "GET", "status": "200"},
			},
			{
				Name:      "http_requests_total",
				Timestamp: 1700000030000,
				ValueBits: value.StaleNaN,
				StaleNaN:  true,
				Labels:    map[string]string{"job": "api", "method": "GET", "status": "200"},
			},
			{
				Name:      "http_requests_total",
				Timestamp: 1700000000000,
				ValueBits: math.Float64bits(42.5),
				Labels:    map[string]string{"job": "api", "method": "GET", "status": "200"},
			},
			{
				Name:      "http.server.duration.seconds",
				Timestamp: 1700000005000,
				ValueBits: math.Float64bits(-0.125),
				Labels:    map[string]string{"env": "prod", "service.name": "checkout-π"},
			},
			{
				Name:      "http.server.duration.seconds",
				Timestamp: 1700000020000,
				ValueBits: math.Float64bits(3.141592653589793),
				Labels:    map[string]string{"env": "prod", "service.name": "checkout-π"},
			},
		},
	}
	jsonBytes, err := json.MarshalIndent(exp, "", "  ")
	if err != nil {
		panic(err)
	}
	jsonBytes = append(jsonBytes, '\n')
	mustWrite("expected.json", jsonBytes)
	fmt.Printf("wrote fixtures to %s (raw=%dB snappy=%dB zstd=%dB)\n", *outDir, len(raw), len(snappyBytes), len(zstdBytes))
}
