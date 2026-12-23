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
// and zstd) and derives expected.json by decoding the encoded wire bytes with
// Go Prometheus writev2 and model/labels.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/gogo/protobuf/proto"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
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

	verifyCompressionRoundTrip(raw, snappyBytes, zstdBytes)
	exp := deriveExpected(raw, "github.com/prometheus/prometheus@v0.317.0", "replica")
	jsonBytes, err := json.MarshalIndent(exp, "", "  ")
	if err != nil {
		panic(err)
	}
	jsonBytes = append(jsonBytes, '\n')
	mustWrite("expected.json", jsonBytes)
	fmt.Printf("wrote fixtures to %s (raw=%dB snappy=%dB zstd=%dB)\n", *outDir, len(raw), len(snappyBytes), len(zstdBytes))
}

func verifyCompressionRoundTrip(raw, snappyBytes, zstdBytes []byte) {
	decodedSnappy, err := snappy.Decode(nil, snappyBytes)
	if err != nil {
		panic(fmt.Errorf("snappy round-trip decode: %w", err))
	}
	if !bytes.Equal(decodedSnappy, raw) {
		panic("snappy round-trip bytes differ from raw protobuf")
	}

	dec, err := zstd.NewReader(nil)
	if err != nil {
		panic(fmt.Errorf("init zstd decoder: %w", err))
	}
	defer dec.Close()
	decodedZstd, err := dec.DecodeAll(zstdBytes, nil)
	if err != nil {
		panic(fmt.Errorf("zstd round-trip decode: %w", err))
	}
	if !bytes.Equal(decodedZstd, raw) {
		panic("zstd round-trip bytes differ from raw protobuf")
	}
}

// deriveExpected unmarshals the encoded RW 2.0 wire bytes using Go Prometheus's
// writev2 decoder and model/labels helpers so expected.json reflects Go decoding
// rather than hand-typed values.
func deriveExpected(raw []byte, promModule string, replicaLabels ...string) expectedFixture {
	var decoded writev2.Request
	if err := proto.Unmarshal(raw, &decoded); err != nil {
		panic(fmt.Errorf("unmarshal rw2 request: %w", err))
	}
	if len(decoded.Symbols) > 0 && decoded.Symbols[0] != "" {
		panic(fmt.Sprintf("symbols[0] must be empty, got %q", decoded.Symbols[0]))
	}

	sb := labels.NewScratchBuilder(8)
	exp := expectedFixture{
		PrometheusModule: promModule,
	}

	for i, ts := range decoded.Timeseries {
		lbls, err := ts.ToLabels(&sb, decoded.Symbols)
		if err != nil {
			panic(fmt.Errorf("timeseries[%d] ToLabels: %w", i, err))
		}
		if _, err := ts.ToMetadata(decoded.Symbols); err != nil {
			panic(fmt.Errorf("timeseries[%d] ToMetadata: %w", i, err))
		}
		for j, ex := range ts.Exemplars {
			if _, err := ex.ToExemplar(&sb, decoded.Symbols); err != nil {
				panic(fmt.Errorf("timeseries[%d] exemplar[%d] ToExemplar: %w", i, j, err))
			}
		}

		// Strip configured HA replica labels with Go's labels.Builder to match the
		// Rust integration test config (`with_replica_labels(["replica"])`).
		stripped := labels.NewBuilder(lbls).Del(replicaLabels...).Labels()
		name := stripped.Get(model.MetricNameLabel)
		if name == "" {
			panic(fmt.Errorf("timeseries[%d] missing %s label", i, model.MetricNameLabel))
		}
		lblMap := make(map[string]string, stripped.Len())
		stripped.Range(func(l labels.Label) {
			if l.Name != model.MetricNameLabel {
				lblMap[l.Name] = l.Value
			}
		})

		exp.SkippedHistogram += uint64(len(ts.Histograms))
		exp.SkippedExemplars += uint64(len(ts.Exemplars))
		for _, s := range ts.Samples {
			exp.WrittenSamples++
			exp.Rows = append(exp.Rows, expectedRow{
				Name:      name,
				Timestamp: s.Timestamp,
				ValueBits: math.Float64bits(s.Value),
				StaleNaN:  value.IsStaleNaN(s.Value),
				Labels:    lblMap,
			})
		}
	}

	return exp
}
