package athena

import (
	"database/sql/driver"
	"maps"
	"math"
	"sort"
	"strconv"
	"strings"
)

func asMapRow(v driver.Value) (map[string]any, bool) {
	if v == nil {
		return nil, false
	}

	return asMapArg(v)
}

func mapUnion() *aggState {
	out := map[string]any{}
	seen := false

	return &aggState{
		step: func(args []driver.Value) error {
			if m, ok := asMapRow(args[0]); ok {
				maps.Copy(out, m)

				seen = true
			}

			return nil
		},
		final: func() driver.Value {
			if !seen {
				return sqlNull()
			}

			return jsonText(out)
		},
	}
}

func multimapAgg() *aggState {
	out := map[string]any{}

	return &aggState{
		step: func(args []driver.Value) error {
			if k, ok := asKey(args[0]); ok {
				list, _ := out[k].([]any)
				out[k] = append(list, jsonElem(args[1]))
			}

			return nil
		},
		final: func() driver.Value {
			if len(out) == 0 {
				return sqlNull()
			}

			return jsonText(out)
		},
	}
}

func approxMostFrequent() *aggState {
	var (
		buckets int64
		counts  = map[string]int64{}
	)

	return &aggState{
		step: func(args []driver.Value) error {
			if n, ok := toInt(args[0]); ok && buckets == 0 {
				if n < 1 {
					return errArg("approx_most_frequent bucket count must be positive")
				}

				buckets = n
			}

			if k, ok := asKey(args[1]); ok {
				counts[k]++
			}

			return nil
		},
		final: func() driver.Value {
			if len(counts) == 0 {
				return sqlNull()
			}

			keys := make([]string, 0, len(counts))
			for k := range counts {
				keys = append(keys, k)
			}

			sort.Slice(keys, func(i, j int) bool {
				if counts[keys[i]] != counts[keys[j]] {
					return counts[keys[i]] > counts[keys[j]]
				}

				return keys[i] < keys[j]
			})

			out := map[string]int64{}
			for i, k := range keys {
				if int64(i) >= buckets {
					break
				}

				out[k] = counts[k]
			}

			return jsonText(out)
		},
	}
}

type histBin struct{ center, weight float64 }

func mergeClosestBins(bins []histBin) []histBin {
	best := 0

	for i := 1; i < len(bins)-1; i++ {
		if bins[i+1].center-bins[i].center < bins[best+1].center-bins[best].center {
			best = i
		}
	}

	a, b := bins[best], bins[best+1]
	w := a.weight + b.weight
	bins[best] = histBin{center: (a.center*a.weight + b.center*b.weight) / w, weight: w}

	return append(bins[:best+1], bins[best+2:]...)
}

func histKey(f float64) string {
	if math.IsInf(f, 0) {
		if f > 0 {
			return "Infinity"
		}

		return "-Infinity"
	}

	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.ContainsAny(s, ".") {
		s += ".0"
	}

	return s
}

func histInput(args []driver.Value) (float64, float64, bool) {
	x, ok := toFloatArg(args[1])
	if !ok || math.IsNaN(x) {
		return 0, 0, false
	}

	w := 1.0
	if len(args) > argsTwo {
		if w, ok = toFloatArg(args[argsTwo]); !ok || w <= 0 {
			return 0, 0, false
		}
	}

	return x, w, true
}

func insertBin(bins []histBin, x, w float64) []histBin {
	i := sort.Search(len(bins), func(i int) bool { return bins[i].center >= x })
	if i < len(bins) && bins[i].center == x {
		bins[i].weight += w

		return bins
	}

	bins = append(bins, histBin{})
	copy(bins[i+1:], bins[i:])
	bins[i] = histBin{center: x, weight: w}

	return bins
}

// numericHistogram keeps at most buckets (centre, weight) bins, merging the closest pair on overflow.
func numericHistogram() *aggState {
	var (
		buckets int64
		bins    []histBin
	)

	return &aggState{
		step: func(args []driver.Value) error {
			if len(args) < argsTwo {
				return errUnexpected("numeric_histogram")
			}

			if n, ok := toInt(args[0]); ok && buckets == 0 {
				if n < argsTwo {
					return errArg("numeric_histogram bucket count must be greater than one")
				}

				buckets = n
			}

			if buckets == 0 {
				return nil
			}

			x, w, ok := histInput(args)
			if !ok {
				return nil
			}

			bins = insertBin(bins, x, w)

			for int64(len(bins)) > buckets {
				bins = mergeClosestBins(bins)
			}

			return nil
		},
		final: func() driver.Value {
			if len(bins) == 0 {
				return sqlNull()
			}

			out := make(map[string]any, len(bins))
			for _, b := range bins {
				out[histKey(b.center)] = b.weight
			}

			return jsonText(out)
		},
	}
}

func registerMoreAggregates() {
	registerAgg("map_union", 1, mapUnion)
	registerAgg("multimap_agg", argsTwo, multimapAgg)
	registerAgg("approx_most_frequent", argsThree, approxMostFrequent)
	registerAgg("numeric_histogram", -1, numericHistogram)
}
