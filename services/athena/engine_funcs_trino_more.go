package athena

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"database/sql/driver"
	"encoding/base64"
	"hash"
	"maps"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

func hmacFunc(newHash func() hash.Hash) scalarFn {
	return func(_ *fnCtx, args []driver.Value) (driver.Value, error) {
		data, dok := bytesArg(args[0])
		key, kok := bytesArg(args[1])

		if !dok || !kok {
			return sqlNull(), nil
		}

		mac := hmac.New(newHash, key)
		mac.Write(data)

		return hexLower(mac.Sum(nil)), nil
	}
}

func hexLower(b []byte) string {
	const digits = "0123456789abcdef"

	out := make([]byte, 0, len(b)*argsTwo)
	for _, c := range b {
		out = append(out, digits[c>>nibbleBits], digits[c&nibbleMask])
	}

	return string(out)
}

const (
	nibbleBits = 4
	nibbleMask = 0x0f
)

func udfToBase64URL(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	b, ok := bytesArg(args[0])
	if !ok {
		return sqlNull(), nil
	}

	return base64.RawURLEncoding.EncodeToString(b), nil
}

func udfFromBase64URL(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	s, ok := asString(args[0])
	if !ok {
		return sqlNull(), nil
	}

	b, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
	if err != nil {
		return nil, errArg("Invalid input length or character in from_base64url: %s", err)
	}

	return string(b), nil
}

func udfLuhnCheck(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	s, ok := asString(args[0])
	if !ok {
		return sqlNull(), nil
	}

	sum, double := 0, false

	for i := len(s) - 1; i >= 0; i-- {
		if s[i] < '0' || s[i] > '9' {
			return boolInt(false), nil
		}

		d := int(s[i] - '0')
		if double {
			if d *= argsTwo; d > luhnNine {
				d -= luhnNine
			}
		}

		sum += d
		double = !double
	}

	return boolInt(s != "" && sum%luhnMod == 0), nil
}

const (
	luhnNine = 9
	luhnMod  = 10
)

func soundexCode(r rune) byte {
	switch unicode.ToUpper(r) {
	case 'B', 'F', 'P', 'V':
		return '1'
	case 'C', 'G', 'J', 'K', 'Q', 'S', 'X', 'Z':
		return '2'
	case 'D', 'T':
		return '3'
	case 'L':
		return '4'
	case 'M', 'N':
		return '5'
	case 'R':
		return '6'
	default:
		return 0
	}
}

func udfSoundex(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	s, ok := asString(args[0])
	if !ok {
		return sqlNull(), nil
	}

	var (
		out  []byte
		last byte
	)

	for _, r := range s {
		if !unicode.IsLetter(r) || r > unicode.MaxASCII {
			return nil, errArg("The character is not mapped: %c (index=%d)", r, int(r))
		}

		code := soundexCode(r)

		if len(out) == 0 {
			out, last = append(out, byte(unicode.ToUpper(r)&asciiMask)), code

			continue
		}

		if upper := unicode.ToUpper(r); upper == 'H' || upper == 'W' {
			continue
		}

		if code != 0 && code != last && len(out) < soundexLen {
			out = append(out, code)
		}

		last = code
	}

	if len(out) == 0 {
		return "", nil
	}

	for len(out) < soundexLen {
		out = append(out, '0')
	}

	return string(out), nil
}

const (
	soundexLen = 4
	halfProb   = 0.5
	asciiMask  = 0x7f
	argsTwoF   = 2.0
)

func udfRegexpPosition(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	s, sok := asString(args[0])
	p, pok := asString(args[1])

	if !sok || !pok {
		return sqlNull(), nil
	}

	re, err := regexp.Compile(p)
	if err != nil {
		return nil, errArg("Invalid regular expression: %s", err)
	}

	start, occurrence := int64(1), int64(1)
	if len(args) > argsTwo {
		start, _ = toInt(args[argsTwo])
	}

	if len(args) > argsThree {
		occurrence, _ = toInt(args[argsThree])
	}

	runes := []rune(s)
	if start < 1 || int(start) > len(runes)+1 || occurrence < 1 {
		return int64(-1), nil
	}

	offset := len(string(runes[:start-1]))
	matches := re.FindAllStringIndex(s[offset:], -1)

	if int(occurrence) > len(matches) {
		return int64(-1), nil
	}

	return int64(len([]rune(s[:offset+matches[occurrence-1][0]])) + 1), nil
}

func splitPairs(args []driver.Value) ([][2]string, bool) {
	s, sok := asString(args[0])
	entry, eok := asString(args[1])
	kv, kok := asString(args[argsTwo])

	if !sok || !eok || !kok || entry == "" || kv == "" || entry == kv {
		return nil, false
	}

	var pairs [][2]string

	for e := range strings.SplitSeq(s, entry) {
		k, v, found := strings.Cut(e, kv)
		if !found || strings.Contains(v, kv) {
			return nil, false
		}

		pairs = append(pairs, [2]string{k, v})
	}

	return pairs, true
}

func udfSplitToMap(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	pairs, ok := splitPairs(args)
	if !ok {
		return nil, errArg("Key-value delimiter must appear exactly once in each entry")
	}

	m := make(map[string]any, len(pairs))

	for _, p := range pairs {
		if _, dup := m[p[0]]; dup {
			return nil, errArg("Duplicate keys (%s) are not allowed", p[0])
		}

		m[p[0]] = p[1]
	}

	return jsonText(m), nil
}

func udfSplitToMultimap(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	pairs, ok := splitPairs(args)
	if !ok {
		return nil, errArg("Key-value delimiter must appear exactly once in each entry")
	}

	m := map[string]any{}

	for _, p := range pairs {
		list, _ := m[p[0]].([]any)
		m[p[0]] = append(list, p[1])
	}

	return jsonText(m), nil
}

func udfJSONArrayContains(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, ok := asArray(args[0])
	if !ok || args[1] == nil {
		return sqlNull(), nil
	}

	for _, e := range a {
		if jsonEqual(e, args[1]) {
			return boolInt(true), nil
		}
	}

	return boolInt(false), nil
}

func udfJSONArrayGet(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, ok := asArray(args[0])
	idx, iok := toInt(args[1])

	if !ok || !iok {
		return sqlNull(), nil
	}

	if idx < 0 {
		idx += int64(len(a))
	}

	if idx < 0 || idx >= int64(len(a)) {
		return sqlNull(), nil
	}

	return jsonPlain(a[idx]), nil
}

func udfIsJSONScalar(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	root, ok := parseJSONArg(args[0])
	if !ok {
		return nil, errArg("Invalid JSON value")
	}

	switch root.(type) {
	case []any, map[string]any:
		return boolInt(false), nil
	default:
		return boolInt(true), nil
	}
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	sort.Strings(keys)

	return keys
}

func asMapArg(v driver.Value) (map[string]any, bool) {
	root, ok := parseJSONArg(v)
	if !ok {
		return nil, false
	}

	m, isMap := root.(map[string]any)

	return m, isMap
}

func udfMapEntries(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	m, ok := asMapArg(args[0])
	if !ok {
		return sqlNull(), nil
	}

	out := make([]any, 0, len(m))
	for _, k := range sortedKeys(m) {
		out = append(out, []any{k, m[k]})
	}

	return jsonText(out), nil
}

func entryPairs(v driver.Value) ([][2]any, bool) {
	a, ok := asArray(v)
	if !ok {
		return nil, false
	}

	pairs := make([][2]any, 0, len(a))

	for _, e := range a {
		row, isRow := e.([]any)
		if !isRow || len(row) != argsTwo {
			return nil, false
		}

		pairs = append(pairs, [2]any{row[0], row[1]})
	}

	return pairs, true
}

func udfMapFromEntries(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	pairs, ok := entryPairs(args[0])
	if !ok {
		return sqlNull(), nil
	}

	m := make(map[string]any, len(pairs))

	for _, p := range pairs {
		k, kok := asKey(p[0])
		if !kok {
			return nil, errArg("map key cannot be null")
		}

		if _, dup := m[k]; dup {
			return nil, errArg("Duplicate map keys (%s) are not allowed", k)
		}

		m[k] = p[1]
	}

	return jsonText(m), nil
}

func udfMultimapFromEntries(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	pairs, ok := entryPairs(args[0])
	if !ok {
		return sqlNull(), nil
	}

	m := map[string]any{}

	for _, p := range pairs {
		k, kok := asKey(p[0])
		if !kok {
			return nil, errArg("map key cannot be null")
		}

		list, _ := m[k].([]any)
		m[k] = append(list, p[1])
	}

	return jsonText(m), nil
}

func udfMapConcat(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	out := map[string]any{}

	for _, a := range args {
		m, ok := asMapArg(a)
		if !ok {
			return sqlNull(), nil
		}

		maps.Copy(out, m)
	}

	return jsonText(out), nil
}

func udfArrayHistogram(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, ok := asArray(args[0])
	if !ok {
		return sqlNull(), nil
	}

	counts := map[string]int64{}

	for _, e := range a {
		if k, kok := asKey(e); kok {
			counts[k]++
		}
	}

	return jsonText(counts), nil
}

func udfCombinations(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, ok := asArray(args[0])
	n, nok := toInt(args[1])

	if !ok || !nok {
		return sqlNull(), nil
	}

	if n < 0 || n > maxCombinationSize {
		return nil, errArg("combination size must not be negative or exceed %d: %d", maxCombinationSize, n)
	}

	out := []any{}

	var build func(start int, cur []any)

	build = func(start int, cur []any) {
		if int64(len(cur)) == n {
			out = append(out, append([]any(nil), cur...))

			return
		}

		for i := start; i < len(a); i++ {
			build(i+1, append(cur, a[i]))
		}
	}

	build(0, nil)

	return jsonText(out), nil
}

const maxCombinationSize = 5

func udfNgrams(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, ok := asArray(args[0])
	n, nok := toInt(args[1])

	if !ok || !nok {
		return sqlNull(), nil
	}

	if n < 1 {
		return nil, errArg("N must be positive")
	}

	if int64(len(a)) <= n {
		if len(a) == 0 {
			return jsonText([]any{}), nil
		}

		return jsonText([]any{a}), nil
	}

	out := make([]any, 0, len(a)-int(n)+1)
	for i := 0; i+int(n) <= len(a); i++ {
		out = append(out, append([]any(nil), a[i:i+int(n)]...))
	}

	return jsonText(out), nil
}

func floatList(v driver.Value) ([]float64, bool) {
	a, ok := asArray(v)
	if !ok {
		return nil, false
	}

	out := make([]float64, len(a))

	for i, e := range a {
		f, fok := jsonFloat(e)
		if !fok {
			return nil, false
		}

		out[i] = f
	}

	return out, true
}

func vectorPair(args []driver.Value) ([]float64, []float64, bool, error) {
	a, aok := floatList(args[0])
	b, bok := floatList(args[1])

	if !aok || !bok {
		return nil, nil, true, nil
	}

	if len(a) != len(b) {
		return nil, nil, false, errArg("The arguments must have the same length")
	}

	return a, b, false, nil
}

func dot(a, b []float64) float64 {
	var s float64
	for i := range a {
		s += a[i] * b[i]
	}

	return s
}

func udfDotProduct(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, b, null, err := vectorPair(args)
	if err != nil || null {
		return sqlNull(), err
	}

	return dot(a, b), nil
}

func udfEuclideanDistance(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, b, null, err := vectorPair(args)
	if err != nil || null {
		return sqlNull(), err
	}

	var s float64
	for i := range a {
		s += (a[i] - b[i]) * (a[i] - b[i])
	}

	return math.Sqrt(s), nil
}

func cosine(a, b []float64) (float64, bool) {
	den := math.Sqrt(dot(a, a)) * math.Sqrt(dot(b, b))
	if den == 0 {
		return 0, false
	}

	return dot(a, b) / den, true
}

func udfCosineDistance(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	a, b, null, err := vectorPair(args)
	if err != nil || null {
		return sqlNull(), err
	}

	c, ok := cosine(a, b)
	if !ok {
		return sqlNull(), nil
	}

	return 1 - c, nil
}

func udfCosineSimilarity(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	ma, aok := asMapArg(args[0])
	mb, bok := asMapArg(args[1])

	if aok && bok {
		return sparseCosine(ma, mb), nil
	}

	a, b, null, err := vectorPair(args)
	if err != nil || null {
		return sqlNull(), err
	}

	c, ok := cosine(a, b)
	if !ok {
		return sqlNull(), nil
	}

	return c, nil
}

func sparseCosine(a, b map[string]any) driver.Value {
	var da, db, cross float64

	for k, v := range a {
		f, _ := jsonFloat(v)
		da += f * f

		if w, ok := b[k]; ok {
			g, _ := jsonFloat(w)
			cross += f * g
		}
	}

	for _, v := range b {
		g, _ := jsonFloat(v)
		db += g * g
	}

	if da == 0 || db == 0 {
		return sqlNull()
	}

	return cross / (math.Sqrt(da) * math.Sqrt(db))
}

func floatArgs(args []driver.Value) ([]float64, bool) {
	out := make([]float64, len(args))

	for i, a := range args {
		f, ok := toFloatArg(a)
		if !ok {
			return nil, false
		}

		out[i] = f
	}

	return out, true
}

func udfNormalCDF(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	f, ok := floatArgs(args)
	if !ok {
		return sqlNull(), nil
	}

	if f[1] <= 0 {
		return nil, errArg("standardDeviation must be > 0")
	}

	return halfProb * math.Erfc(-(f[2]-f[0])/(f[1]*math.Sqrt2)), nil
}

func udfInverseNormalCDF(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	f, ok := floatArgs(args)
	if !ok {
		return sqlNull(), nil
	}

	if f[1] <= 0 {
		return nil, errArg("standardDeviation must be > 0")
	}

	if f[2] <= 0 || f[2] >= 1 {
		return nil, errArg("p must be 0 > p > 1")
	}

	return f[0] + f[1]*math.Sqrt2*math.Erfinv(2*f[2]-1), nil
}

// regIncBeta is the regularised incomplete beta function I_x(a, b).
func regIncBeta(a, b, x float64) float64 {
	if x <= 0 {
		return 0
	}

	if x >= 1 {
		return 1
	}

	la, _ := math.Lgamma(a + b)
	lb, _ := math.Lgamma(a)
	lc, _ := math.Lgamma(b)
	front := math.Exp(la - lb - lc + a*math.Log(x) + b*math.Log1p(-x))

	if x < (a+1)/(a+b+argsTwo) {
		return front * betaContinuedFraction(a, b, x) / a
	}

	return 1 - front*betaContinuedFraction(b, a, 1-x)/b
}

const (
	betaIterations = 300
	betaEpsilon    = 1e-15
	betaTiny       = 1e-300
)

func betaContinuedFraction(a, b, x float64) float64 {
	c, d := 1.0, 1-(a+b)*x/(a+1)
	if math.Abs(d) < betaTiny {
		d = betaTiny
	}

	d = 1 / d
	h := d

	for m := 1.0; m <= betaIterations; m++ {
		m2 := argsTwoF * m

		for _, aa := range [2]float64{
			m * (b - m) * x / ((a + m2 - 1) * (a + m2)),
			-(a + m) * (a + b + m) * x / ((a + m2) * (a + m2 + 1)),
		} {
			d = 1 + aa*d
			if math.Abs(d) < betaTiny {
				d = betaTiny
			}

			if c = 1 + aa/c; math.Abs(c) < betaTiny {
				c = betaTiny
			}

			d = 1 / d
			h *= d * c
		}

		if math.Abs(d*c-1) < betaEpsilon {
			break
		}
	}

	return h
}

func udfBetaCDF(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	f, ok := floatArgs(args)
	if !ok {
		return sqlNull(), nil
	}

	if f[0] <= 0 || f[1] <= 0 {
		return nil, errArg("a, b must be > 0")
	}

	if f[2] < 0 || f[2] > 1 {
		return nil, errArg("value must be in the interval [0, 1]")
	}

	return regIncBeta(f[0], f[1], f[2]), nil
}

func udfInverseBetaCDF(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	f, ok := floatArgs(args)
	if !ok {
		return sqlNull(), nil
	}

	if f[0] <= 0 || f[1] <= 0 {
		return nil, errArg("a, b must be > 0")
	}

	if f[2] < 0 || f[2] > 1 {
		return nil, errArg("p must be in the interval [0, 1]")
	}

	lo, hi := 0.0, 1.0
	for range bisectionSteps {
		mid := (lo + hi) / argsTwo
		if regIncBeta(f[0], f[1], mid) < f[2] {
			lo = mid
		} else {
			hi = mid
		}
	}

	return (lo + hi) / argsTwo, nil
}

const bisectionSteps = 200

func udfTCDF(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	f, ok := floatArgs(args)
	if !ok {
		return sqlNull(), nil
	}

	df, x := f[0], f[1]
	if df <= 0 {
		return nil, errArg("degrees of freedom must be > 0")
	}

	tail := halfProb * regIncBeta(df/argsTwo, halfProb, df/(df+x*x))
	if x > 0 {
		return 1 - tail, nil
	}

	return tail, nil
}

func udfTPDF(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	f, ok := floatArgs(args)
	if !ok {
		return sqlNull(), nil
	}

	df, x := f[0], f[1]
	if df <= 0 {
		return nil, errArg("degrees of freedom must be > 0")
	}

	a, _ := math.Lgamma((df + 1) / argsTwo)
	b, _ := math.Lgamma(df / argsTwo)

	return math.Exp(a-b-0.5*math.Log(df*math.Pi)) * math.Pow(1+x*x/df, -(df+1)/argsTwo), nil
}

func wilson(args []driver.Value, sign float64) (driver.Value, error) {
	succ, sok := toInt(args[0])
	trials, tok := toInt(args[1])
	z, zok := toFloatArg(args[argsTwo])

	if !sok || !tok || !zok {
		return sqlNull(), nil
	}

	switch {
	case trials < 1:
		return nil, errArg("number of trials must be positive")
	case succ < 0:
		return nil, errArg("number of successes must not be negative")
	case succ > trials:
		return nil, errArg("number of successes must not be larger than number of trials")
	case z < 0:
		return nil, errArg("z-score must not be negative")
	}

	n, p := float64(trials), float64(succ)/float64(trials)
	z2 := z * z

	return (p + z2/(argsTwoF*n) + sign*z*math.Sqrt(p*(1-p)/n+z2/(4*n*n))) / (1 + z2/n), nil
}

func udfWilsonLower(_ *fnCtx, args []driver.Value) (driver.Value, error) { return wilson(args, -1) }

func udfWilsonUpper(_ *fnCtx, args []driver.Value) (driver.Value, error) { return wilson(args, 1) }

func registerTrinoMoreFuncs() {
	registerScalar("hmac_md5", argsTwo, hmacFunc(newMD5))
	registerScalar("hmac_sha1", argsTwo, hmacFunc(newSHA1))
	registerScalar("hmac_sha256", argsTwo, hmacFunc(sha256.New))
	registerScalar("hmac_sha512", argsTwo, hmacFunc(sha512.New))
	registerScalar("to_base64url", 1, udfToBase64URL)
	registerScalar("from_base64url", 1, udfFromBase64URL)
	registerScalar("luhn_check", 1, udfLuhnCheck)
	registerScalar("soundex", 1, udfSoundex)
	registerScalar("regexp_position", -1, atLeastArgs(argsTwo, udfRegexpPosition))
	registerScalar("split_to_map", argsThree, udfSplitToMap)
	registerScalar("split_to_multimap", argsThree, udfSplitToMultimap)
	registerScalar("json_array_contains", argsTwo, udfJSONArrayContains)
	registerScalar("json_array_get", argsTwo, udfJSONArrayGet)
	registerScalar("is_json_scalar", 1, udfIsJSONScalar)
	registerScalar("map_entries", 1, udfMapEntries)
	registerScalar("map_from_entries", 1, udfMapFromEntries)
	registerScalar("multimap_from_entries", 1, udfMultimapFromEntries)
	registerScalar("map_concat", -1, atLeastArgs(argsTwo, udfMapConcat))
	registerScalar("array_histogram", 1, udfArrayHistogram)
	registerScalar("combinations", argsTwo, udfCombinations)
	registerScalar("ngrams", argsTwo, udfNgrams)
	registerScalar("dot_product", argsTwo, udfDotProduct)
	registerScalar("euclidean_distance", argsTwo, udfEuclideanDistance)
	registerScalar("cosine_distance", argsTwo, udfCosineDistance)
	registerScalar("cosine_similarity", argsTwo, udfCosineSimilarity)
	registerScalar("normal_cdf", argsThree, udfNormalCDF)
	registerScalar("inverse_normal_cdf", argsThree, udfInverseNormalCDF)
	registerScalar("beta_cdf", argsThree, udfBetaCDF)
	registerScalar("inverse_beta_cdf", argsThree, udfInverseBetaCDF)
	registerScalar("t_cdf", argsTwo, udfTCDF)
	registerScalar("t_pdf", argsTwo, udfTPDF)
	registerScalar("wilson_interval_lower", argsThree, udfWilsonLower)
	registerScalar("wilson_interval_upper", argsThree, udfWilsonUpper)
	registerScalar("current_timezone", 0, udfCurrentTimezone)
	registerNondeterministic("now", 0, udfNow)
	registerScalar("normalize", -1, atLeastArgs(1, udfNormalize))
	registerScalar("human_readable_seconds", 1, udfHumanReadableSeconds)
}

func udfCurrentTimezone(*fnCtx, []driver.Value) (driver.Value, error) { return "UTC", nil }

func udfHumanReadableSeconds(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	f, ok := toFloatArg(args[0])
	if !ok {
		return sqlNull(), nil
	}

	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, errArg("Invalid argument for human_readable_seconds: %v", f)
	}

	total := int64(math.Round(math.Abs(f)))

	units := []struct {
		name string
		secs int64
	}{{"week", secsPerWeek}, {unitDay, secsPerDay}, {unitHour, secsPerHour}, {unitMinute, secsPerMinute}, {unitSecond, 1}}

	var parts []string

	for _, u := range units {
		n := total / u.secs
		total %= u.secs

		if n == 0 && (u.secs != 1 || len(parts) > 0) {
			continue
		}

		label := u.name
		if n != 1 {
			label += "s"
		}

		parts = append(parts, strconv.FormatInt(n, 10)+" "+label)
	}

	return strings.Join(parts, ", "), nil
}

const (
	secsPerMinute = 60
	secsPerHour   = 3600
	secsPerDay    = 86400
	secsPerWeek   = 604800
)

func udfNow(*fnCtx, []driver.Value) (driver.Value, error) { return fmtTS(time.Now()), nil }

func udfNormalize(_ *fnCtx, args []driver.Value) (driver.Value, error) {
	s, ok := asString(args[0])
	if !ok {
		return sqlNull(), nil
	}

	form := norm.NFC

	if len(args) > 1 {
		name, nok := asString(args[1])
		if !nok {
			return sqlNull(), nil
		}

		switch strings.ToUpper(name) {
		case "NFC":
		case "NFD":
			form = norm.NFD
		case "NFKC":
			form = norm.NFKC
		case "NFKD":
			form = norm.NFKD
		default:
			return nil, errArg("Normalization form must be one of NFD, NFC, NFKD, NFKC: %s", name)
		}
	}

	return form.String(s), nil
}
