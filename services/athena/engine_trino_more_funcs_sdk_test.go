package athena_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSDK_TrinoDocumentedScalarFunctions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		sql  string
		want string
	}{
		{"hmac_md5", "SELECT hmac_md5(to_utf8('hello'), to_utf8('key'))", "04130747afca4d79e32e87cf2104f087"},
		{"hmac_sha1", "SELECT hmac_sha1(to_utf8('hello'), to_utf8('key'))", "b34ceac4516ff23a143e61d79d0fa7a4fbe5f266"},
		{
			"hmac_sha256", "SELECT hmac_sha256(to_utf8('hello'), to_utf8('key'))",
			"9307b3b915efb5171ff14d8cb55fbcc798c6c0ef1456d66ded1a6aa723a58b7b",
		},
		{
			"hmac_sha512", "SELECT hmac_sha512(to_utf8('hello'), to_utf8('key'))",
			"ff06ab36757777815c008d32c8e14a705b4e7bf310351a06a23b612dc4c7433e" +
				"7757d20525a5593b71020ea2ee162d2311b247e9855862b270122419652c0c92",
		},
		{"to_base64url", "SELECT to_base64url(to_utf8('hello?>'))", "aGVsbG8_Pg"},
		{"from_base64url", "SELECT from_utf8(from_base64url('aGVsbG8_Pg'))", "hello?>"},
		{"luhn valid", "SELECT luhn_check('79927398713')", "true"},
		{"luhn invalid", "SELECT luhn_check('79927398710')", "false"},
		{"luhn letters", "SELECT luhn_check('7992x398713')", "false"},
		{"soundex robert", "SELECT soundex('Robert')", "R163"},
		{"soundex tymczak", "SELECT soundex('Tymczak')", "T522"},
		{"soundex pfister", "SELECT soundex('Pfister')", "P236"},
		{"regexp_position", "SELECT regexp_position('abcabc', 'b')", "2"},
		{"regexp_position start", "SELECT regexp_position('abcabc', 'b', 3)", "5"},
		{"regexp_position occurrence", "SELECT regexp_position('abcabc', 'b', 1, 2)", "5"},
		{"regexp_position none", "SELECT regexp_position('abc', 'z')", "-1"},
		{"split_to_map", "SELECT split_to_map('a=1,b=2', ',', '=')", "{a=1, b=2}"},
		{"split_to_multimap", "SELECT split_to_multimap('a=1,a=2,b=3', ',', '=')", "{a=[1, 2], b=[3]}"},
		{"json_array_contains", "SELECT json_array_contains('[1, 2, 3]', 2)", "true"},
		{"json_array_contains miss", "SELECT json_array_contains('[1, 2, 3]', 9)", "false"},
		{"json_array_get", "SELECT json_array_get('[\"a\", \"b\"]', 1)", `"b"`},
		{"json_array_get negative", "SELECT json_array_get('[\"a\", \"b\"]', -1)", `"b"`},
		{"is_json_scalar", "SELECT is_json_scalar('1')", "true"},
		{"is_json_scalar array", "SELECT is_json_scalar('[1]')", "false"},
		{"map_entries", "SELECT map_entries(MAP(ARRAY['a', 'b'], ARRAY[1, 2]))", "[[a, 1], [b, 2]]"},
		{
			"map_from_entries", "SELECT map_from_entries(map_entries(MAP(ARRAY['a', 'b'], ARRAY[1, 2])))",
			"{a=1, b=2}",
		},
		{
			"multimap_from_entries",
			"SELECT multimap_from_entries(ARRAY[ARRAY['a', 1], ARRAY['a', 2], ARRAY['b', 3]])", "{a=[1, 2], b=[3]}",
		},
		{
			"map_concat", "SELECT map_concat(MAP(ARRAY['a'], ARRAY[1]), MAP(ARRAY['b'], ARRAY[2]))",
			"{a=1, b=2}",
		},
		{"array_histogram", "SELECT array_histogram(ARRAY['a', 'b', 'a'])", "{a=2, b=1}"},
		{"combinations", "SELECT combinations(ARRAY[1, 2, 3], 2)", "[[1, 2], [1, 3], [2, 3]]"},
		{"ngrams", "SELECT ngrams(ARRAY[1, 2, 3, 4], 2)", "[[1, 2], [2, 3], [3, 4]]"},
		{"ngrams short", "SELECT ngrams(ARRAY[1, 2], 3)", "[[1, 2]]"},
		{"dot_product", "SELECT dot_product(ARRAY[1, 2], ARRAY[3, 4])", "11.0"},
		{"euclidean_distance", "SELECT euclidean_distance(ARRAY[0, 0], ARRAY[3, 4])", "5.0"},
		{"cosine_distance", "SELECT cosine_distance(ARRAY[1, 0], ARRAY[0, 1])", "1.0"},
		{"cosine_similarity", "SELECT cosine_similarity(ARRAY[1, 0], ARRAY[1, 0])", "1.0"},
		{
			"cosine_similarity maps",
			"SELECT cosine_similarity(MAP(ARRAY['a'], ARRAY[1]), MAP(ARRAY['a'], ARRAY[2]))", "1.0",
		},
		{"normal_cdf", "SELECT normal_cdf(0, 1, 0)", "0.5"},
		{"inverse_normal_cdf", "SELECT round(inverse_normal_cdf(0, 1, 0.975), 4)", "1.96"},
		{"beta_cdf", "SELECT round(beta_cdf(3, 4, 0.5), 5)", "0.65625"},
		{"inverse_beta_cdf", "SELECT round(inverse_beta_cdf(3, 4, 0.65625), 4)", "0.5"},
		{"t_cdf", "SELECT t_cdf(10, 0)", "0.5"},
		{"t_cdf tail", "SELECT round(t_cdf(1, 1), 4)", "0.75"},
		{"t_pdf", "SELECT round(t_pdf(1, 0), 6)", "0.31831"},
		{"wilson lower", "SELECT round(wilson_interval_lower(1250, 1310, 1.96), 4)", "0.9415"},
		{"wilson upper", "SELECT round(wilson_interval_upper(1250, 1310, 1.96), 4)", "0.9643"},
		{"human_readable_seconds", "SELECT human_readable_seconds(96)", "1 minute, 36 seconds"},
		{"human_readable_seconds hour", "SELECT human_readable_seconds(3600)", "1 hour"},
		{"human_readable_seconds zero", "SELECT human_readable_seconds(0)", "0 seconds"},
		{
			"human_readable_seconds long", "SELECT human_readable_seconds(535333.9513888889)",
			"6 days, 4 hours, 42 minutes, 14 seconds",
		},
		{"current_timezone", "SELECT current_timezone()", "UTC"},
		{"normalize nfd", "SELECT length(normalize('\u00e9', 'NFD'))", "2"},
		{"normalize default", "SELECT length(normalize('e\u0301'))", "1"},
		{"now", "SELECT year(now()) >= 2026", "true"},
		{
			"regexp_position doc start 5",
			`SELECT regexp_position('I have 23 apples, 5 pears and 13 oranges', '\b\d+\b', 5)`, "8",
		},
		{
			"regexp_position doc start 12",
			`SELECT regexp_position('I have 23 apples, 5 pears and 13 oranges', '\b\d+\b', 12)`, "19",
		},
		{
			"regexp_position doc start 12 occurrence 2",
			`SELECT regexp_position('I have 23 apples, 5 pears and 13 oranges', '\b\d+\b', 12, 2)`, "31",
		},
		{
			"regexp_position doc occurrence 3 of 12",
			`SELECT regexp_position('I have 23 apples, 5 pears and 13 oranges', '\b\d+\b', 12, 3)`, "-1",
		},
		{"split_to_multimap doc", "SELECT split_to_multimap('a=1,b=2,a=3', ',', '=')", "{a=[1, 3], b=[2]}"},
		{"json_array_get doc nested", `SELECT json_array_get('["a", [3, 9], "c"]', 1)`, "[3,9]"},
		{"json_array_get doc negative", `SELECT json_array_get('["c", [3, 9], "a"]', -1)`, `"a"`},
		{"json_array_contains doc string", `SELECT json_array_contains('[1, 2, 3]', 4)`, "false"},
		{"is_json_scalar doc string", `SELECT is_json_scalar('"abc"')`, "true"},
		{"is_json_scalar doc null", `SELECT is_json_scalar('null')`, "true"},
		{"is_json_scalar doc object", `SELECT is_json_scalar('{"a": 1}')`, "false"},
		{"human_readable_seconds doc 3762", "SELECT human_readable_seconds(3762)", "1 hour, 2 minutes, 42 seconds"},
		{
			"human_readable_seconds doc weeks", "SELECT human_readable_seconds(56363463)",
			"93 weeks, 1 day, 8 hours, 31 minutes, 3 seconds",
		},
		{"ngrams doc 2", "SELECT ngrams(ARRAY['foo', 'bar', 'baz', 'foo'], 2)", "[[foo, bar], [bar, baz], [baz, foo]]"},
		{"ngrams doc 3", "SELECT ngrams(ARRAY['foo', 'bar', 'baz', 'foo'], 3)", "[[foo, bar, baz], [bar, baz, foo]]"},
		{"ngrams doc 5", "SELECT ngrams(ARRAY['foo', 'bar', 'baz', 'foo'], 5)", "[[foo, bar, baz, foo]]"},
		{"combinations doc 1", "SELECT combinations(ARRAY['foo', 'bar', 'baz'], 1)", "[[foo], [bar], [baz]]"},
		{
			"combinations doc 2", "SELECT combinations(ARRAY['foo', 'bar', 'baz'], 2)",
			"[[foo, bar], [foo, baz], [bar, baz]]",
		},
		{
			"combinations doc 3", "SELECT combinations(ARRAY['foo', 'bar', 'baz'], 3)",
			"[[foo, bar, baz]]",
		},
		{"combinations doc 4", "SELECT combinations(ARRAY['foo', 'bar', 'baz'], 4)", "[]"},
		{"cosine_similarity doc", "SELECT round(cosine_similarity(ARRAY[1, 2], ARRAY[3, 4]), 5)", "0.98387"},
		{"euclidean_distance doc", "SELECT euclidean_distance(ARRAY[1, 2], ARRAY[4, 6])", "5.0"},
		{"normal_cdf doc 1.96", "SELECT round(normal_cdf(0, 1, 1.96), 4)", "0.975"},
		{"normal_cdf doc mean", "SELECT normal_cdf(5, 2, 5)", "0.5"},
		{"inverse_normal_cdf doc median", "SELECT inverse_normal_cdf(5, 2, 0.5)", "5.0"},
		{"t_pdf doc symmetric", "SELECT t_pdf(3, 1) = t_pdf(3, -1)", "true"},
		{"beta_cdf doc bounds", "SELECT beta_cdf(2, 2, 0)", "0.0"},
		{"beta_cdf doc upper", "SELECT beta_cdf(2, 2, 1)", "1.0"},
		{"soundex doc ashcraft", "SELECT soundex('Ashcraft')", "A261"},
		{"luhn_check doc card", "SELECT luhn_check('4111111111111111')", "true"},
		{"hmac_md5 doc empty", "SELECT hmac_md5(to_utf8(''), to_utf8(''))", "74e6f7298a9c2d168935f58c001bad88"},
		{"normalize doc nfkc", "SELECT normalize('\uff21', 'NFKC')", "A"},
		{
			"map_concat doc overwrite", "SELECT map_concat(MAP(ARRAY['a'], ARRAY[1]), MAP(ARRAY['a'], ARRAY[9]))",
			"{a=9}",
		},
		{"to_base64url doc roundtrip", "SELECT to_base64url(from_base64url('SGVsbG8'))", "SGVsbG8"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, [][]string{{tc.want}}, sdkRun(t, docsClient(t), tc.sql).rows)
		})
	}
}

func TestSDK_TrinoDocumentedAggregates(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		sql  string
		want string
	}{
		{"map_union", "SELECT map_union(m) FROM docs", "{a=10, b=2}"},
		{"multimap_agg", "SELECT multimap_agg(g, x) FROM series", "{a=[1, 2, 3], b=[4, 12]}"},
		{"approx_most_frequent", "SELECT approx_most_frequent(2, g, 4) FROM series", "{a=3, b=2}"},
		{"numeric_histogram", "SELECT numeric_histogram(2, x) FROM series WHERE x < 10", "{1.5=2.0, 3.5=2.0}"},
		{"map_union empty", "SELECT map_union(m) FROM docs WHERE 1 = 0", ""},
		{"multimap_agg empty", "SELECT multimap_agg(g, x) FROM series WHERE x > 100", ""},
		{"approx_most_frequent empty", "SELECT approx_most_frequent(2, g, 4) FROM series WHERE x > 100", ""},
		{"numeric_histogram empty", "SELECT numeric_histogram(2, x) FROM series WHERE x > 100", ""},
		{
			"numeric_histogram weighted", "SELECT numeric_histogram(2, x, 2) FROM series WHERE x < 10",
			"{1.5=4.0, 3.5=4.0}",
		},
		{"approx_most_frequent one bucket", "SELECT approx_most_frequent(1, g, 4) FROM series", "{a=3}"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			client := seriesClient(t)
			if strings.HasPrefix(tc.name, "map_union") {
				client = docsClient(t)
			}

			assert.Equal(t, [][]string{{tc.want}}, sdkRun(t, client, tc.sql).rows)
		})
	}
}

func TestSDK_TrinoAggregateResultTypes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		sql   string
		types []string
		rows  [][]string
	}{
		{
			"zero rows",
			"SELECT bitwise_and_agg(x), skewness(x), kurtosis(x), regr_slope(y, x), stddev(x) " +
				"FROM series WHERE x > 100",
			[]string{"bigint", "double", "double", "double", "double"}, [][]string{{"", "", "", "", ""}},
		},
		{"nan type", "SELECT nan()", []string{"double"}, [][]string{{"NaN"}}},
		{
			"zero variance", "SELECT skewness(1), kurtosis(1) FROM series",
			[]string{"double", "double"}, [][]string{{"NaN", "NaN"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := sdkRun(t, seriesClient(t), tc.sql)
			assert.Equal(t, tc.types, got.types)
			assert.Equal(t, tc.rows, got.rows)
		})
	}
}
