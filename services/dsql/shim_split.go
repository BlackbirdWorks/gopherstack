package dsql

import (
	"regexp"
	"strings"
)

// splitStatements cuts a simple-query string at semicolons outside quotes, dollar quotes and comments.
func splitStatements(sql string) []string {
	var (
		out   []string
		start int
	)

	for i := 0; i < len(sql); {
		switch c := sql[i]; {
		case c == ';':
			out = appendStatement(out, sql[start:i])
			i++
			start = i
		case c == '\'':
			i = skipQuoted(sql, i, '\'', i > 0 && (sql[i-1] == 'e' || sql[i-1] == 'E'))
		case c == '"':
			i = skipQuoted(sql, i, '"', false)
		case c == '$':
			i = skipDollar(sql, i)
		case c == '-' && strings.HasPrefix(sql[i:], "--"):
			i = skipLine(sql, i)
		case c == '/' && strings.HasPrefix(sql[i:], "/*"):
			i = skipBlock(sql, i)
		default:
			i++
		}
	}

	return appendStatement(out, sql[start:])
}

func appendStatement(out []string, s string) []string {
	if s = strings.TrimSpace(skipLeading(s)); s == "" {
		return out
	}

	return append(out, s)
}

func skipQuoted(sql string, i int, q byte, backslash bool) int {
	for i++; i < len(sql); i++ {
		switch {
		case backslash && sql[i] == '\\':
			i++
		case sql[i] == q:
			if i+1 < len(sql) && sql[i+1] == q {
				i++

				continue
			}

			return i + 1
		}
	}

	return len(sql)
}

func skipDollar(sql string, i int) int {
	end := strings.IndexByte(sql[i+1:], '$')
	if end < 0 {
		return i + 1
	}

	tag := sql[i : i+end+2]
	if strings.ContainsAny(tag[1:len(tag)-1], " \t\r\n") {
		return i + 1
	}

	endTag := strings.Index(sql[i+len(tag):], tag)
	if endTag < 0 {
		return len(sql)
	}

	return i + len(tag) + endTag + len(tag)
}

func skipLine(sql string, i int) int {
	if n := strings.IndexByte(sql[i:], '\n'); n >= 0 {
		return i + n + 1
	}

	return len(sql)
}

func skipBlock(sql string, i int) int {
	depth := 0

	for i < len(sql) {
		switch {
		case strings.HasPrefix(sql[i:], "/*"):
			depth++
			i += 2
		case strings.HasPrefix(sql[i:], "*/"):
			depth--
			i += 2

			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}

	return len(sql)
}

var (
	doBlockRE  = regexp.MustCompile(`(?is)^do\s+(language\s+\S+\s+)?(\$|')`)
	executeRE  = regexp.MustCompile(`(?is)\bexecute\s+('(?:[^']|'')*')`)
	blockLeadR = regexp.MustCompile(`(?is)^(begin|declare\b.*?\bbegin|then|else|loop)\s+`)
)

// doBlockBody returns the code of a DO statement.
func doBlockBody(stmt string) (string, bool) {
	m := doBlockRE.FindStringSubmatchIndex(stmt)
	if m == nil {
		return "", false
	}

	i := m[len(m)-1] - 1
	if stmt[i] == '\'' {
		end := skipQuoted(stmt, i, '\'', false)

		return strings.ReplaceAll(stmt[i+1:end-1], "''", "'"), true
	}

	end := skipDollar(stmt, i)
	tag := stmt[i : strings.IndexByte(stmt[i+1:], '$')+i+2]
	if end <= i+len(tag) {
		return "", false
	}

	return stmt[i+len(tag) : end-len(tag)], true
}

// innerStatements lists the statements of a PL/pgSQL body, including SQL passed to EXECUTE as a literal.
func innerStatements(body string) []string {
	var out []string

	for _, st := range splitStatements(body) {
		for blockLeadR.MatchString(st) {
			st = blockLeadR.ReplaceAllString(st, "")
		}

		out = append(out, st)

		for _, m := range executeRE.FindAllStringSubmatch(st, -1) {
			lit := strings.ReplaceAll(m[1][1:len(m[1])-1], "''", "'")
			out = append(out, splitStatements(lit)...)
		}
	}

	return out
}
