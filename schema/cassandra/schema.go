// Package cassandraschema embeds the CQL table definitions.
package cassandraschema

import (
	_ "embed"
	"strings"
)

//go:embed 001_tables.cql
var tables string

// Statements returns the table DDL statements, without comments.
func Statements() []string {
	var b strings.Builder
	for _, line := range strings.Split(tables, "\n") {
		if t := strings.TrimSpace(line); t != "" && !strings.HasPrefix(t, "--") {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}
	var out []string
	for _, stmt := range strings.Split(b.String(), ";") {
		if s := strings.TrimSpace(stmt); s != "" {
			out = append(out, s)
		}
	}
	return out
}
