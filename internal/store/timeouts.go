package store

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// QueryTimeouts bounds database operations by type. Read covers SELECT-style
// queries, Write covers INSERT, UPDATE, DELETE, REFRESH and other mutations,
// Migration covers schema migrations, and Ping covers connection health checks.
// Non-positive fields fall back to their defaults.
type QueryTimeouts struct {
	Default   time.Duration
	Read      time.Duration
	Write     time.Duration
	Migration time.Duration
	Ping      time.Duration
}

// DefaultQueryTimeouts returns the timeouts used when none are configured.
func DefaultQueryTimeouts() QueryTimeouts {
	return QueryTimeouts{
		Default:   30 * time.Second,
		Read:      30 * time.Second,
		Write:     30 * time.Second,
		Migration: 5 * time.Minute,
		Ping:      5 * time.Second,
	}
}

func (t QueryTimeouts) normalized() QueryTimeouts {
	d := DefaultQueryTimeouts()
	if t.Default > 0 {
		d.Default = t.Default
	}
	if t.Read <= 0 {
		t.Read = d.Default
	}
	if t.Write <= 0 {
		t.Write = d.Default
	}
	if t.Migration <= 0 {
		t.Migration = d.Migration
	}
	if t.Ping <= 0 {
		t.Ping = d.Ping
	}
	if t.Default <= 0 {
		t.Default = d.Default
	}
	return t
}

type queryTypeKey struct{}

// queryType marks the kind of work a context belongs to, so statements such as
// advisory-lock SELECTs inside a migration still use the migration timeout.
type queryType int

const (
	queryTypeDefault queryType = iota
	queryTypeRead
	queryTypeWrite
	queryTypeMigration
)

func withQueryType(ctx context.Context, typ queryType) context.Context {
	return context.WithValue(ctx, queryTypeKey{}, typ)
}

type queryCancelKey struct{}

// queryTimeoutTracer applies the configured query timeout to every statement
// pgx runs. It inspects the SQL statement so reads and writes get their own
// bound without every caller having to remember to wrap its context.
type queryTimeoutTracer struct {
	timeouts QueryTimeouts
}

func (t queryTimeoutTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	timeout := t.timeoutFor(ctx, data.SQL)
	if timeout <= 0 {
		return ctx
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return ctx
	}
	qctx, cancel := context.WithTimeout(ctx, timeout)
	return context.WithValue(qctx, queryCancelKey{}, cancel)
}

func (t queryTimeoutTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if cancel, ok := ctx.Value(queryCancelKey{}).(context.CancelFunc); ok {
		cancel()
	}
}

func (t queryTimeoutTracer) timeoutFor(ctx context.Context, sql string) time.Duration {
	if typ, ok := ctx.Value(queryTypeKey{}).(queryType); ok {
		switch typ {
		case queryTypeRead:
			return t.timeouts.Read
		case queryTypeWrite:
			return t.timeouts.Write
		case queryTypeMigration:
			return t.timeouts.Migration
		}
	}
	if isReadSQL(sql) {
		return t.timeouts.Read
	}
	return t.timeouts.Write
}

// isReadSQL reports whether the statement is a read-only query. Anything else,
// including CTE writes and DDL, is treated as a write and gets the write bound.
func isReadSQL(sql string) bool {
	s := strings.TrimSpace(stripSQLComments(sql))
	upper := strings.ToUpper(s)
	for _, prefix := range []string{"SELECT", "SHOW", "EXPLAIN", "VALUES"} {
		if upper == prefix || strings.HasPrefix(upper, prefix+" ") ||
			strings.HasPrefix(upper, prefix+"\n") || strings.HasPrefix(upper, prefix+"\t") ||
			strings.HasPrefix(upper, prefix+"(") || strings.HasPrefix(upper, prefix+"\r") {
			return true
		}
	}
	return false
}

func stripSQLComments(sql string) string {
	for {
		sql = strings.TrimSpace(sql)
		switch {
		case strings.HasPrefix(sql, "--"):
			if i := strings.IndexByte(sql, '\n'); i >= 0 {
				sql = sql[i+1:]
			} else {
				return ""
			}
		case strings.HasPrefix(sql, "/*"):
			if i := strings.Index(sql[2:], "*/"); i >= 0 {
				sql = sql[2+i+2:]
			} else {
				return ""
			}
		default:
			return sql
		}
	}
}
