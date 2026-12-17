package postgresql

import "context"

const traceIDContextKey = "trace-id"
const rootTraceIDContextKey = "root-trace-id"

func traceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v := ctx.Value(traceIDContextKey); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func rootTraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v := ctx.Value(rootTraceIDContextKey); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

// traceAttrs returns the trace ids of ctx as log attributes (keys trace_id / root_trace_id), followed by extra.
func traceAttrs(ctx context.Context, extra ...any) []any {
	attrs := make([]any, 0, len(extra)+4)
	attrs = append(attrs, extra...)
	if id := traceIDFromContext(ctx); id != "" {
		attrs = append(attrs, "trace_id", id)
	}
	if id := rootTraceIDFromContext(ctx); id != "" {
		attrs = append(attrs, "root_trace_id", id)
	}
	return attrs
}
