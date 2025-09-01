package cast

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hamba/avro/v2"
)

// Options — basic options for soft coercion
type Options struct {
	NumbersFromStrings  bool   // "200" -> 200/long/double
	BooleansFromStrings bool   // "true"/"false" -> bool
	ParseISOTimestamps  bool   // ISO-8601 -> epoch ms/micros (when field is long with logical type)
	EmptyStringAsNull   bool   // "" -> null (in union with null)
	OnError             string // "fail" | "null" | "drop_field"
}

// ToSchema — main function to coerce JSON representation (map[string]any/[]any/…) to schema
func ToSchema(v any, s avro.Schema, o Options) (any, error) {
	switch sch := s.(type) {
	case *avro.RecordSchema:
		m, ok := v.(map[string]any)
		if !ok {
			return onErr(o, fmt.Errorf("record expects object, got %T", v), nil)
		}
		out := map[string]any{}

		// Build a set of field names from the schema
		fieldSet := make(map[string]struct{}, len(sch.Fields()))
		for _, f := range sch.Fields() {
			fieldSet[f.Name()] = struct{}{}
			raw, exists := m[f.Name()]
			if !exists {
				out[f.Name()] = nil
				continue
			}
			cv, err := ToSchema(raw, f.Type(), o)
			if err != nil {
				return onErr(o, fmt.Errorf("field %q: %w", f.Name(), err), nil)
			}
			out[f.Name()] = cv
		}
		// Add extra fields as-is (permissive)
		for k, val := range m {
			if _, known := fieldSet[k]; !known {
				out[k] = val
			}
		}
		return out, nil

	case *avro.ArraySchema:
		arr, ok := v.([]any)
		if !ok {
			return onErr(o, fmt.Errorf("array expects []any, got %T", v), []any{})
		}
		out := make([]any, 0, len(arr))
		for i := range arr {
			cv, err := ToSchema(arr[i], sch.Items(), o)
			if err != nil {
				return onErr(o, fmt.Errorf("array[%d]: %w", i, err), out)
			}
			out = append(out, cv)
		}
		return out, nil

	case *avro.MapSchema:
		m, ok := v.(map[string]any)
		if !ok {
			return onErr(o, fmt.Errorf("map expects object, got %T", v), map[string]any{})
		}
		out := map[string]any{}
		for k, val := range m {
			cv, err := ToSchema(val, sch.Values(), o)
			if err != nil {
				return onErr(o, fmt.Errorf("map[%s]: %w", k, err), out)
			}
			out[k] = cv
		}
		return out, nil

	case *avro.UnionSchema:
		// prioritize non-null branches
		var firstErr error
		var hasNull bool
		for _, br := range sch.Types() {
			if br.Type() == avro.Null {
				hasNull = true
				continue
			}
			if cv, err := ToSchema(v, br, o); err == nil {
				return cv, nil
			} else if firstErr == nil {
				firstErr = err
			}
		}
		// empty string as null
		if o.EmptyStringAsNull {
			if s, ok := v.(string); ok && s == "" && hasNull {
				return nil, nil
			}
		}
		if v == nil && hasNull {
			return nil, nil
		}
		if firstErr == nil {
			firstErr = fmt.Errorf("no union branch matched")
		}
		return onErr(o, firstErr, nil)

	case *avro.PrimitiveSchema:
		switch sch.Type() {
		case avro.Null:
			return nil, nil
		case avro.Boolean:
			return toBool(v, o)
		case avro.Int:
			x, err := toLong(v, o)
			if err != nil || x == nil {
				return x, err
			}
			xx := *x
			// int32 bounds
			if xx > int64(int32(^uint32(0)>>1)) || xx < int64(^int32(^uint32(0)>>1)) {
				return onErr(o, fmt.Errorf("int overflow: %d", xx), nil)
			}
			return int32(xx), nil

		case avro.Long:
			// Logical() → avro.LogicalSchema (without Name()).
			// Detect by type name, e.g. "*avro.TimestampMillisSchema".
			if ls := sch.Logical(); ls != nil {
				tname := fmt.Sprintf("%T", ls)
				switch {
				case strings.Contains(tname, "TimestampMillis"):
					return toTimestampMillis(v, o)
				case strings.Contains(tname, "TimestampMicros"):
					return toTimestampMicros(v, o)
				case strings.Contains(tname, "Date"),
					strings.Contains(tname, "TimeMillis"),
					strings.Contains(tname, "TimeMicros"):
					// minimal: keep as long
					return toLong(v, o)
				default:
					// unknown logical — treat as regular long
					return toLong(v, o)
				}
			}
			return toLong(v, o)

		case avro.Float:
			return toFloat(v, o)
		case avro.Double:
			return toDouble(v, o)
		case avro.String:
			return toString(v)
		case avro.Bytes:
			// minimal: []byte or string -> []byte (decimal not handled yet)
			switch t := v.(type) {
			case []byte:
				return t, nil
			case string:
				return []byte(t), nil
			case nil:
				return nil, nil
			default:
				return onErr(o, fmt.Errorf("bytes expects []byte|string, got %T", v), nil)
			}
		default:
			return onErr(o, fmt.Errorf("unsupported primitive: %v", sch.Type()), nil)
		}

	default:
		return onErr(o, fmt.Errorf("unsupported schema kind: %T", s), nil)
	}
}

func onErr(o Options, err error, fallback any) (any, error) {
	switch o.OnError {
	case "null":
		return nil, nil
	case "drop_field":
		return fallback, nil
	default:
		return nil, err
	}
}

func toString(v any) (any, error) {
	switch t := v.(type) {
	case string:
		return t, nil
	case nil:
		return nil, nil
	default:
		// careful: json.Marshal → string (so map/array do not break)
		b, _ := json.Marshal(t)
		return string(b), nil
	}
}

func toBool(v any, o Options) (any, error) {
	switch t := v.(type) {
	case bool:
		return t, nil
	case string:
		if !o.BooleansFromStrings {
			return nil, fmt.Errorf("string->bool disabled")
		}
		switch t {
		case "true", "1", "yes", "y", "on":
			return true, nil
		case "false", "0", "no", "n", "off":
			return false, nil
		case "":
			if o.EmptyStringAsNull {
				return nil, nil
			}
		}
		return nil, fmt.Errorf("cannot parse bool from %q", t)
	case float64:
		return t != 0, nil
	case int, int32, int64:
		return toInt64(t) != 0, nil
	case nil:
		return nil, nil
	default:
		return nil, fmt.Errorf("cannot coerce %T to bool", v)
	}
}

func toLong(v any, o Options) (*int64, error) {
	switch t := v.(type) {
	case float64:
		x := int64(t)
		return &x, nil
	case int:
		x := int64(t)
		return &x, nil
	case int32:
		x := int64(t)
		return &x, nil
	case int64:
		return &t, nil
	case string:
		if !o.NumbersFromStrings {
			return nil, fmt.Errorf("string->number disabled")
		}
		if t == "" && o.EmptyStringAsNull {
			return nil, nil
		}
		x, err := strconv.ParseInt(t, 10, 64)
		if err != nil {
			return nil, err
		}
		return &x, nil
	case nil:
		return nil, nil
	default:
		return nil, fmt.Errorf("cannot coerce %T to long", v)
	}
}

func toFloat(v any, o Options) (any, error) {
	switch t := v.(type) {
	case float64:
		return float32(t), nil
	case string:
		if !o.NumbersFromStrings {
			return nil, fmt.Errorf("string->number disabled")
		}
		if t == "" && o.EmptyStringAsNull {
			return nil, nil
		}
		f, err := strconv.ParseFloat(t, 32)
		if err != nil {
			return nil, err
		}
		return float32(f), nil
	case int, int32, int64:
		return float32(toInt64(t)), nil
	case nil:
		return nil, nil
	default:
		return nil, fmt.Errorf("cannot coerce %T to float", v)
	}
}

func toDouble(v any, o Options) (any, error) {
	switch t := v.(type) {
	case float64:
		return t, nil
	case string:
		if !o.NumbersFromStrings {
			return nil, fmt.Errorf("string->number disabled")
		}
		if t == "" && o.EmptyStringAsNull {
			return nil, nil
		}
		f, err := strconv.ParseFloat(t, 64)
		if err != nil {
			return nil, err
		}
		return f, nil
	case int, int32, int64:
		return float64(toInt64(t)), nil
	case nil:
		return nil, nil
	default:
		return nil, fmt.Errorf("cannot coerce %T to double", v)
	}
}

func toTimestampMillis(v any, o Options) (any, error) {
	// allow int64 (epoch ms) or ISO string
	if x, err := toLong(v, o); err == nil && x != nil {
		return *x, nil
	}
	if s, ok := v.(string); ok && o.ParseISOTimestamps {
		if s == "" && o.EmptyStringAsNull {
			return nil, nil
		}
		if ts, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return ts.UnixMilli(), nil
		}
		if ts, err := time.Parse(time.RFC3339, s); err == nil {
			return ts.UnixMilli(), nil
		}
		// try numeric string as ms/seconds
		if x, err := strconv.ParseInt(s, 10, 64); err == nil {
			if x > 1_000_000_000_000 {
				return x, nil // already ms
			}
			return time.Unix(x, 0).UnixMilli(), nil
		}
		return nil, fmt.Errorf("cannot parse timestamp-millis from %q", s)
	}
	return nil, fmt.Errorf("cannot coerce %T to timestamp-millis", v)
}

func toTimestampMicros(v any, o Options) (any, error) {
	// allow int64 (epoch micros) or ISO string
	if x, err := toLong(v, o); err == nil && x != nil {
		return *x, nil
	}
	if s, ok := v.(string); ok && o.ParseISOTimestamps {
		if s == "" && o.EmptyStringAsNull {
			return nil, nil
		}
		if ts, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return ts.UnixMicro(), nil
		}
		if ts, err := time.Parse(time.RFC3339, s); err == nil {
			return ts.UnixMicro(), nil
		}
		// try numeric string as micros/seconds
		if x, err := strconv.ParseInt(s, 10, 64); err == nil {
			if x > 1_000_000_000_000 { // very rough, but sufficient
				return x, nil
			}
			return time.Unix(x, 0).UnixMicro(), nil
		}
		return nil, fmt.Errorf("cannot parse timestamp-micros from %q", s)
	}
	return nil, fmt.Errorf("cannot coerce %T to timestamp-micros", v)
}

func toInt64(v any) int64 {
	switch t := v.(type) {
	case int:
		return int64(t)
	case int32:
		return int64(t)
	case int64:
		return t
	default:
		return 0
	}
}
