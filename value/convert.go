// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package value

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ErrKind is matched by every error a typed extractor returns when the value
// has another kind than the one asked for.
var ErrKind = errors.New("value: unexpected kind")

// ErrMissing is matched by the error [Field] returns when the struct has no
// member of the requested name.
var ErrMissing = errors.New("value: struct member missing")

// ErrUnrepresentable is matched by the error [Of] returns for a Go value the
// model cannot carry (an integer outside int32, a non-finite float, a type
// without a mapping).
var ErrUnrepresentable = errors.New("value: not representable")

// AsInt returns an [Int] as an int.
func AsInt(v Value) (int, error) {
	i, ok := v.(Int)
	if !ok {
		return 0, kindError(v, KindInt)
	}
	return int(i), nil
}

// AsBool returns a [Bool] as a bool.
func AsBool(v Value) (bool, error) {
	b, ok := v.(Bool)
	if !ok {
		return false, kindError(v, KindBool)
	}
	return bool(b), nil
}

// AsString returns a [String] as a string.
func AsString(v Value) (string, error) {
	s, ok := v.(String)
	if !ok {
		return "", kindError(v, KindString)
	}
	return string(s), nil
}

// AsDouble returns a [Double] as a float64.
func AsDouble(v Value) (float64, error) {
	d, ok := v.(Double)
	if !ok {
		return 0, kindError(v, KindDouble)
	}
	return float64(d), nil
}

// AsNumber returns an [Int] or a [Double] as a float64. Interface processes
// do not agree on the kind of a numeric value (a FLOAT parameter can arrive
// as an integer), so a caller that wants a number accepts both.
func AsNumber(v Value) (float64, error) {
	switch x := v.(type) {
	case Int:
		return float64(x), nil
	case Double:
		return float64(x), nil
	default:
		return 0, kindError(v, KindDouble)
	}
}

// AsTime returns a [DateTime] as a time.Time.
func AsTime(v Value) (time.Time, error) {
	t, ok := v.(DateTime)
	if !ok {
		return time.Time{}, kindError(v, KindDateTime)
	}
	return time.Time(t), nil
}

// AsBytes returns a [Base64] as a byte slice.
func AsBytes(v Value) ([]byte, error) {
	b, ok := v.(Base64)
	if !ok {
		return nil, kindError(v, KindBase64)
	}
	return []byte(b), nil
}

// AsStruct returns a [Struct].
func AsStruct(v Value) (Struct, error) {
	s, ok := v.(Struct)
	if !ok {
		return Struct{}, kindError(v, KindStruct)
	}
	return s, nil
}

// AsArray returns an [Array].
func AsArray(v Value) (Array, error) {
	a, ok := v.(Array)
	if !ok {
		return nil, kindError(v, KindArray)
	}
	return a, nil
}

// AsStrings returns an [Array] of [String] values as a string slice, the
// most common shape on the wire (listMethods, paramset names, addresses).
func AsStrings(v Value) ([]string, error) {
	arr, err := AsArray(v)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(arr))
	for i, e := range arr {
		s, err := AsString(e)
		if err != nil {
			return nil, fmt.Errorf("array element %d: %w", i, err)
		}
		out[i] = s
	}
	return out, nil
}

// Field returns the struct member name of v as the concrete type T.
func Field[T Value](v Value, name string) (T, error) {
	var zero T
	s, err := AsStruct(v)
	if err != nil {
		return zero, err
	}
	raw, ok := s.Get(name)
	if !ok {
		return zero, fmt.Errorf("%w: %q", ErrMissing, name)
	}
	typed, ok := raw.(T)
	if !ok {
		return zero, fmt.Errorf("member %q: %w", name, kindError(raw, zero.Kind()))
	}
	return typed, nil
}

func kindError(v Value, want Kind) error {
	if v == nil {
		return fmt.Errorf("%w: want %s, got no value", ErrKind, want)
	}
	return fmt.Errorf("%w: want %s, got %s", ErrKind, want, v.Kind())
}

// Of converts a Go value to a [Value]. It accepts a Value unchanged, nil,
// bool, every integer type within the int32 range, float32 and float64
// (finite), string, time.Time, []byte, and slices, arrays and string-keyed
// maps of those, recursively. Map members are emitted in sorted key order
// so that the result is deterministic.
//
// The parameter is any because Of is the bridge from arbitrary Go data to
// the closed model; every accepted shape is listed above.
func Of(x any) (Value, error) {
	switch v := x.(type) {
	case Value:
		return v, nil
	case nil:
		return Nil{}, nil
	case bool:
		return Bool(v), nil
	case string:
		return String(v), nil
	case []byte:
		return Base64(slices.Clone(v)), nil
	case time.Time:
		return DateTime(v), nil
	case float64:
		return double(v)
	case float32:
		return double(float64(v))
	case int:
		return intOf(int64(v))
	case int8:
		return Int(v), nil
	case int16:
		return Int(v), nil
	case int32:
		return Int(v), nil
	case int64:
		return intOf(v)
	case uint:
		return uintOf(uint64(v))
	case uint8:
		return Int(v), nil
	case uint16:
		return Int(v), nil
	case uint32:
		return uintOf(uint64(v))
	case uint64:
		return uintOf(v)
	case []any:
		return arrayOf(len(v), func(i int) any { return v[i] })
	case []string:
		return arrayOf(len(v), func(i int) any { return v[i] })
	case map[string]any:
		return structOf(v)
	}
	return reflectOf(x)
}

func double(f float64) (Value, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, fmt.Errorf("%w: non-finite double %v", ErrUnrepresentable, f)
	}
	return Double(f), nil
}

func intOf(i int64) (Value, error) {
	if i < math.MinInt32 || i > math.MaxInt32 {
		return nil, fmt.Errorf("%w: integer %d outside int32", ErrUnrepresentable, i)
	}
	return Int(i), nil
}

func uintOf(u uint64) (Value, error) {
	if u > math.MaxInt32 {
		return nil, fmt.Errorf("%w: integer %d outside int32", ErrUnrepresentable, u)
	}
	return Int(u), nil
}

func arrayOf(n int, at func(int) any) (Value, error) {
	out := make(Array, n)
	for i := range n {
		v, err := Of(at(i))
		if err != nil {
			return nil, fmt.Errorf("element %d: %w", i, err)
		}
		out[i] = v
	}
	return out, nil
}

func structOf(m map[string]any) (Value, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := Struct{Members: make([]Member, 0, len(keys))}
	for _, k := range keys {
		v, err := Of(m[k])
		if err != nil {
			return nil, fmt.Errorf("member %q: %w", k, err)
		}
		out.Members = append(out.Members, Member{Name: k, Value: v})
	}
	return out, nil
}

// reflectOf covers the typed slices and maps the type switch in [Of] does
// not list, such as []int or map[string]float64.
func reflectOf(x any) (Value, error) {
	rv := reflect.ValueOf(x)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		return arrayOf(rv.Len(), func(i int) any { return rv.Index(i).Interface() })
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			break
		}
		m := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			m[iter.Key().String()] = iter.Value().Interface()
		}
		return structOf(m)
	case reflect.Pointer:
		if rv.IsNil() {
			return Nil{}, nil
		}
		return Of(rv.Elem().Interface())
	default:
	}
	return nil, fmt.Errorf("%w: Go type %T", ErrUnrepresentable, x)
}

// Go converts a [Value] to plain Go data: nil, int, bool, string, float64,
// time.Time, []byte, map[string]any and []any. It is the inverse of [Of] for
// those types, with one loss: a struct's member order does not survive the
// map.
//
// The result is any because it is the bridge from the closed model to
// arbitrary Go data; every produced type is listed above.
func Go(v Value) any {
	switch x := v.(type) {
	case nil, Nil:
		return nil
	case Int:
		return int(x)
	case Bool:
		return bool(x)
	case String:
		return string(x)
	case Double:
		return float64(x)
	case DateTime:
		return time.Time(x)
	case Base64:
		return []byte(x)
	case Struct:
		out := make(map[string]any, len(x.Members))
		for _, m := range x.Members {
			if _, dup := out[m.Name]; !dup {
				out[m.Name] = Go(m.Value)
			}
		}
		return out
	case Array:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = Go(e)
		}
		return out
	}
	return nil
}

// Format renders v in a compact debug form. The form is for logs and test
// failure messages; it is not a stable serialisation.
func Format(v Value) string {
	var b strings.Builder
	format(&b, v)
	return b.String()
}

func format(b *strings.Builder, v Value) {
	switch x := v.(type) {
	case nil:
		b.WriteString("<none>")
	case Nil:
		b.WriteString("nil")
	case Int:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case Bool:
		b.WriteString(strconv.FormatBool(bool(x)))
	case String:
		b.WriteString(strconv.Quote(string(x)))
	case Double:
		b.WriteString(strconv.FormatFloat(float64(x), 'g', -1, 64))
	case DateTime:
		b.WriteString(time.Time(x).UTC().Format(time.RFC3339))
	case Base64:
		b.WriteString(base64.StdEncoding.EncodeToString(x))
	case Struct:
		b.WriteByte('{')
		for i, m := range x.Members {
			if i > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(m.Name)
			b.WriteByte(':')
			format(b, m.Value)
		}
		b.WriteByte('}')
	case Array:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(' ')
			}
			format(b, e)
		}
		b.WriteByte(']')
	}
}
