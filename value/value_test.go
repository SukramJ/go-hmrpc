// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package value_test

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/value"
)

func TestKindNames(t *testing.T) {
	want := map[value.Kind]string{
		value.KindNil: "nil", value.KindInt: "int", value.KindBool: "boolean",
		value.KindString: "string", value.KindDouble: "double",
		value.KindDateTime: "dateTime.iso8601", value.KindBase64: "base64",
		value.KindStruct: "struct", value.KindArray: "array", value.Kind(99): "unknown",
	}
	for k, s := range want {
		if k.String() != s {
			t.Errorf("Kind(%d).String() = %q, want %q", int(k), k.String(), s)
		}
	}
}

func TestEveryTypeReportsItsKind(t *testing.T) {
	cases := []struct {
		v    value.Value
		kind value.Kind
	}{
		{value.Nil{}, value.KindNil},
		{value.Int(1), value.KindInt},
		{value.Bool(true), value.KindBool},
		{value.String("x"), value.KindString},
		{value.Double(1.5), value.KindDouble},
		{value.DateTime{}, value.KindDateTime},
		{value.Base64{1}, value.KindBase64},
		{value.Struct{}, value.KindStruct},
		{value.Array{}, value.KindArray},
	}
	for _, tc := range cases {
		if tc.v.Kind() != tc.kind {
			t.Errorf("%T.Kind() = %v, want %v", tc.v, tc.v.Kind(), tc.kind)
		}
	}
}

// TestStructGetIsCaseSensitive pins exact member-name matching: the
// interface processes send VALUE and value as different keys.
func TestStructGetIsCaseSensitive(t *testing.T) {
	s := value.Struct{Members: []value.Member{{Name: "VALUE", Value: value.Int(1)}}}
	if _, ok := s.Get("value"); ok {
		t.Fatal("Get(value) found member VALUE")
	}
	if v, ok := s.Get("VALUE"); !ok || v != value.Int(1) {
		t.Fatalf("Get(VALUE) = %v, %v", v, ok)
	}
}

func TestStructGetSetMap(t *testing.T) {
	s := value.Struct{Members: []value.Member{
		{Name: "A", Value: value.Int(1)},
		{Name: "B", Value: value.String("b")},
		{Name: "A", Value: value.Int(2)},
	}}
	if v, ok := s.Get("A"); !ok || v != value.Int(1) {
		t.Fatalf("Get(A) = %v, %v; want the first member", v, ok)
	}
	if _, ok := s.Get("missing"); ok {
		t.Fatal("Get(missing) found a member")
	}
	s.Set("B", value.Bool(true))
	s.Set("C", value.Double(3))
	if v, _ := s.Get("B"); v != value.Bool(true) {
		t.Fatalf("Set did not replace B: %v", v)
	}
	if len(s.Members) != 4 || s.Members[3].Name != "C" {
		t.Fatalf("Set did not append C in order: %+v", s.Members)
	}
	m := s.Map()
	if len(m) != 3 || m["A"] != value.Int(1) {
		t.Fatalf("Map() = %v", m)
	}
}

func TestExtractors(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if i, err := value.AsInt(value.Int(-7)); err != nil || i != -7 {
		t.Errorf("AsInt = %v, %v", i, err)
	}
	if b, err := value.AsBool(value.Bool(true)); err != nil || !b {
		t.Errorf("AsBool = %v, %v", b, err)
	}
	if s, err := value.AsString(value.String("x")); err != nil || s != "x" {
		t.Errorf("AsString = %v, %v", s, err)
	}
	if d, err := value.AsDouble(value.Double(0.5)); err != nil || d != 0.5 {
		t.Errorf("AsDouble = %v, %v", d, err)
	}
	if n, err := value.AsNumber(value.Int(3)); err != nil || n != 3 {
		t.Errorf("AsNumber(Int) = %v, %v", n, err)
	}
	if n, err := value.AsNumber(value.Double(2.5)); err != nil || n != 2.5 {
		t.Errorf("AsNumber(Double) = %v, %v", n, err)
	}
	if tm, err := value.AsTime(value.DateTime(now)); err != nil || !tm.Equal(now) {
		t.Errorf("AsTime = %v, %v", tm, err)
	}
	if by, err := value.AsBytes(value.Base64{1, 2}); err != nil || len(by) != 2 {
		t.Errorf("AsBytes = %v, %v", by, err)
	}
	if _, err := value.AsStruct(value.Struct{}); err != nil {
		t.Errorf("AsStruct: %v", err)
	}
	if _, err := value.AsArray(value.Array{}); err != nil {
		t.Errorf("AsArray: %v", err)
	}
	if ss, err := value.AsStrings(value.Array{value.String("a"), value.String("b")}); err != nil || !reflect.DeepEqual(ss, []string{"a", "b"}) {
		t.Errorf("AsStrings = %v, %v", ss, err)
	}
	if value.DateTime(now).Time() != now {
		t.Error("DateTime.Time lost the instant")
	}
}

func TestExtractorsRejectOtherKinds(t *testing.T) {
	checks := []func() error{
		func() error { _, err := value.AsInt(value.String("1")); return err },
		func() error { _, err := value.AsBool(value.Int(1)); return err },
		func() error { _, err := value.AsString(nil); return err },
		func() error { _, err := value.AsDouble(value.Int(1)); return err },
		func() error { _, err := value.AsNumber(value.String("1")); return err },
		func() error { _, err := value.AsTime(value.String("t")); return err },
		func() error { _, err := value.AsBytes(value.String("b")); return err },
		func() error { _, err := value.AsStruct(value.Array{}); return err },
		func() error { _, err := value.AsArray(value.Struct{}); return err },
		func() error { _, err := value.AsStrings(value.String("x")); return err },
		func() error { _, err := value.AsStrings(value.Array{value.Int(1)}); return err },
	}
	for i, check := range checks {
		if err := check(); !errors.Is(err, value.ErrKind) {
			t.Errorf("check %d: err = %v, want ErrKind", i, err)
		}
	}
}

func TestField(t *testing.T) {
	s := value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String("ABC:1")}}}
	got, err := value.Field[value.String](s, "ADDRESS")
	if err != nil || got != "ABC:1" {
		t.Fatalf("Field = %v, %v", got, err)
	}
	if _, err := value.Field[value.String](s, "TYPE"); !errors.Is(err, value.ErrMissing) {
		t.Fatalf("missing member: err = %v", err)
	}
	if _, err := value.Field[value.Int](s, "ADDRESS"); !errors.Is(err, value.ErrKind) {
		t.Fatalf("wrong kind: err = %v", err)
	}
	if _, err := value.Field[value.String](value.Int(1), "ADDRESS"); !errors.Is(err, value.ErrKind) {
		t.Fatalf("not a struct: err = %v", err)
	}
	if v, err := value.Field[value.Value](s, "ADDRESS"); err != nil || v != value.String("ABC:1") {
		t.Fatalf("Field[Value] = %v, %v", v, err)
	}
}

func TestOf(t *testing.T) {
	now := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	var nilPtr *int
	five := 5
	cases := []struct {
		in   any
		want value.Value
	}{
		{nil, value.Nil{}},
		{value.Int(4), value.Int(4)},
		{true, value.Bool(true)},
		{"s", value.String("s")},
		{[]byte{9}, value.Base64{9}},
		{now, value.DateTime(now)},
		{1.5, value.Double(1.5)},
		{float32(0.5), value.Double(0.5)},
		{int(-1), value.Int(-1)},
		{int8(-2), value.Int(-2)},
		{int16(-3), value.Int(-3)},
		{int32(-4), value.Int(-4)},
		{int64(-5), value.Int(-5)},
		{uint(1), value.Int(1)},
		{uint8(2), value.Int(2)},
		{uint16(3), value.Int(3)},
		{uint32(4), value.Int(4)},
		{uint64(5), value.Int(5)},
		{[]any{1, "a"}, value.Array{value.Int(1), value.String("a")}},
		{[]string{"x"}, value.Array{value.String("x")}},
		{[]int{7}, value.Array{value.Int(7)}},
		{[2]bool{true, false}, value.Array{value.Bool(true), value.Bool(false)}},
		{map[string]any{"b": 2, "a": 1}, value.Struct{Members: []value.Member{{Name: "a", Value: value.Int(1)}, {Name: "b", Value: value.Int(2)}}}},
		{map[string]float64{"x": 1}, value.Struct{Members: []value.Member{{Name: "x", Value: value.Double(1)}}}},
		{nilPtr, value.Nil{}},
		{&five, value.Int(5)},
	}
	for _, tc := range cases {
		got, err := value.Of(tc.in)
		if err != nil {
			t.Errorf("Of(%#v): %v", tc.in, err)
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("Of(%#v) = %#v, want %#v", tc.in, got, tc.want)
		}
	}
}

func TestOfRejectsWhatTheWireCannotCarry(t *testing.T) {
	bad := []any{
		int64(math.MaxInt32) + 1, int64(math.MinInt32) - 1, uint64(math.MaxInt32) + 1,
		uint32(math.MaxUint32), math.NaN(), math.Inf(1),
		struct{}{},
		map[int]int{1: 1},
		[]any{math.Inf(-1)},
		map[string]any{"x": complex(1, 1)},
	}
	for _, in := range bad {
		if _, err := value.Of(in); !errors.Is(err, value.ErrUnrepresentable) {
			t.Errorf("Of(%#v): err = %v, want ErrUnrepresentable", in, err)
		}
	}
}

func TestOfCopiesBytes(t *testing.T) {
	src := []byte{1, 2}
	v, _ := value.Of(src)
	src[0] = 9
	if v.(value.Base64)[0] != 1 {
		t.Fatal("Of aliased the caller's byte slice")
	}
}

func TestGoInvertsOf(t *testing.T) {
	now := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	in := map[string]any{
		"i": 1, "b": true, "s": "x", "d": 1.25, "t": now, "y": []byte{1},
		"a": []any{1, "two", nil}, "m": map[string]any{"k": "v"},
	}
	v, err := value.Of(in)
	if err != nil {
		t.Fatal(err)
	}
	if got := value.Go(v); !reflect.DeepEqual(got, in) {
		t.Fatalf("Go(Of(x)) = %#v, want %#v", got, in)
	}
	if value.Go(nil) != nil {
		t.Fatal("Go(nil) != nil")
	}
	dup := value.Struct{Members: []value.Member{{Name: "k", Value: value.Int(1)}, {Name: "k", Value: value.Int(2)}}}
	if got := value.Go(dup).(map[string]any)["k"]; got != 1 {
		t.Fatalf("duplicate member: Go kept %v, want the first", got)
	}
}

func TestFormat(t *testing.T) {
	v := value.Struct{Members: []value.Member{
		{Name: "A", Value: value.Array{value.Int(1), value.Bool(false), value.Nil{}}},
		{Name: "B", Value: value.String("x y")},
		{Name: "C", Value: value.Double(0.5)},
		{Name: "D", Value: value.DateTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))},
		{Name: "E", Value: value.Base64("hi")},
	}}
	want := `{A:[1 false nil] B:"x y" C:0.5 D:2026-01-02T03:04:05Z E:aGk=}`
	if got := value.Format(v); got != want {
		t.Fatalf("Format = %s\nwant     %s", got, want)
	}
	if value.Format(nil) != "<none>" {
		t.Fatal("Format(nil)")
	}
}
