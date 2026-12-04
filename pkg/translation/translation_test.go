// Package translation 验证标签校验与跨行批量装配。
package translation

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/go-blade/pkg/snowflake"
)

// TestResolveBatchesReferences 验证新增同源字段、替代来源以及局部故障。
func TestResolveBatchesReferences(t *testing.T) {
	type record struct {
		Primary     snowflake.ID `json:"primary_id" translate:"catalog"`
		Extra       []string     `json:"extra_ids,omitempty" translate:"catalog"`
		State       []int        `json:"states" translate:"fixed"`
		Unavailable string       `json:"unavailable" translate:"offline"`
	}
	const raw = "1123598814738675001"
	calls := 0
	resolver, err := New[record](map[string]Source{
		"catalog": func(_ context.Context, values []string) (map[string]string, error) {
			calls++
			if !slices.Equal(values, []string{raw, "001", "missing"}) {
				t.Fatalf("unexpected batch: %v", values)
			}
			return map[string]string{raw: "研发部", "001": "运行部"}, nil
		},
		"fixed": func(_ context.Context, values []string) (map[string]string, error) {
			if !slices.Equal(values, []string{"0"}) {
				t.Fatalf("unexpected fixed batch: %v", values)
			}
			return map[string]string{"0": "禁用"}, nil
		},
		"offline": func(context.Context, []string) (map[string]string, error) { return nil, errors.New("offline") },
	})
	if err != nil {
		t.Fatal(err)
	}
	var failed []string
	got, err := resolver.Resolve(t.Context(), []record{
		{Primary: 1123598814738675001, Extra: []string{"001", "missing", raw, ""}, State: []int{0}, Unavailable: "1"},
		{Primary: 1123598814738675001},
	}, func(source string, _ error) { failed = append(failed, source) })
	if err != nil {
		t.Fatal(err)
	}
	want := []map[string]Field{
		{
			"primary_id": {Items: []Item{{Value: raw, Label: "研发部"}}},
			"extra_ids":  {Items: []Item{{Value: "001", Label: "运行部"}, {Value: raw, Label: "研发部"}}},
			"states":     {Items: []Item{{Value: "0", Label: "禁用"}}},
		},
		{"primary_id": {Items: []Item{{Value: raw, Label: "研发部"}}}},
	}
	if calls != 1 || !reflect.DeepEqual(got, want) || !slices.Equal(failed, []string{"offline"}) {
		t.Fatalf("calls=%d fields=%+v failed=%v", calls, got, failed)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := resolver.Resolve(ctx, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

// TestTranslationMetadataValidation 验证初始化阶段拒绝错误声明。
func TestTranslationMetadataValidation(t *testing.T) {
	sources := map[string]Source{
		"catalog": func(context.Context, []string) (map[string]string, error) { return nil, nil },
	}
	duplicateTag := reflect.StructTag(`json:"same" translate:"catalog"`)
	duplicate := reflect.StructOf([]reflect.StructField{
		{Name: "A", Type: reflect.TypeFor[string](), Tag: duplicateTag},
		{Name: "B", Type: reflect.TypeFor[string](), Tag: duplicateTag},
	})
	type unknown struct {
		ID string `json:"id" translate:"unknown"`
	}
	type unsupported struct {
		ID map[string]string `json:"id" translate:"catalog"`
	}
	if _, err := modelFields(duplicate); err == nil {
		t.Error("duplicate accepted")
	}
	if _, err := New[unknown](sources); err == nil {
		t.Error("unknown source accepted")
	}
	if _, err := New[unknown](map[string]Source{"unknown": sources["catalog"]}); err != nil {
		t.Errorf("cached metadata rejected a source registered by another resolver: %v", err)
	}
	if _, err := New[unsupported](sources); err == nil {
		t.Error("unsupported field accepted")
	}
}
