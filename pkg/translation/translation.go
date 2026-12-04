// Package translation 按读模型声明批量解析业务字段的展示名称。
package translation

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

// Item 表示原值和对应的展示名称。
type Item struct {
	// Value 保留原业务字段的字符串键。
	Value string `json:"value"`
	// Label 保存来源返回的可见名称。
	Label string `json:"label"`
}

// Field 按原字段顺序保存已解析的展示项。
type Field struct {
	// Items 保存按原值顺序成功解析的项目。
	Items []Item `json:"items"`
}

// Source 批量解析去重后的原值。实现方负责可见范围、底层查询与缓存策略。
type Source func(ctx context.Context, values []string) (map[string]string, error)

type field struct {
	index  int
	key    string
	source string
}

var parsedModels sync.Map // map[reflect.Type]func() ([]field, error)

// Resolver 保存预校验的字段索引，可由并发请求共享。
type Resolver[T any] struct {
	fields  []field
	sources map[string]Source
	order   []string
}

// New 校验结构体的 translate 标签并创建可复用的装配器。
func New[T any](sources map[string]Source) (*Resolver[T], error) {
	model := reflect.TypeFor[T]()
	fields, err := modelFields(model)
	if err != nil {
		return nil, err
	}
	resolver := &Resolver[T]{fields: fields, sources: make(map[string]Source)}
	for _, field := range fields {
		if resolver.sources[field.source] != nil {
			continue
		}
		load := sources[field.source]
		if field.source == "" || load == nil {
			return nil, fmt.Errorf("unknown translation source %q on %v.%s", field.source, model, model.Field(field.index).Name)
		}
		resolver.order = append(resolver.order, field.source)
		resolver.sources[field.source] = load
	}
	return resolver, nil
}

func modelFields(model reflect.Type) ([]field, error) {
	read, ok := parsedModels.Load(model)
	if !ok {
		read, _ = parsedModels.LoadOrStore(model, sync.OnceValues(func() ([]field, error) {
			return parseFields(model)
		}))
	}
	return read.(func() ([]field, error))()
}

func parseFields(model reflect.Type) ([]field, error) {
	if model.Kind() != reflect.Struct {
		return nil, fmt.Errorf("translation model %v must be a struct", model)
	}
	var fields []field
	keys := make(map[string]bool)
	for i := 0; i < model.NumField(); i++ {
		f := model.Field(i)
		source, tagged := f.Tag.Lookup("translate")
		if !tagged {
			continue
		}
		key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if !f.IsExported() || key == "" || key == "-" || keys[key] {
			return nil, fmt.Errorf("invalid or duplicate translation key %q on %v.%s", key, model, f.Name)
		}
		kind := f.Type.Kind()
		if kind == reflect.Slice {
			kind = f.Type.Elem().Kind()
		}
		switch kind {
		case reflect.String, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		default:
			return nil, fmt.Errorf("unsupported translation field %v.%s of type %v", model, f.Name, f.Type)
		}
		keys[key] = true
		fields = append(fields, field{index: i, key: key, source: source})
	}
	return fields, nil
}

// Resolve 批量读取各来源并按行返回翻译，失败来源由 onError 接收。
func (r *Resolver[T]) Resolve(ctx context.Context, rows []T, onError func(string, error)) ([]map[string]Field, error) {
	type batch struct {
		values []string
		seen   map[string]bool
	}
	batches := make(map[string]*batch, len(r.sources))
	refs := make([][][]string, len(rows))
	for i, row := range rows {
		refs[i] = make([][]string, len(r.fields))
		for j, f := range r.fields {
			values := fieldValues(reflect.ValueOf(row).Field(f.index))
			refs[i][j] = values
			if len(values) == 0 {
				continue
			}
			b := batches[f.source]
			if b == nil {
				b = &batch{seen: make(map[string]bool)}
				batches[f.source] = b
			}
			for _, value := range values {
				if !b.seen[value] {
					b.seen[value] = true
					b.values = append(b.values, value)
				}
			}
		}
	}
	labels := make(map[string]map[string]string, len(batches))
	for _, source := range r.order {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if b := batches[source]; b != nil {
			found, err := r.sources[source](ctx, b.values)
			if err == nil {
				labels[source] = found
			} else if ctx.Err() == nil && onError != nil {
				onError(source, err)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := make([]map[string]Field, len(rows))
	for i, row := range refs {
		for j, values := range row {
			f := r.fields[j]
			var resultField Field
			for _, value := range values {
				if label := labels[f.source][value]; label != "" {
					resultField.Items = append(resultField.Items, Item{Value: value, Label: label})
				}
			}
			if len(resultField.Items) > 0 {
				if result[i] == nil {
					result[i] = make(map[string]Field)
				}
				result[i][f.key] = resultField
			}
		}
	}
	return result, nil
}

func fieldValues(value reflect.Value) []string {
	var values []string
	if value.Kind() != reflect.Slice {
		if key := fieldKey(value); key != "" {
			values = append(values, key)
		}
		return values
	}
	for i := 0; i < value.Len(); i++ {
		if key := fieldKey(value.Index(i)); key != "" {
			values = append(values, key)
		}
	}
	return values
}

func fieldKey(value reflect.Value) string {
	switch value.Kind() {
	case reflect.String:
		return value.String()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(value.Int(), 10)
	default:
		return strconv.FormatUint(value.Uint(), 10)
	}
}
