// Package job 提供基于 River 的 PostgreSQL 分布式任务队列、周期调度运行时与轻量内存兼容调度器。
package job

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

var (
	// ErrInvalidCronSpec 表示传入的 Cron 表达式格式不合法。
	ErrInvalidCronSpec = errors.New("invalid cron expression")
)

var bladeCronParser = cron.NewParser(
	cron.SecondOptional |
		cron.Minute |
		cron.Hour |
		cron.Dom |
		cron.Month |
		cron.Dow |
		cron.Descriptor,
)

// CronSchedule 定义计算下一次定时触发时间的标准接口。
// 该接口与 github.com/robfig/cron/v3.Schedule 及 github.com/riverqueue/river.PeriodicSchedule 完全同构。
type CronSchedule interface {
	// Next 计算在给定时间 t 之后的下一个触发时刻（严格大于 t）。
	Next(t time.Time) time.Time
}

type intervalSchedule struct {
	interval time.Duration
}

func (s intervalSchedule) Next(t time.Time) time.Time {
	return t.Add(s.interval)
}

// ParseCron 解析标准 Cron 表达式并返回 CronSchedule。
// 底层由 github.com/robfig/cron/v3 驱动，支持格式：
// 1. 时区前缀：`CRON_TZ=<IANA 时区>` 或 `TZ=<IANA 时区>`（如 `CRON_TZ=Asia/Shanghai 0 30 2 * * *`）
// 2. 宏描述符：`@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, `@hourly`, `@every <duration>`（兼容亚秒间隔）
// 3. 标准 5 段式：`minute hour dom month dow`（默认秒为 0，支持 MON-FRI/JAN-DEC 与标准 dom/dow OR 语义，并兼容周日 7）
// 4. 扩展 6 段式：`second minute hour dom month dow`
func ParseCron(spec string) (CronSchedule, error) {
	clean := strings.TrimSpace(spec)
	if clean == "" {
		return nil, ErrInvalidCronSpec
	}

	tzPrefix, body, err := splitCronTZPrefix(clean)
	if err != nil {
		return nil, err
	}
	if body == "" {
		return nil, fmt.Errorf("%w: empty cron schedule in %q", ErrInvalidCronSpec, spec)
	}

	// 兼容亚秒级 @every <duration> 并严格拦截非正数间隔（robfig/cron/v3 会将 <1s 截断抬升至 1s）。
	if sched, handled, everyErr := parseEveryDescriptor(body, spec); handled {
		if everyErr != nil {
			return nil, everyErr
		}
		return sched, nil
	}

	normalized := body
	if strings.HasPrefix(normalized, "@") {
		normalized = strings.ToLower(normalized)
	} else {
		var normErr error
		normalized, normErr = normalizeCronFields(normalized, spec)
		if normErr != nil {
			return nil, normErr
		}
	}

	if tzPrefix != "" {
		normalized = tzPrefix + " " + normalized
	}

	sched, err := bladeCronParser.Parse(normalized)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidCronSpec, err)
	}
	if specSched, ok := sched.(*cron.SpecSchedule); ok {
		if specSched.Second == 0 || specSched.Minute == 0 || specSched.Hour == 0 ||
			specSched.Dom == 0 || specSched.Month == 0 || specSched.Dow == 0 {
			return nil, fmt.Errorf("%w: empty cron field in %q", ErrInvalidCronSpec, spec)
		}
	}
	return sched, nil
}

// splitCronTZPrefix 在交由 robfig/cron/v3 解析前安全拆分 CRON_TZ=/TZ= 前缀，
// 防止缺少空格或空时区名触发上游切片越界 Panic 或静默回退到 UTC。
func splitCronTZPrefix(clean string) (string, string, error) {
	if !strings.HasPrefix(clean, "TZ=") && !strings.HasPrefix(clean, "CRON_TZ=") {
		return "", clean, nil
	}
	idx := strings.IndexAny(clean, " \t\r\n")
	if idx < 0 {
		return "", "", fmt.Errorf("%w: missing schedule after timezone prefix in %q", ErrInvalidCronSpec, clean)
	}
	prefix := clean[:idx]
	eq := strings.IndexByte(prefix, '=')
	tzName := prefix[eq+1:]
	if tzName == "" {
		return "", "", fmt.Errorf("%w: empty timezone in %q", ErrInvalidCronSpec, clean)
	}
	if _, err := time.LoadLocation(tzName); err != nil {
		return "", "", fmt.Errorf("%w: invalid timezone %q: %v", ErrInvalidCronSpec, tzName, err)
	}
	rest := strings.TrimSpace(clean[idx+1:])
	return prefix, rest, nil
}

func parseEveryDescriptor(body, rawSpec string) (CronSchedule, bool, error) {
	lower := strings.ToLower(body)
	if !strings.HasPrefix(lower, "@every") {
		return nil, false, nil
	}
	rest := body[len("@every"):]
	if rest != "" && rest[0] != ' ' && rest[0] != '\t' {
		return nil, false, nil
	}
	durStr := strings.TrimSpace(rest)
	d, err := time.ParseDuration(durStr)
	if err != nil || d <= 0 {
		return nil, true, fmt.Errorf("%w: invalid @every duration %q in %q", ErrInvalidCronSpec, durStr, rawSpec)
	}
	return intervalSchedule{interval: d}, true, nil
}

func normalizeCronFields(body, rawSpec string) (string, error) {
	fields := strings.Fields(body)
	if len(fields) != 5 && len(fields) != 6 {
		return "", fmt.Errorf("%w: expected 5 or 6 fields, got %d in %q", ErrInvalidCronSpec, len(fields), rawSpec)
	}
	for _, field := range fields {
		if hasEmptyCommaPart(field) {
			return "", fmt.Errorf("%w: empty list item in field %q", ErrInvalidCronSpec, field)
		}
	}

	dowIdx := len(fields) - 1
	normDow, err := normalizeDowSundaySeven(fields[dowIdx])
	if err != nil {
		return "", err
	}
	fields[dowIdx] = normDow
	return strings.Join(fields, " "), nil
}

func hasEmptyCommaPart(field string) bool {
	for _, part := range strings.Split(field, ",") {
		if strings.TrimSpace(part) == "" {
			return true
		}
	}
	return false
}

// normalizeDowSundaySeven 将标准 Cron 中允许的周日值 7 兼容归一化为 robfig/cron/v3 接受的 0。
func normalizeDowSundaySeven(field string) (string, error) {
	if !strings.ContainsRune(field, '7') {
		return field, nil
	}
	parts := strings.Split(field, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if !strings.ContainsRune(part, '7') {
			out = append(out, part)
			continue
		}
		rangeAndStep := strings.Split(part, "/")
		if len(rangeAndStep) > 2 {
			return "", fmt.Errorf("%w: invalid dow expression %q", ErrInvalidCronSpec, part)
		}
		rangeExpr := rangeAndStep[0]
		hasStep := len(rangeAndStep) == 2
		var step int
		if hasStep {
			parsedStep, err := strconv.Atoi(rangeAndStep[1])
			if err != nil || parsedStep <= 0 {
				return "", fmt.Errorf("%w: invalid dow step %q", ErrInvalidCronSpec, part)
			}
			step = parsedStep
		}

		if rangeExpr == "7" {
			out = append(out, "0")
			continue
		}

		if strings.ContainsRune(rangeExpr, '-') {
			bounds := strings.Split(rangeExpr, "-")
			if len(bounds) != 2 {
				return "", fmt.Errorf("%w: invalid dow range %q", ErrInvalidCronSpec, part)
			}
			startRaw, endRaw := bounds[0], bounds[1]
			if endRaw == "7" {
				if startRaw == "7" {
					out = append(out, "0")
					continue
				}
				if !hasStep {
					out = append(out, startRaw+"-6", "0")
					continue
				}
				startVal, ok := parseDowValue(startRaw)
				if !ok || startVal > 7 {
					return "", fmt.Errorf("%w: invalid dow range %q", ErrInvalidCronSpec, part)
				}
				for v := startVal; v <= 7; v += step {
					if v == 7 {
						out = append(out, "0")
					} else {
						out = append(out, strconv.Itoa(v))
					}
				}
				continue
			}
		}

		out = append(out, part)
	}
	return strings.Join(out, ","), nil
}

func parseDowValue(raw string) (int, bool) {
	switch strings.ToLower(raw) {
	case "sun":
		return 0, true
	case "mon":
		return 1, true
	case "tue":
		return 2, true
	case "wed":
		return 3, true
	case "thu":
		return 4, true
	case "fri":
		return 5, true
	case "sat":
		return 6, true
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, false
	}
	return v, true
}
