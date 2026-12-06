// Package coverage 合并跨模块覆盖率，以语句并集生成可审阅的覆盖率文件与报告。
package coverage

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Main 是跨模块覆盖率合并 CLI 的主入口。
func Main() {
	dir := flag.String("dir", "dist/test-results", "测试报告目录")
	flag.Parse()
	if err := MergeCoverage(*dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// MergeCoverage 读取目录下全部 *.cover.out 原子覆盖率文件并输出合并后的 coverage.out、coverage.json 与 coverage.html。
func MergeCoverage(dir string) error {
	profiles, err := filepath.Glob(filepath.Join(dir, "*.cover.out"))
	if err != nil {
		return err
	}
	if len(profiles) == 0 {
		return fmt.Errorf("no coverage profiles in %s", dir)
	}
	blocks := make(map[string]bool)
	for _, profile := range profiles {
		data, err := os.ReadFile(profile)
		if err != nil {
			return err
		}
		scanner := bufio.NewScanner(strings.NewReader(string(data)))
		if !scanner.Scan() || scanner.Text() != "mode: atomic" {
			return fmt.Errorf("invalid coverage mode: %s", profile)
		}
		for scanner.Scan() {
			fields := strings.Fields(scanner.Text())
			if len(fields) != 3 {
				return fmt.Errorf("invalid coverage line in %s", profile)
			}
			count, err := strconv.ParseUint(fields[2], 10, 64)
			if err != nil {
				return err
			}
			key := fields[0] + " " + fields[1]
			blocks[key] = blocks[key] || count > 0
		}
		if err := scanner.Err(); err != nil {
			return err
		}
	}
	keys := make([]string, 0, len(blocks))
	for key := range blocks {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var output strings.Builder
	output.WriteString("mode: atomic\n")
	total, covered := 0, 0
	for _, key := range keys {
		parts := strings.Fields(key)
		statements, err := strconv.Atoi(parts[1])
		if err != nil {
			return err
		}
		total += statements
		count := 0
		if blocks[key] {
			count = 1
			covered += statements
		}
		fmt.Fprintf(&output, "%s %d\n", key, count)
	}
	merged := filepath.Join(dir, "coverage.out")
	if err := os.WriteFile(merged, []byte(output.String()), 0644); err != nil {
		return err
	}
	percentage := 0.0
	if total > 0 {
		percentage = float64(covered) * 100 / float64(total)
	}
	summary, err := json.MarshalIndent(map[string]any{"profiles": len(profiles), "covered_statements": covered, "total_statements": total, "percent": percentage}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "coverage.json"), summary, 0644); err != nil {
		return err
	}
	cmd := exec.Command("go", "tool", "cover", "-html="+merged, "-o="+filepath.Join(dir, "coverage.html"))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	fmt.Printf("Merged coverage: %.1f%% (%d/%d statements)\n", percentage, covered, total)
	return nil
}
