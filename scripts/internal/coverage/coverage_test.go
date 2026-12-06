package coverage

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestCoverageCLI_UnionsOverlappingStatements 验证同一语句被多个模块覆盖时只计一次。
func TestCoverageCLI_UnionsOverlappingStatements(t *testing.T) {
	dir := t.TempDir()
	for name, data := range map[string]string{
		"first.cover.out":  "mode: atomic\ngithub.com/go-blade/pkg/response/response.go:1.1,2.1 2 0\ngithub.com/go-blade/pkg/response/response.go:3.1,4.1 1 1\n",
		"second.cover.out": "mode: atomic\ngithub.com/go-blade/pkg/response/response.go:1.1,2.1 2 9\ngithub.com/go-blade/pkg/response/response.go:3.1,4.1 1 0\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("go", "run", filepath.Join("..", "..", "coverage.go"), "-dir", dir)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	data, err := os.ReadFile(filepath.Join(dir, "coverage.json"))
	if err != nil {
		t.Fatal(err)
	}
	var summary struct {
		Covered int     `json:"covered_statements"`
		Total   int     `json:"total_statements"`
		Percent float64 `json:"percent"`
	}
	if err := json.Unmarshal(data, &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Covered != 3 || summary.Total != 3 || summary.Percent != 100 {
		t.Fatalf("重叠语句应按并集计数：%+v", summary)
	}
}

// TestCoverageCLI_RejectsInvalidProfiles 验证损坏的覆盖率输入不会生成成功报告。
func TestCoverageCLI_RejectsInvalidProfiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "bad.cover.out"), []byte("mode: atomic\ninvalid\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := exec.Command("go", "run", filepath.Join("..", "..", "coverage.go"), "-dir", dir).Run(); err == nil {
		t.Fatal("损坏的覆盖率文件必须以非零状态退出")
	}
}
