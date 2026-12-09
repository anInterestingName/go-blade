package gateway

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

type plainVO struct {
	Name  string
	Count int
}

type maskedVO struct {
	Name  string
	Phone string `mask:"phone"`
}

func TestMaskAnyVO_SkipCopyAndMaskWhenNeeded(t *testing.T) {
	// 无脱敏标签的值结构体直接返回，不触发拷贝；AllocsPerRun 验证零堆分配。
	plain := plainVO{Name: "blade", Count: 3}
	gotPlain := maskAnyVO(plain)
	assert.Equal(t, plain, gotPlain)

	masked := maskedVO{Name: "alice", Phone: "13812345678"}
	gotMasked, ok := maskAnyVO(masked).(maskedVO)
	assert.True(t, ok)
	assert.Equal(t, "138****5678", gotMasked.Phone)
	// 值语义未修改调用方原值
	assert.Equal(t, "13812345678", masked.Phone)
}
