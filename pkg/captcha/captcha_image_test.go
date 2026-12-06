// Package captcha 验证验证码图片在高清展示时完整呈现全部数字。
package captcha

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"image/png"
	"strings"
	"testing"
	"time"

	pkgredis "github.com/go-blade/pkg/redis"
)

// TestGenerateCaptchaHighResolution 验证四至六位验证码均输出高清且无裁切的数字图片。
func TestGenerateCaptchaHighResolution(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	for _, length := range []int{4, 5, 6} {
		t.Run(fmt.Sprintf("%d_digits", length), func(t *testing.T) {
			result, err := GenerateCaptchaWithLength(t.Context(), length, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			data, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(result.Image, "data:image/png;base64,"))
			if err != nil {
				t.Fatal(err)
			}
			img, err := png.Decode(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			if img.Bounds().Dx() != 288 || img.Bounds().Dy() != 96 {
				t.Fatalf("expected 288x96 retina image, got %v", img.Bounds())
			}
			// 按每个字符的展示区域检查深色笔画，防止长验证码末尾数字被裁掉。
			for digit := 0; digit < length; digit++ {
				ink := 0
				for y := 8; y < 88; y++ {
					for x := 24 + digit*240/length; x < 24+(digit+1)*240/length; x++ {
						r, g, b, _ := img.At(x, y).RGBA()
						if r < 130*257 && g < 140*257 && b < 190*257 {
							ink++
						}
					}
				}
				if ink < 100 {
					t.Errorf("digit %d has insufficient visible strokes: %d pixels", digit+1, ink)
				}
			}
		})
	}
}
