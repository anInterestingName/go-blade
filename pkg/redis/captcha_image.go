// Package redis 提供内嵌字体、抗锯齿与随机扰动的高清验证码图片。
package redis

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"math"
	mathrand "math/rand/v2"
	"sync"

	xdraw "golang.org/x/image/draw"
	"golang.org/x/image/font"
	"golang.org/x/image/font/gofont/gomedium"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/f64"
	"golang.org/x/image/math/fixed"
	"golang.org/x/image/vector"
)

// captchaFont 只解析一次内嵌字体，每次绘制单独创建非并发安全的 Face。
var captchaFont = sync.OnceValues(func() (*opentype.Font, error) {
	return opentype.Parse(gomedium.TTF)
})

// renderCaptchaPNG 绘制 288x96 高清 PNG，适配前端 144x48 及更小的展示尺寸。
func renderCaptchaPNG(code string) (string, error) {
	const width, height = 288, 96
	var seed [32]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return "", fmt.Errorf("generate captcha image randomness: %w", err)
	}
	random := mathrand.New(mathrand.NewChaCha8(seed))
	parsedFont, err := captchaFont()
	if err != nil {
		return "", fmt.Errorf("parse captcha font: %w", err)
	}
	face, err := opentype.NewFace(parsedFont, &opentype.FaceOptions{
		Size: float64(66 - (len(code)-4)*4),
		DPI:  72,
	})
	if err != nil {
		return "", fmt.Errorf("create captcha font face: %w", err)
	}
	defer face.Close()

	img := image.NewRGBA(image.Rect(0, 0, width, height))
	draw.Draw(img, img.Bounds(), image.NewUniform(color.RGBA{244, 247, 252, 255}), image.Point{}, draw.Src)
	for i := 0; i < 24; i++ {
		x, y := random.IntN(width), random.IntN(height)
		draw.Draw(img, image.Rect(x, y, x+2, y+2), image.NewUniform(color.RGBA{207, 217, 235, 255}), image.Point{}, draw.Src)
	}

	palette := []color.RGBA{
		{59, 72, 129, 255},
		{69, 84, 141, 255},
		{78, 68, 131, 255},
	}
	cellWidth := 240.0 / float64(len(code))
	for index, digit := range code {
		// 独立透明字块使旋转围绕字形中心，保留四至六位数字的完整边距。
		glyph := image.NewRGBA(image.Rect(0, 0, 64, 80))
		bounds, _ := font.BoundString(face, string(digit))
		drawer := font.Drawer{
			Dst:  glyph,
			Src:  image.NewUniform(palette[random.IntN(len(palette))]),
			Face: face,
			Dot: fixed.Point26_6{
				X: fixed.I(32) - (bounds.Min.X+bounds.Max.X)/2,
				Y: fixed.I(40) - (bounds.Min.Y+bounds.Max.Y)/2,
			},
		}
		drawer.DrawString(string(digit))
		angle := float64(random.IntN(15)-7) * math.Pi / 180
		cos, sin := math.Cos(angle), math.Sin(angle)
		centerX := 24 + (float64(index)+0.5)*cellWidth + float64(random.IntN(5)-2)
		centerY := 48 + float64(random.IntN(9)-4)
		xdraw.BiLinear.Transform(img, f64.Aff3{
			cos, -sin, centerX - 32*cos + 40*sin,
			sin, cos, centerY - 32*sin - 40*cos,
		}, glyph, glyph.Bounds(), draw.Over, nil)
	}

	// 两条细曲线与稀疏噪点形成轻量干扰，避免遮住数字的主要笔画。
	for i := 0; i < 2; i++ {
		y := float32(24 + random.IntN(48))
		controlY := y + float32(random.IntN(49)-24)
		curve := vector.NewRasterizer(width, height)
		curve.MoveTo(12, y)
		curve.CubeTo(96, controlY, 192, 96-controlY, 276, 96-y)
		curve.LineTo(276, 97.5-y)
		curve.CubeTo(192, 97.5-controlY, 96, controlY+1.5, 12, y+1.5)
		curve.ClosePath()
		curve.Draw(img, img.Bounds(), image.NewUniform(color.NRGBA{130, 149, 190, 105}), image.Point{})
	}

	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return "", err
	}
	return "data:image/png;base64," + base64.StdEncoding.EncodeToString(buf.Bytes()), nil
}
