// Package osstest_test 验证内存 MockS3Server 与生产 S3Provider 的全协议兼容性、计数准确性与并发安全性。
package osstest_test

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/oss/osstest"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

func md5Hex(data []byte) string {
	sum := md5.Sum(data)
	return hex.EncodeToString(sum[:])
}

func TestMockS3Server_PathStyleLifecycleAndCounters(t *testing.T) {
	srv := osstest.NewMockS3Server()
	t.Cleanup(srv.Close)

	p, err := srv.Provider("blade-bucket")
	require.NoError(t, err)

	ctx := tenant.WithTenant(t.Context(), "100001")
	payload := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("P"), 1024)...)

	// 1. PutObject
	uploaded, err := p.PutObject(ctx, "cover.png", bytes.NewReader(payload), int64(len(payload)), "image/png")
	require.NoError(t, err)
	require.Equal(t, int64(1), srv.PutCount())
	require.True(t, srv.HasObject("blade-bucket", uploaded.Name))
	require.Equal(t, 1, srv.ObjectCount())

	// 2. StatObject（HEAD + 去除双引号后的标准 ETag）
	info, err := p.StatObject(ctx, uploaded.Name)
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), info.Size)
	require.Equal(t, "image/png", info.ContentType)
	require.Equal(t, md5Hex(payload), info.ETag)
	require.Equal(t, int64(1), srv.HeadCount())
	require.Equal(t, int64(0), srv.GetCount())

	// 3. ReadObjectHead（512B Range 206，0 次全量 GET）
	head, err := p.ReadObjectHead(ctx, uploaded.Name, 512)
	require.NoError(t, err)
	require.Len(t, head, 512)
	require.Equal(t, payload[:512], head)
	require.Equal(t, int64(1), srv.GetCount())
	require.Equal(t, int64(1), srv.RangeGetCount())
	require.Equal(t, int64(0), srv.FullGetCount())

	// 4. 全量 GetObject
	rc, err := p.GetObject(ctx, uploaded.Name)
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, rc.Close())
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.Equal(t, int64(2), srv.GetCount())
	require.Equal(t, int64(1), srv.RangeGetCount())
	require.Equal(t, int64(1), srv.FullGetCount())

	// 5. DeleteObject 后 HEAD 与 GET 均返回 xerr.NotFound
	require.NoError(t, p.DeleteObject(ctx, uploaded.Name))
	require.Equal(t, int64(1), srv.DeleteCount())
	require.False(t, srv.HasObject("blade-bucket", uploaded.Name))

	_, err = p.StatObject(ctx, uploaded.Name)
	require.Error(t, err)
	ce, ok := err.(*xerr.CodeError)
	require.True(t, ok)
	require.Equal(t, xerr.NotFound, ce.Code)

	_, err = p.GetObject(ctx, uploaded.Name)
	require.Error(t, err)
	ce, ok = err.(*xerr.CodeError)
	require.True(t, ok)
	require.Equal(t, xerr.NotFound, ce.Code)

	// 6. ResetCounts 归零全部计数器
	srv.ResetCounts()
	require.Equal(t, int64(0), srv.PutCount())
	require.Equal(t, int64(0), srv.GetCount())
	require.Equal(t, int64(0), srv.FullGetCount())
	require.Equal(t, int64(0), srv.RangeGetCount())
	require.Equal(t, int64(0), srv.HeadCount())
	require.Equal(t, int64(0), srv.DeleteCount())
}

func TestMockS3Server_VirtualHostedStyle_PresignedPutAndGet(t *testing.T) {
	srv := osstest.NewMockS3Server(
		osstest.WithCredentials("vh-ak", "vh-sk"),
		osstest.WithRegion("ap-northeast-1"),
		osstest.WithStrictAuth(true),
	)
	t.Cleanup(srv.Close)

	usePathStyle := false
	cfg := srv.Config("vh-bucket")
	cfg.Driver = oss.DriverS3
	cfg.UsePathStyle = &usePathStyle

	p, err := oss.NewS3Provider(cfg)
	require.NoError(t, err)

	ctx := tenant.WithTenant(t.Context(), "200001")
	payload := append([]byte("%PDF-1.7\n"), bytes.Repeat([]byte("D"), 600)...)

	// 1. 签发 Virtual-Hosted-Style 预签名 PUT（带 content-length 与 content-type 约束）
	objectKey, putURL, requiredHeaders, err := p.PresignedPutURLWithOptions(ctx, "manual.pdf", 5*time.Minute, oss.PresignPutOptions{
		ContentLength: int64(len(payload)),
		ContentType:   "application/pdf",
	})
	require.NoError(t, err)
	require.Equal(t, "application/pdf", requiredHeaders["content-type"])

	parsedPut, err := url.Parse(putURL)
	require.NoError(t, err)
	srvParsed, err := url.Parse(srv.URL())
	require.NoError(t, err)
	require.Equal(t, "vh-bucket."+srvParsed.Host, parsedPut.Host)
	require.Equal(t, "/"+objectKey, parsedPut.Path)

	// 重写拨号主机为本地监听地址，同时保留 Virtual-Hosted Host 头直传至 MockS3Server
	dialPutURL := *parsedPut
	dialPutURL.Host = srvParsed.Host
	putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, dialPutURL.String(), bytes.NewReader(payload))
	require.NoError(t, err)
	putReq.Host = parsedPut.Host
	putReq.Header.Set("Content-Type", "application/pdf")

	putResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)
	require.Equal(t, `"`+md5Hex(payload)+`"`, putResp.Header.Get("ETag"))
	require.True(t, srv.HasObject("vh-bucket", objectKey))

	// 2. 签发 Virtual-Hosted-Style 预签名 GET（覆写 Content-Disposition 与 Content-Type）
	disp := "attachment; filename*=UTF-8''%E6%89%8B%E5%86%8C.pdf"
	getURL, err := p.PresignedGetURLWithOptions(ctx, objectKey, time.Minute, oss.PresignGetOptions{
		ResponseContentDisposition: disp,
		ResponseContentType:        "application/pdf",
	})
	require.NoError(t, err)

	parsedGet, err := url.Parse(getURL)
	require.NoError(t, err)
	dialGetURL := *parsedGet
	dialGetURL.Host = srvParsed.Host
	getReq, err := http.NewRequestWithContext(ctx, http.MethodGet, dialGetURL.String(), nil)
	require.NoError(t, err)
	getReq.Host = parsedGet.Host

	getResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(getReq)
	require.NoError(t, err)
	body, err := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, getResp.StatusCode)
	require.Equal(t, disp, getResp.Header.Get("Content-Disposition"))
	require.Equal(t, "application/pdf", getResp.Header.Get("Content-Type"))
	require.Equal(t, payload, body)
}

func TestMockS3Server_PresignedPutSignatureAndExpiryEnforcement(t *testing.T) {
	srv := osstest.NewMockS3Server(osstest.WithStrictAuth(true))
	t.Cleanup(srv.Close)

	p, err := srv.Provider("blade")
	require.NoError(t, err)

	ctx := tenant.WithTenant(t.Context(), "300001")
	payload := []byte("0123456789")
	objectKey, putURL, _, err := p.PresignedPutURLWithOptions(ctx, "note.txt", 60*time.Second, oss.PresignPutOptions{
		ContentLength: int64(len(payload)),
		ContentType:   "text/plain",
	})
	require.NoError(t, err)

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. 实际 Content-Length 与签名不符 -> 403
	badLenReq, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, strings.NewReader("short"))
	require.NoError(t, err)
	badLenReq.Header.Set("Content-Type", "text/plain")
	resp, err := client.Do(badLenReq)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	// 2. Content-Type 与签名不符 -> 403
	badCTReq, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, bytes.NewReader(payload))
	require.NoError(t, err)
	badCTReq.Header.Set("Content-Type", "application/octet-stream")
	resp, err = client.Do(badCTReq)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	// 3. 篡改签名 -> 403
	tamperedURL := putURL[:len(putURL)-1] + "0"
	if strings.HasSuffix(putURL, "0") {
		tamperedURL = putURL[:len(putURL)-1] + "1"
	}
	tamperedReq, err := http.NewRequestWithContext(ctx, http.MethodPut, tamperedURL, bytes.NewReader(payload))
	require.NoError(t, err)
	tamperedReq.Header.Set("Content-Type", "text/plain")
	resp, err = client.Do(tamperedReq)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	// 4. 正确请求上传成功
	okReq, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, bytes.NewReader(payload))
	require.NoError(t, err)
	okReq.Header.Set("Content-Type", "text/plain")
	resp, err = client.Do(okReq)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// 5. 预签名 GET 过期校验（经 SetNowFunc 推进时钟）
	getURL, err := p.PresignedGetURL(ctx, objectKey, 30*time.Second)
	require.NoError(t, err)
	srv.SetNowFunc(func() time.Time { return time.Now().UTC().Add(2 * time.Minute) })
	resp, err = client.Get(getURL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	srv.SetNowFunc(nil)

	// 6. 无鉴权请求被拒绝
	resp, err = client.Get(fmt.Sprintf("%s/blade/%s", srv.URL(), objectKey))
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	// 7. StrictAuth 拒绝未注册 AK；AddCredentials 注册后通过
	extraCfg := srv.Config("blade")
	extraCfg.AccessKey = "tenant-ak"
	extraCfg.SecretKey = "tenant-sk"
	extraProvider, err := oss.NewS3Provider(extraCfg)
	require.NoError(t, err)

	_, err = extraProvider.StatObject(ctx, objectKey)
	require.Error(t, err)

	srv.AddCredentials("tenant-ak", "tenant-sk")
	info, err := extraProvider.StatObject(ctx, objectKey)
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), info.Size)
}

func TestMockS3Server_RangeEdgeCases(t *testing.T) {
	srv := osstest.NewMockS3Server()
	t.Cleanup(srv.Close)

	p, err := srv.Provider("blade")
	require.NoError(t, err)
	ctx := tenant.WithTenant(t.Context(), "400001")

	// 1. 小于 512 字节的对象执行 ReadObjectHead(512) 应返回 206 及全部内容
	smallKey := "400001/20261211/1_small.txt"
	smallData := []byte("small-payload")
	srv.PutObjectDirect("blade", smallKey, smallData, "text/plain")

	head, err := p.ReadObjectHead(ctx, smallKey, 512)
	require.NoError(t, err)
	require.Equal(t, smallData, head)
	require.Equal(t, int64(1), srv.RangeGetCount())
	require.Equal(t, int64(0), srv.FullGetCount())

	// 2. 0 字节对象执行 ReadObjectHead(512) 触发 416 bytes */0 并安全返回空切片
	emptyKey := "400001/20261211/2_empty.txt"
	srv.PutObjectDirect("blade", emptyKey, []byte{}, "text/plain")

	emptyHead, err := p.ReadObjectHead(ctx, emptyKey, 512)
	require.NoError(t, err)
	require.Empty(t, emptyHead)

	// 3. 校验标准后缀 Range、开放结束 Range 与越界 Range(416)
	getURL, err := p.PresignedGetURL(ctx, smallKey, time.Minute)
	require.NoError(t, err)
	client := &http.Client{Timeout: 5 * time.Second}

	reqSuffix, err := http.NewRequestWithContext(ctx, http.MethodGet, getURL, nil)
	require.NoError(t, err)
	reqSuffix.Header.Set("Range", "bytes=-7")
	resp, err := client.Do(reqSuffix)
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	require.Equal(t, "payload", string(body))

	reqOpenEnd, err := http.NewRequestWithContext(ctx, http.MethodGet, getURL, nil)
	require.NoError(t, err)
	reqOpenEnd.Header.Set("Range", "bytes=6-")
	resp, err = client.Do(reqOpenEnd)
	require.NoError(t, err)
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	require.Equal(t, "payload", string(body))

	reqOutOfBounds, err := http.NewRequestWithContext(ctx, http.MethodGet, getURL, nil)
	require.NoError(t, err)
	reqOutOfBounds.Header.Set("Range", "bytes=999-1000")
	resp, err = client.Do(reqOutOfBounds)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, resp.StatusCode)
	require.Equal(t, "bytes */13", resp.Header.Get("Content-Range"))
}

func TestMockS3Server_DirectHelpersAndBeforeHandleHook(t *testing.T) {
	srv := osstest.NewMockS3Server()
	t.Cleanup(srv.Close)

	p, err := srv.Provider("blade")
	require.NoError(t, err)
	ctx := tenant.WithTenant(t.Context(), "500001")

	key := "500001/20261211/1_asset.pdf"
	content := []byte("%PDF-1.7\nbody")
	quotedETag := srv.PutObjectDirect("blade", key, content, "application/pdf")
	require.Equal(t, `"`+md5Hex(content)+`"`, quotedETag)
	require.Equal(t, int64(0), srv.PutCount())

	raw, ct, etag, ok := srv.GetObjectDirect("blade", key)
	require.True(t, ok)
	require.Equal(t, content, raw)
	require.Equal(t, "application/pdf", ct)
	require.Equal(t, quotedETag, etag)

	// 修改返回的副本不应污染内存存储
	raw[0] = 'X'
	raw2, _, _, ok := srv.GetObjectDirect("blade", key)
	require.True(t, ok)
	require.Equal(t, byte('%'), raw2[0])

	// 模拟 TOCTOU：DeleteObjectDirect 绕过 HTTP 删除对象，StatObject 立即感知 404
	srv.DeleteObjectDirect("blade", key)
	require.Equal(t, int64(0), srv.DeleteCount())
	require.False(t, srv.HasObject("blade", key))
	_, err = p.StatObject(ctx, key)
	require.Error(t, err)

	// SetBeforeHandle 可拦截响应模拟服务端故障
	srv.PutObjectDirect("blade", key, content, "application/pdf")
	srv.SetBeforeHandle(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		}
		return false
	})
	_, err = p.StatObject(ctx, key)
	require.Error(t, err)
	require.Contains(t, err.Error(), "503")

	srv.SetBeforeHandle(nil)
	info, err := p.StatObject(ctx, key)
	require.NoError(t, err)
	require.Equal(t, md5Hex(content), info.ETag)
}

func TestMockS3Server_ConcurrentRaceSafety(t *testing.T) {
	srv := osstest.NewMockS3Server()
	t.Cleanup(srv.Close)

	p, err := srv.Provider("blade")
	require.NoError(t, err)

	const workers = 8
	const iters = 10

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			ctx := tenant.WithTenant(t.Context(), fmt.Sprintf("60%04d", workerID))
			for i := 0; i < iters; i++ {
				data := bytes.Repeat([]byte{byte('a' + workerID)}, 600+i)
				f, err := p.PutObject(ctx, fmt.Sprintf("file_%d.txt", i), bytes.NewReader(data), int64(len(data)), "text/plain")
				require.NoError(t, err)

				info, err := p.StatObject(ctx, f.Name)
				require.NoError(t, err)
				require.Equal(t, int64(len(data)), info.Size)
				require.Equal(t, md5Hex(data), info.ETag)

				head, err := p.ReadObjectHead(ctx, f.Name, 512)
				require.NoError(t, err)
				require.Len(t, head, 512)

				require.NoError(t, p.DeleteObject(ctx, f.Name))
			}
		}(w)
	}
	wg.Wait()

	total := int64(workers * iters)
	require.Equal(t, total, srv.PutCount())
	require.Equal(t, total, srv.HeadCount())
	require.Equal(t, total, srv.RangeGetCount())
	require.Equal(t, int64(0), srv.FullGetCount())
	require.Equal(t, total, srv.DeleteCount())
	require.Equal(t, 0, srv.ObjectCount())
}
