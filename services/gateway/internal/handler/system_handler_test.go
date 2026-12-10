package handler

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/excel"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type userCSVStub struct {
	systemv1.SystemServiceClient

	listFn func(ctx context.Context, in *systemv1.ListUsersRequest) (*systemv1.ListUsersResponse, error)
	saveFn func(ctx context.Context, in *systemv1.SaveUserRequest) (*systemv1.SaveUserResponse, error)
}

func (s *userCSVStub) ListUsers(ctx context.Context, in *systemv1.ListUsersRequest, _ ...grpc.CallOption) (*systemv1.ListUsersResponse, error) {
	if s.listFn != nil {
		return s.listFn(ctx, in)
	}
	return &systemv1.ListUsersResponse{}, nil
}

func (s *userCSVStub) SaveUser(ctx context.Context, in *systemv1.SaveUserRequest, _ ...grpc.CallOption) (*systemv1.SaveUserResponse, error) {
	if s.saveFn != nil {
		return s.saveFn(ctx, in)
	}
	return &systemv1.SaveUserResponse{Id: 1}, nil
}

// streamingFlushRecorder 用于观测每次 Flush 瞬间已写入 HTTP 响应流的字节内容，验证流式导出不会在内存中缓冲全部页后再写出。
type streamingFlushRecorder struct {
	mu          sync.Mutex
	header      http.Header
	statusCode  int
	wroteHeader bool
	buf         bytes.Buffer
	flushSnaps  []string
}

func newStreamingFlushRecorder() *streamingFlushRecorder {
	return &streamingFlushRecorder{
		header: make(http.Header),
	}
}

func (r *streamingFlushRecorder) Header() http.Header {
	return r.header
}

func (r *streamingFlushRecorder) WriteHeader(statusCode int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.wroteHeader {
		r.statusCode = statusCode
		r.wroteHeader = true
	}
}

func (r *streamingFlushRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.wroteHeader {
		r.statusCode = http.StatusOK
		r.wroteHeader = true
	}
	return r.buf.Write(p)
}

func (r *streamingFlushRecorder) Flush() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flushSnaps = append(r.flushSnaps, r.buf.String())
}

func (r *streamingFlushRecorder) Snapshot() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.String()
}

func (r *streamingFlushRecorder) FlushCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.flushSnaps)
}

func TestHandleExportUsers_MultiPageStreamingAndErrors(t *testing.T) {
	t.Run("multi_page_streams_page_by_page_without_buffering_all_pages", func(t *testing.T) {
		rec := newStreamingFlushRecorder()
		var page1FlushedBeforePage2 bool
		var requestedPages []int64

		stub := &userCSVStub{
			listFn: func(_ context.Context, in *systemv1.ListUsersRequest) (*systemv1.ListUsersResponse, error) {
				requestedPages = append(requestedPages, in.GetCurrent())
				switch in.GetCurrent() {
				case 1:
					return &systemv1.ListUsersResponse{
						Records: []*systemv1.UserInfo{
							{
								Id:       1123598821738675201,
								TenantId: "100001",
								Account:  "page1_user",
								Name:     "第一页用户",
								Email:    "p1@example.test",
								Phone:    "13800001111",
								Status:   1,
							},
						},
						Total:   2,
						Size:    1,
						Current: 1,
					}, nil
				case 2:
					// 发起第 2 页 RPC 时，第 1 页的 BOM、表头与记录必须已刷入响应流。
					snap := rec.Snapshot()
					page1FlushedBeforePage2 = rec.FlushCount() >= 1 &&
						strings.HasPrefix(snap, string(excel.UTF8BOM)) &&
						strings.Contains(snap, "page1_user") &&
						!strings.Contains(snap, "page2_user")
					return &systemv1.ListUsersResponse{
						Records: []*systemv1.UserInfo{
							{
								Id:       1123598821738675202,
								TenantId: "100001",
								Account:  "page2_user",
								Name:     "第二页用户",
								Email:    "p2@example.test",
								Phone:    "13900002222",
								Status:   1,
							},
						},
						Total:   2,
						Size:    1,
						Current: 2,
					}, nil
				default:
					return &systemv1.ListUsersResponse{}, nil
				}
			},
		}

		req := httptest.NewRequest(http.MethodGet, "/blade-system/user/export?mask=true", nil)
		svcCtx := &svc.ServiceContext{SystemClient: stub}
		handleExportUsers(svcCtx)(rec, req)

		require.Equal(t, []int64{1, 2}, requestedPages)
		require.True(t, page1FlushedBeforePage2, "第 1 页应在拉取第 2 页前直接刷入 http.ResponseWriter")
		require.Equal(t, http.StatusOK, rec.statusCode)
		require.Equal(t, "text/csv; charset=utf-8", rec.Header().Get("Content-Type"))

		body := rec.Snapshot()
		require.True(t, strings.HasPrefix(body, string(excel.UTF8BOM)))
		rows, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(body, string(excel.UTF8BOM)))).ReadAll()
		require.NoError(t, err)
		require.Len(t, rows, 3)
		require.Equal(t, "用户ID", rows[0][0])
		require.Equal(t, "1123598821738675201", rows[1][0])
		require.Equal(t, "page1_user", rows[1][2])
		require.NotContains(t, rows[1][6], "13800001111")
		require.Equal(t, "1123598821738675202", rows[2][0])
		require.Equal(t, "page2_user", rows[2][2])
	})

	t.Run("first_page_failure_before_headers_returns_standard_json_error", func(t *testing.T) {
		stub := &userCSVStub{
			listFn: func(_ context.Context, _ *systemv1.ListUsersRequest) (*systemv1.ListUsersResponse, error) {
				return nil, status.Error(codes.Unavailable, "system rpc down")
			},
		}

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/blade-system/user/export", nil)
		handleExportUsers(&svc.ServiceContext{SystemClient: stub})(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
		require.False(t, strings.HasPrefix(rec.Body.String(), string(excel.UTF8BOM)))

		var envelope response.Response[any]
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &envelope))
		require.False(t, envelope.Success)
		require.Equal(t, xerr.ServerCommonError, envelope.Code)
	})

	t.Run("later_page_failure_after_streaming_logs_structured_error_and_terminates_cleanly", func(t *testing.T) {
		capture := logger.CaptureForTest(t)
		rec := newStreamingFlushRecorder()

		stub := &userCSVStub{
			listFn: func(_ context.Context, in *systemv1.ListUsersRequest) (*systemv1.ListUsersResponse, error) {
				if in.GetCurrent() == 1 {
					return &systemv1.ListUsersResponse{
						Records: []*systemv1.UserInfo{
							{
								Id:       1123598821738675301,
								TenantId: "100001",
								Account:  "streamed_ok_user",
								Name:     "已流式输出用户",
								Email:    "ok@example.test",
								Status:   1,
							},
						},
						Total:   2,
						Size:    1,
						Current: 1,
					}, nil
				}
				return nil, errors.New("mid-stream page 2 transport failure")
			},
		}

		req := httptest.NewRequest(http.MethodGet, "/blade-system/user/export", nil)
		handleExportUsers(&svc.ServiceContext{SystemClient: stub})(rec, req)

		require.Equal(t, http.StatusOK, rec.statusCode)
		require.Equal(t, "text/csv; charset=utf-8", rec.Header().Get("Content-Type"))

		body := rec.Snapshot()
		require.NotContains(t, body, `"code":`)
		rows, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(body, string(excel.UTF8BOM)))).ReadAll()
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "streamed_ok_user", rows[1][2])

		entries := capture.Entries()
		found := false
		for _, entry := range entries {
			if entry[logger.FieldLevel] == "ERROR" &&
				entry[logger.FieldComponent] == "gateway.user_export" &&
				entry[logger.FieldEvent] == "gateway.user_export.page_failed" {
				found = true
				assert.EqualValues(t, 2, entry["page"])
				assert.Contains(t, fmt.Sprint(entry[logger.FieldError]), "mid-stream page 2 transport failure")
				break
			}
		}
		require.True(t, found, "后续分页失败必须通过 pkg/logger 记录结构化 ERROR 日志，实际日志: %v", entries)
	})
}

func TestHandleImportUsers_ValidationZeroWritesAndBoundedConcurrency(t *testing.T) {
	t.Run("any_validation_error_performs_zero_saveuser_writes_and_preserves_ordered_errors", func(t *testing.T) {
		var saveCalls atomic.Int32
		stub := &userCSVStub{
			saveFn: func(_ context.Context, _ *systemv1.SaveUserRequest) (*systemv1.SaveUserResponse, error) {
				saveCalls.Add(1)
				return &systemv1.SaveUserResponse{Id: 999}, nil
			},
		}

		csvBody := strings.Join([]string{
			"登录账号,用户姓名,电子邮箱,手机号码,部门ID",
			"valid_row_2,合法甲,valid2@example.test,13800001111,10",
			"bad_email_row_3,邮箱错,not-an-email,13800001112,10",
			"valid_row_4,合法乙,valid4@example.test,13800001113,10",
			"bad_phone_row_5,手机错,valid5@example.test,12345,10",
			"bad_dept_row_6,部门错,valid6@example.test,13800001114,abc",
		}, "\n")

		req := httptest.NewRequest(http.MethodPost, "/blade-system/user/import", strings.NewReader(csvBody))
		req.Header.Set("Content-Type", "text/csv")
		rec := httptest.NewRecorder()
		handleImportUsers(&svc.ServiceContext{SystemClient: stub})(rec, req)

		require.Zero(t, saveCalls.Load(), "任意行校验失败时绝对禁止触发任何 SaveUser 写操作")
		require.Equal(t, http.StatusOK, rec.Code)

		var envelope response.Response[struct {
			Imported int              `json:"imported"`
			IDs      []string         `json:"ids"`
			Errors   []excel.RowError `json:"errors"`
		}]
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &envelope))
		require.False(t, envelope.Success)
		require.Equal(t, xerr.RequestParamError, envelope.Code)
		require.Zero(t, envelope.Data.Imported)
		require.Empty(t, envelope.Data.IDs)
		require.Len(t, envelope.Data.Errors, 3)
		require.Equal(t, 3, envelope.Data.Errors[0].Row)
		require.Equal(t, 5, envelope.Data.Errors[1].Row)
		require.Equal(t, 6, envelope.Data.Errors[2].Row)
		require.Contains(t, envelope.Msg, "第 3 行:")
		require.Contains(t, envelope.Msg, "第 5 行:")
		require.Contains(t, envelope.Msg, "第 6 行:")
	})

	t.Run("stream_size_limit_rejects_oversized_csv_before_any_writes", func(t *testing.T) {
		var saveCalls atomic.Int32
		oversized := strings.NewReader("登录账号,用户姓名,电子邮箱\nu1,甲,u1@example.test\nu2,乙,u2@example.test\n")
		validRows, rowErrs, err := parseUserImportCSV(context.Background(), oversized, 40)
		require.Error(t, err)
		require.Nil(t, validRows)
		require.Nil(t, rowErrs)
		var codeErr *xerr.CodeError
		require.ErrorAs(t, err, &codeErr)
		require.Equal(t, xerr.RequestParamError, codeErr.GetCode())
		require.Zero(t, saveCalls.Load())
	})

	t.Run("bounded_concurrency_writes_and_ordered_partial_errors", func(t *testing.T) {
		const totalRows = 24
		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var totalCalls atomic.Int32

		stub := &userCSVStub{
			saveFn: func(_ context.Context, in *systemv1.SaveUserRequest) (*systemv1.SaveUserResponse, error) {
				totalCalls.Add(1)
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				defer inFlight.Add(-1)

				// 故意让较早行（user_02）比后续行（user_07）耗时更长，验证结果与错误行号仍严格按 CSV 行序收敛。
				switch in.GetAccount() {
				case "user_02":
					time.Sleep(35 * time.Millisecond)
					return nil, errors.New("save user_02 failed")
				case "user_07":
					time.Sleep(5 * time.Millisecond)
					return nil, errors.New("save user_07 failed")
				default:
					time.Sleep(15 * time.Millisecond)
				}

				var seq int64
				_, _ = fmt.Sscanf(in.GetAccount(), "user_%d", &seq)
				return &systemv1.SaveUserResponse{Id: 1000 + seq}, nil
			},
		}

		var buf bytes.Buffer
		buf.Write(excel.UTF8BOM)
		buf.WriteString("登录账号,用户姓名,电子邮箱,手机号码\n")
		for i := 1; i <= totalRows; i++ {
			buf.WriteString(fmt.Sprintf("user_%02d,用户%02d,u%02d@example.test,1380000%04d\n", i, i, i, i))
		}

		var multipartBuf bytes.Buffer
		mw := multipart.NewWriter(&multipartBuf)
		fw, err := mw.CreateFormFile("file", "users.csv")
		require.NoError(t, err)
		_, err = fw.Write(buf.Bytes())
		require.NoError(t, err)
		require.NoError(t, mw.Close())

		req := httptest.NewRequest(http.MethodPost, "/blade-system/user/import", &multipartBuf)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		rec := httptest.NewRecorder()
		handleImportUsers(&svc.ServiceContext{SystemClient: stub})(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.EqualValues(t, totalRows, totalCalls.Load())
		require.Greater(t, maxInFlight.Load(), int32(1), "导入落库应并发派发 SaveUser RPC，而非串行执行")
		require.LessOrEqual(t, maxInFlight.Load(), int32(userImportSaveConcurrency), "并发度不得超过有界工作池上限")

		var envelope response.Response[struct {
			Imported int              `json:"imported"`
			IDs      []string         `json:"ids"`
			Errors   []excel.RowError `json:"errors"`
		}]
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &envelope))
		require.False(t, envelope.Success)
		require.Equal(t, totalRows-2, envelope.Data.Imported)
		require.Len(t, envelope.Data.IDs, totalRows-2)
		// user_02 在第 3 行，user_07 在第 8 行；即便 user_07 先失败，errors 仍须按行号升序排列。
		require.Len(t, envelope.Data.Errors, 2)
		require.Equal(t, 3, envelope.Data.Errors[0].Row)
		require.Equal(t, 8, envelope.Data.Errors[1].Row)

		// 验证成功导入的 ID 列表保持原始 CSV 行序。
		require.Equal(t, "1001", envelope.Data.IDs[0])
		require.Equal(t, "1003", envelope.Data.IDs[1])
		require.Equal(t, "1024", envelope.Data.IDs[len(envelope.Data.IDs)-1])
	})

	t.Run("multipart_oversized_field_before_file_returns_size_limit_error", func(t *testing.T) {
		var saveCalls atomic.Int32
		stub := &userCSVStub{
			saveFn: func(_ context.Context, _ *systemv1.SaveUserRequest) (*systemv1.SaveUserResponse, error) {
				saveCalls.Add(1)
				return &systemv1.SaveUserResponse{Id: 999}, nil
			},
		}

		const boundary = "oversizedFieldBoundary"
		body := io.MultiReader(
			strings.NewReader("--"+boundary+"\r\nContent-Disposition: form-data; name=\"extra\"\r\n\r\n"),
			&repeatedByteReader{b: 'a', remaining: oss.DefaultMaxFileSize + 4096},
			strings.NewReader("\r\n--"+boundary+"\r\nContent-Disposition: form-data; name=\"file\"; filename=\"users.csv\"\r\nContent-Type: text/csv\r\n\r\n登录账号,用户姓名,电子邮箱\nu1,甲,u1@example.test\r\n--"+boundary+"--\r\n"),
		)

		req := httptest.NewRequest(http.MethodPost, "/blade-system/user/import", body)
		req.Header.Set("Content-Type", "multipart/form-data; boundary="+boundary)
		rec := httptest.NewRecorder()
		handleImportUsers(&svc.ServiceContext{SystemClient: stub})(rec, req)

		require.Zero(t, saveCalls.Load())
		require.Equal(t, http.StatusOK, rec.Code)

		var envelope response.Response[json.RawMessage]
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &envelope))
		require.False(t, envelope.Success)
		require.Equal(t, xerr.RequestParamError, envelope.Code)
		require.Equal(t, "导入文件大小超出限制", envelope.Msg)
	})
}

type repeatedByteReader struct {
	b         byte
	remaining int64
}

func (r *repeatedByteReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if int64(n) > r.remaining {
		n = int(r.remaining)
	}
	for i := 0; i < n; i++ {
		p[i] = r.b
	}
	r.remaining -= int64(n)
	return n, nil
}
