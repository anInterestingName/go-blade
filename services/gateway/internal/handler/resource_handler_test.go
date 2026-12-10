// Package handler 验证 resource.v1.ResourceService 网关契约路由的直传转发、预签名、权限与 VO 适配。
package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type resourceIdentityStub struct {
	systemv1.SystemServiceClient
	role  string
	perms []string
}

func (s *resourceIdentityStub) GetUser(_ context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	role := s.role
	if role == "" {
		role = "operator"
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.GetUserId(),
			TenantId: "000000",
			Account:  "res_ops",
			Name:     "资源运维",
			RoleId:   "2002",
			DeptId:   100,
			Status:   1,
		},
		Roles:       []string{role},
		Permissions: append([]string(nil), s.perms...),
	}, nil
}

func (s *resourceIdentityStub) GetUserRoutes(context.Context, *systemv1.GetUserRoutesRequest, ...grpc.CallOption) (*systemv1.GetUserRoutesResponse, error) {
	return &systemv1.GetUserRoutesResponse{
		Buttons: append([]string(nil), s.perms...),
	}, nil
}

type resourceClientMock struct {
	resourcev1.ResourceServiceClient

	lastPutFileReq      *resourcev1.PutFileRequest
	lastInitReq         *resourcev1.InitDirectUploadRequest
	lastCompleteReq     *resourcev1.CompleteDirectUploadRequest
	lastAbortReq        *resourcev1.AbortDirectUploadRequest
	lastPresignedReq    *resourcev1.GetPresignedURLRequest
	lastListAttachesReq *resourcev1.ListAttachesRequest
	lastDetailReq       *resourcev1.GetAttachDetailRequest
	lastUpdateReq       *resourcev1.UpdateAttachRequest
	lastStatusReq       *resourcev1.UpdateAttachStatusRequest

	presignedResp *resourcev1.GetPresignedURLResponse
	presignedErr  error
}

func (m *resourceClientMock) PutFile(_ context.Context, req *resourcev1.PutFileRequest, _ ...grpc.CallOption) (*resourcev1.PutFileResponse, error) {
	m.lastPutFileReq = req
	return &resourcev1.PutFileResponse{
		Attach: &resourcev1.AttachInfo{
			Id:           88002,
			TenantId:     "000000",
			Name:         "000000/20261210/" + req.GetOriginalFilename(),
			OriginalName: req.GetOriginalFilename(),
			Remark:       req.GetRemark(),
			AttachSize:   req.GetSize(),
			ContentType:  req.GetContentType(),
			Status:       1,
		},
	}, nil
}

func (m *resourceClientMock) GetUploadChannel(context.Context, *resourcev1.GetUploadChannelRequest, ...grpc.CallOption) (*resourcev1.GetUploadChannelResponse, error) {
	return &resourcev1.GetUploadChannelResponse{
		Mode:          "presigned_put",
		StorageDriver: "minio",
		OssCode:       "minio-prod",
		MaxFileSize:   104857600,
	}, nil
}

func (m *resourceClientMock) GetAttachSummary(context.Context, *resourcev1.GetAttachSummaryRequest, ...grpc.CallOption) (*resourcev1.GetAttachSummaryResponse, error) {
	return &resourcev1.GetAttachSummaryResponse{
		All:      12,
		Enabled:  9,
		Disabled: 3,
		Unbound:  2,
	}, nil
}

func (m *resourceClientMock) InitDirectUpload(_ context.Context, req *resourcev1.InitDirectUploadRequest, _ ...grpc.CallOption) (*resourcev1.InitDirectUploadResponse, error) {
	m.lastInitReq = req
	return &resourcev1.InitDirectUploadResponse{
		Mode:            "presigned_put",
		UploadId:        99001,
		ObjectKey:       "000000/20261210/demo.png",
		UploadUrl:       "https://oss.example.com/blade/000000/20261210/demo.png?X-Amz-Signature=abc",
		Method:          http.MethodPut,
		RequiredHeaders: map[string]string{"Content-Type": req.GetContentType()},
		Expires:         900,
		MaxFileSize:     104857600,
	}, nil
}

func (m *resourceClientMock) CompleteDirectUpload(_ context.Context, req *resourcev1.CompleteDirectUploadRequest, _ ...grpc.CallOption) (*resourcev1.CompleteDirectUploadResponse, error) {
	m.lastCompleteReq = req
	return &resourcev1.CompleteDirectUploadResponse{
		Attach: &resourcev1.AttachInfo{
			Id:              88001,
			TenantId:        "000000",
			Name:            "000000/20261210/demo.png",
			OriginalName:    "demo.png",
			Extension:       "png",
			AttachSize:      1024,
			ContentType:     "image/png",
			Remark:          "封面图",
			Status:          1,
			CreateUser:      1001,
			CreateTime:      "2026-12-10 12:00:00",
			UpdateTime:      "2026-12-10 12:00:00",
			StorageConfigId: 77001,
			StorageState:    "config",
		},
	}, nil
}

func (m *resourceClientMock) AbortDirectUpload(_ context.Context, req *resourcev1.AbortDirectUploadRequest, _ ...grpc.CallOption) (*resourcev1.AbortDirectUploadResponse, error) {
	m.lastAbortReq = req
	return &resourcev1.AbortDirectUploadResponse{Success: true}, nil
}

func (m *resourceClientMock) GetPresignedURL(_ context.Context, req *resourcev1.GetPresignedURLRequest, _ ...grpc.CallOption) (*resourcev1.GetPresignedURLResponse, error) {
	m.lastPresignedReq = req
	if m.presignedErr != nil {
		return nil, m.presignedErr
	}
	if m.presignedResp != nil {
		return m.presignedResp, nil
	}
	return &resourcev1.GetPresignedURLResponse{
		ObjectKey:     "000000/20261210/demo.png",
		Url:           "https://oss.example.com/blade/000000/20261210/demo.png?response-content-disposition=attachment",
		Method:        http.MethodGet,
		Expires:       req.GetExpires(),
		Direct:        true,
		StorageDriver: "minio",
	}, nil
}

func (m *resourceClientMock) ListAttaches(_ context.Context, req *resourcev1.ListAttachesRequest, _ ...grpc.CallOption) (*resourcev1.ListAttachesResponse, error) {
	m.lastListAttachesReq = req
	return &resourcev1.ListAttachesResponse{
		Total:   1,
		Current: req.GetCurrent(),
		Size:    req.GetSize(),
		Records: []*resourcev1.AttachInfo{
			{
				Id:              88001,
				TenantId:        "000000",
				Name:            "000000/20261210/demo.png",
				OriginalName:    "demo.png",
				Extension:       "png",
				AttachSize:      1024,
				ContentType:     "image/png",
				Remark:          "封面图",
				Status:          1,
				CreateTime:      "2026-12-10 12:00:00",
				UpdateTime:      "2026-12-10 12:05:00",
				StorageConfigId: 77001,
				StorageState:    "config",
			},
		},
	}, nil
}

func (m *resourceClientMock) GetAttachDetail(_ context.Context, req *resourcev1.GetAttachDetailRequest, _ ...grpc.CallOption) (*resourcev1.GetAttachDetailResponse, error) {
	m.lastDetailReq = req
	return &resourcev1.GetAttachDetailResponse{
		Attach: &resourcev1.AttachInfo{
			Id:              req.GetId(),
			TenantId:        "000000",
			Name:            "000000/20261210/demo.png",
			OriginalName:    "demo.png",
			Extension:       "png",
			AttachSize:      1024,
			ContentType:     "image/png",
			Remark:          "详情备注",
			Status:          1,
			CreateTime:      "2026-12-10 12:00:00",
			UpdateTime:      "2026-12-10 12:05:00",
			StorageConfigId: 77001,
			StorageState:    "config",
		},
	}, nil
}

func (m *resourceClientMock) UpdateAttach(_ context.Context, req *resourcev1.UpdateAttachRequest, _ ...grpc.CallOption) (*resourcev1.UpdateAttachResponse, error) {
	m.lastUpdateReq = req
	return &resourcev1.UpdateAttachResponse{
		Attach: &resourcev1.AttachInfo{
			Id:           req.GetId(),
			TenantId:     "000000",
			Name:         "000000/20261210/demo.png",
			OriginalName: req.GetOriginalName(),
			Remark:       req.GetRemark(),
			Status:       1,
			UpdateTime:   "2026-12-10 12:10:00",
		},
	}, nil
}

func (m *resourceClientMock) UpdateAttachStatus(_ context.Context, req *resourcev1.UpdateAttachStatusRequest, _ ...grpc.CallOption) (*resourcev1.UpdateAttachStatusResponse, error) {
	m.lastStatusReq = req
	return &resourcev1.UpdateAttachStatusResponse{
		Attach: &resourcev1.AttachInfo{
			Id:         req.GetId(),
			TenantId:   "000000",
			Status:     req.GetStatus(),
			UpdateTime: "2026-12-10 12:15:00",
		},
	}, nil
}

func setupResourceGatewayHTTP(t *testing.T, perms []string) (*rest.Server, *resourceClientMock, string) {
	t.Helper()
	jwtHandler, err := jwt.NewJWTHandler("resource-gateway-test-secret-32b!", time.Hour, 2*time.Hour, "blade")
	require.NoError(t, err)
	tok, err := jwtHandler.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   1001,
		DeptID:   100,
		RoleID:   "2002",
		RoleName: "operator",
		Account:  "res_ops",
		UserName: "资源运维",
	})
	require.NoError(t, err)

	identity := &resourceIdentityStub{role: "operator", perms: perms}
	resMock := &resourceClientMock{}
	auditRec := auditlog.NewMemoryRecorder()
	errRec := errorlog.NewMemoryRecorder()

	svcCtx := &svc.ServiceContext{
		Config:         config.Config{},
		JWTHandler:     jwtHandler,
		TokenValidator: jwtHandler,
		SystemClient:   identity,
		ResourceClient: resMock,
		AuditRecorder:  auditRec,
		AuditPipeline:  auditRec,
		ErrorRecorder:  errRec,
		ErrorPipeline:  errRec,
	}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	_ = registerHandlers(server, svcCtx)
	return server, resMock, tok.AccessToken
}

func doResourceGW(server *rest.Server, method, path, body, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = "198.51.100.77:54321"
	req.Header.Set("Blade-Tenant-Id", "000000")
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Blade-Auth", "bearer "+token)
	}
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	return rec
}

func TestResourceGateway_DirectUploadAndPresign(t *testing.T) {
	server, resMock, token := setupResourceGatewayHTTP(t, nil)

	// 1. InitDirectUpload 转发与 snake_case JSON 输出
	initRec := doResourceGW(server, http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init",
		`{"original_filename":"demo.png","size":1024,"content_type":"image/png","remark":"封面图"}`, token)
	require.Equal(t, http.StatusOK, initRec.Code)
	require.NotNil(t, resMock.lastInitReq)
	require.Equal(t, "demo.png", resMock.lastInitReq.GetOriginalFilename())
	require.Equal(t, int64(1024), resMock.lastInitReq.GetSize())

	var initEnv struct {
		Code int `json:"code"`
		Data struct {
			Mode      string `json:"mode"`
			UploadID  string `json:"upload_id"`
			ObjectKey string `json:"object_key"`
			UploadURL string `json:"upload_url"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(initRec.Body.Bytes(), &initEnv))
	require.Equal(t, 200, initEnv.Code)
	require.Equal(t, "presigned_put", initEnv.Data.Mode)
	require.Equal(t, "99001", initEnv.Data.UploadID)

	// 2. CompleteDirectUpload 通过 VO_ADAPTER 展平返回 AttachInfoVO（含 remark 与 update_time）
	compRec := doResourceGW(server, http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		`{"upload_id":"99001"}`, token)
	require.Equal(t, http.StatusOK, compRec.Code)
	require.Equal(t, int64(99001), resMock.lastCompleteReq.GetUploadId())

	var compEnv struct {
		Code int          `json:"code"`
		Data AttachInfoVO `json:"data"`
	}
	require.NoError(t, json.Unmarshal(compRec.Body.Bytes(), &compEnv))
	require.Equal(t, "88001", compEnv.Data.ID.String())
	require.Equal(t, "封面图", compEnv.Data.Remark)
	require.Equal(t, "2026-12-10 12:00:00", compEnv.Data.UpdateTime)

	// 3. AbortDirectUpload
	abortRec := doResourceGW(server, http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/abort",
		`{"upload_id":"99001"}`, token)
	require.Equal(t, http.StatusOK, abortRec.Code)
	require.Equal(t, int64(99001), resMock.lastAbortReq.GetUploadId())

	// 4. GetPresignedURL 解析 attach_id / disposition=attachment 并返回 direct 与 storage_driver
	presignRec := doResourceGW(server, http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?attachId=88001&disposition=attachment&expires=3600", "", token)
	require.Equal(t, http.StatusOK, presignRec.Code)
	require.Equal(t, http.MethodGet, resMock.lastPresignedReq.GetMethod())
	require.Equal(t, int64(88001), resMock.lastPresignedReq.GetAttachId())
	require.Equal(t, "attachment", resMock.lastPresignedReq.GetDisposition())
	require.Equal(t, int64(3600), resMock.lastPresignedReq.GetExpires())

	var presignEnv struct {
		Code int            `json:"code"`
		Data PresignedURLVO `json:"data"`
	}
	require.NoError(t, json.Unmarshal(presignRec.Body.Bytes(), &presignEnv))
	require.True(t, presignEnv.Data.Direct)
	require.Equal(t, "minio", presignEnv.Data.StorageDriver)

	// 5. GetPresignedURL 非法 disposition 返回业务错误码 400
	badDispRec := doResourceGW(server, http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?attach_id=88001&disposition=exec", "", token)
	require.Equal(t, http.StatusOK, badDispRec.Code)
	var badDispEnv struct {
		Code int `json:"code"`
	}
	require.NoError(t, json.Unmarshal(badDispRec.Body.Bytes(), &badDispEnv))
	require.Equal(t, xerr.RequestParamError, badDispEnv.Code)

	// 6. GetPresignedURL 48507 停用拦截业务码透传
	resMock.presignedErr = xerr.ToGrpcError(xerr.NewCode(xerr.ResourceAttachDisabled))
	disabledRec := doResourceGW(server, http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?attach_id=88001&disposition=inline", "", token)
	var disabledEnv struct {
		Code int `json:"code"`
	}
	require.NoError(t, json.Unmarshal(disabledRec.Body.Bytes(), &disabledEnv))
	require.Equal(t, xerr.ResourceAttachDisabled, disabledEnv.Code)
}

func TestResourceGateway_AttachCRUDAndPermissions(t *testing.T) {
	// 仅有 attach:list 无 attach:edit 的角色
	listOnlyServer, _, listOnlyToken := setupResourceGatewayHTTP(t, []string{"attach:list"})
	detailRec := doResourceGW(listOnlyServer, http.MethodGet, "/blade-resource/attach/detail?id=88001", "", listOnlyToken)
	require.Equal(t, http.StatusOK, detailRec.Code)

	forbiddenUpdate := doResourceGW(listOnlyServer, http.MethodPost, "/blade-resource/attach/update",
		`{"id":"88001","original_name":"renamed.png","remark":"updated"}`, listOnlyToken)
	require.Equal(t, http.StatusForbidden, forbiddenUpdate.Code)

	forbiddenStatus := doResourceGW(listOnlyServer, http.MethodPost, "/blade-resource/attach/status",
		`{"id":"88001","status":2}`, listOnlyToken)
	require.Equal(t, http.StatusForbidden, forbiddenStatus.Code)

	// 同时拥有 attach:list + attach:edit 的角色
	adminServer, resMock, adminToken := setupResourceGatewayHTTP(t, []string{"attach:list", "attach:edit"})

	listRec := doResourceGW(adminServer, http.MethodGet, "/blade-resource/attach/list?current=1&size=20&status=1&storage_state=config", "", adminToken)
	require.Equal(t, http.StatusOK, listRec.Code)
	require.Equal(t, int32(1), resMock.lastListAttachesReq.GetStatus())
	require.Equal(t, "config", resMock.lastListAttachesReq.GetStorageState())

	updateRec := doResourceGW(adminServer, http.MethodPost, "/blade-resource/attach/update",
		`{"id":"88001","original_name":"renamed.png","remark":"updated"}`, adminToken)
	require.Equal(t, http.StatusOK, updateRec.Code)
	require.Equal(t, int64(88001), resMock.lastUpdateReq.GetId())
	require.Equal(t, "renamed.png", resMock.lastUpdateReq.GetOriginalName())
	require.Equal(t, "updated", resMock.lastUpdateReq.GetRemark())

	statusRec := doResourceGW(adminServer, http.MethodPost, "/blade-resource/attach/status",
		`{"id":"88001","status":2}`, adminToken)
	require.Equal(t, http.StatusOK, statusRec.Code)
	require.Equal(t, int64(88001), resMock.lastStatusReq.GetId())
	require.Equal(t, int32(2), resMock.lastStatusReq.GetStatus())

	// OSS 配置列表 VO 映射：包含新字段且 secret_key 保持脱敏
	page := toListOssConfigsVO(&resourcev1.ListOssConfigsResponse{
		Total:   1,
		Current: 1,
		Size:    10,
		Records: []*resourcev1.OssConfigInfo{
			{
				Id:             77001,
				TenantId:       "000000",
				Category:       "minio",
				OssCode:        "minio-prod",
				Endpoint:       "http://10.0.0.10:9000",
				PublicEndpoint: "https://cdn.example.com",
				UsePathStyle:   0,
				MaxFileSize:    209715200,
				AccessKey:      "ak",
				SecretKey:      "super-secret-value",
				Status:         2,
			},
		},
	})
	require.Len(t, page.Records, 1)
	vo := page.Records[0]
	require.Equal(t, "https://cdn.example.com", vo.PublicEndpoint)
	require.Equal(t, int32(0), vo.UsePathStyle)
	require.Equal(t, int64(209715200), vo.MaxFileSize)
	require.Equal(t, "******", vo.SecretKey)
}

func TestResourceGateway_PutFileRemark_UploadChannel_And_Summary(t *testing.T) {
	// 1. 无权限普通登录用户可调用 upload-channel 与 put-file，但 attach/summary 被 403 拦截
	basicServer, basicMock, basicToken := setupResourceGatewayHTTP(t, nil)

	chRec := doResourceGW(basicServer, http.MethodGet, "/blade-resource/oss/endpoint/upload-channel", "", basicToken)
	require.Equal(t, http.StatusOK, chRec.Code)
	var chEnv struct {
		Code int `json:"code"`
		Data struct {
			Mode          string `json:"mode"`
			StorageDriver string `json:"storage_driver"`
			OssCode       string `json:"oss_code"`
			MaxFileSize   string `json:"max_file_size"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(chRec.Body.Bytes(), &chEnv))
	require.Equal(t, 200, chEnv.Code)
	require.Equal(t, "presigned_put", chEnv.Data.Mode)
	require.Equal(t, "minio", chEnv.Data.StorageDriver)
	require.Equal(t, "minio-prod", chEnv.Data.OssCode)
	require.Equal(t, "104857600", chEnv.Data.MaxFileSize)

	noPermSummary := doResourceGW(basicServer, http.MethodGet, "/blade-resource/attach/summary", "", basicToken)
	require.Equal(t, http.StatusForbidden, noPermSummary.Code)

	// 2. put-file multipart 透传 remark
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("file", "note.txt")
	require.NoError(t, err)
	_, err = part.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, mw.WriteField("remark", "本地代理备注"))
	require.NoError(t, mw.Close())

	putReq := httptest.NewRequest(http.MethodPost, "/blade-resource/oss/endpoint/put-file", &body)
	putReq.RemoteAddr = "198.51.100.77:54321"
	putReq.Header.Set("Blade-Tenant-Id", "000000")
	putReq.Header.Set("Blade-Auth", "bearer "+basicToken)
	putReq.Header.Set("Content-Type", mw.FormDataContentType())
	putRec := httptest.NewRecorder()
	basicServer.ServeHTTP(putRec, putReq)
	require.Equal(t, http.StatusOK, putRec.Code)
	require.NotNil(t, basicMock.lastPutFileReq)
	require.Equal(t, "本地代理备注", basicMock.lastPutFileReq.GetRemark())
	var putEnv struct {
		Code int          `json:"code"`
		Data AttachInfoVO `json:"data"`
	}
	require.NoError(t, json.Unmarshal(putRec.Body.Bytes(), &putEnv))
	require.Equal(t, 200, putEnv.Code)
	require.Equal(t, "本地代理备注", putEnv.Data.Remark)

	// 3. attach:list 角色可调用 attach/summary
	listServer, _, listToken := setupResourceGatewayHTTP(t, []string{"attach:list"})
	sumRec := doResourceGW(listServer, http.MethodGet, "/blade-resource/attach/summary", "", listToken)
	require.Equal(t, http.StatusOK, sumRec.Code)
	var sumEnv struct {
		Code int `json:"code"`
		Data struct {
			All      string `json:"all"`
			Enabled  string `json:"enabled"`
			Disabled string `json:"disabled"`
			Unbound  string `json:"unbound"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(sumRec.Body.Bytes(), &sumEnv))
	require.Equal(t, 200, sumEnv.Code)
	require.Equal(t, "12", sumEnv.Data.All)
	require.Equal(t, "9", sumEnv.Data.Enabled)
	require.Equal(t, "3", sumEnv.Data.Disabled)
	require.Equal(t, "2", sumEnv.Data.Unbound)
}
