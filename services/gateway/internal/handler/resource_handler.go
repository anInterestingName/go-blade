// Package handler 实现资源与附件管理微服务 (service-resource) 相关的网关 HTTP 路由处理器。
package handler

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"context"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

const errResourceUnavailable = "下游 Resource 资源服务不可用"

// handlePutFile 代理上传文件并落盘附件元数据，资源服务未配置时明确返回可重试失败。
func handlePutFile(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if svcCtx.ResourceClient == nil {
			response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.ServiceUnavailable, errResourceUnavailable))
			return
		}
		ctx := r.Context()
		if headerTenant := strings.TrimSpace(r.Header.Get(tenant.HeaderTenantID)); headerTenant != "" && tenant.FromTenant(ctx) == tenant.DefaultTenantID {
			ctx = tenant.WithTenant(ctx, headerTenant)
		}

		r.Body = http.MaxBytesReader(w, r.Body, oss.DefaultMaxFileSize+65536)
		if err := r.ParseMultipartForm(oss.DefaultMaxFileSize); err != nil {
			response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "解析上传表单失败，请确认使用 multipart/form-data 格式且文件未超限", "Could not read the upload form. Use multipart/form-data and check the file size."))
			return
		}
		if r.MultipartForm != nil {
			defer func() {
				_ = r.MultipartForm.RemoveAll()
			}()
		}

		file, header, err := r.FormFile("file")
		if err != nil {
			response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "未找到上传文件字段 file", "The upload form must include a file field"))
			return
		}
		defer func() {
			_ = file.Close()
		}()

		limited := io.LimitReader(file, oss.DefaultMaxFileSize+1)
		data, err := io.ReadAll(limited)
		if err != nil {
			response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "读取上传文件内容失败", "Could not read the uploaded file"))
			return
		}
		if int64(len(data)) > oss.DefaultMaxFileSize {
			message := fmt.Sprintf(i18n.Text(ctx, "文件大小超出限制（最大允许 %d 字节）", "The file exceeds the limit of %d bytes"), oss.DefaultMaxFileSize)
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, message))
			return
		}

		contentType := header.Header.Get("Content-Type")
		ossCode := strings.TrimSpace(r.URL.Query().Get("code"))
		if ossCode == "" {
			ossCode = strings.TrimSpace(r.FormValue("code"))
		}

		rpcResp, err := svcCtx.ResourceClient.PutFile(ctx, &resourcev1.PutFileRequest{
			OriginalFilename: header.Filename,
			Content:          data,
			Size:             int64(len(data)),
			ContentType:      contentType,
			OssCode:          ossCode,
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}

		a := rpcResp.GetAttach()
		if a == nil {
			response.ResultResponse(ctx, w, nil, nil)
			return
		}
		vo := &AttachInfoVO{
			ID:              snowflake.ID(a.GetId()),
			TenantID:        a.GetTenantId(),
			Link:            a.GetLink(),
			Domain:          a.GetDomain(),
			Name:            a.GetName(),
			OriginalName:    a.GetOriginalName(),
			Extension:       a.GetExtension(),
			Size:            a.GetAttachSize(),
			AttachSize:      a.GetAttachSize(),
			ContentType:     a.GetContentType(),
			Status:          a.GetStatus(),
			CreateUser:      snowflake.ID(a.GetCreateUser()),
			CreateDept:      snowflake.ID(a.GetCreateDept()),
			CreateTime:      a.GetCreateTime(),
			StorageConfigID: snowflake.ID(a.GetStorageConfigId()),
			StorageState:    a.GetStorageState(),
		}
		response.ResultResponse(ctx, w, vo, nil)
	}
}

// handleGetPresignedURL 代理获取多租户隔离对象的预签名上传或下载链接。
func handleGetPresignedURL(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if svcCtx.ResourceClient == nil {
			response.ResultResponse(r.Context(), w, nil, xerr.NewCodeError(xerr.ServiceUnavailable, errResourceUnavailable))
			return
		}
		ctx := r.Context()
		if headerTenant := strings.TrimSpace(r.Header.Get(tenant.HeaderTenantID)); headerTenant != "" && tenant.FromTenant(ctx) == tenant.DefaultTenantID {
			ctx = tenant.WithTenant(ctx, headerTenant)
		}

		query := r.URL.Query()
		method := strings.ToUpper(strings.TrimSpace(query.Get("method")))
		filename := strings.TrimSpace(query.Get("filename"))
		if filename == "" {
			filename = strings.TrimSpace(query.Get("originalFilename"))
		}
		objectKey := strings.TrimSpace(query.Get("objectKey"))
		if objectKey == "" {
			objectKey = strings.TrimSpace(query.Get("key"))
		}
		if objectKey == "" {
			objectKey = strings.TrimSpace(query.Get("name"))
		}
		if method == "" {
			if objectKey != "" {
				method = http.MethodGet
			} else {
				method = http.MethodPut
			}
		}

		var expires int64 = int64(oss.DefaultPresignExpires.Seconds())
		if expStr := strings.TrimSpace(query.Get("expires")); expStr != "" {
			sec, err := strconv.ParseInt(expStr, 10, 64)
			if err != nil || sec <= 0 {
				response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "无效的 expires 参数", "Invalid expires parameter"))
				return
			}
			expires = sec
		}

		rpcResp, err := svcCtx.ResourceClient.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
			Method:    method,
			Filename:  filename,
			ObjectKey: objectKey,
			Expires:   expires,
		})
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		response.ResultResponse(ctx, w, &oss.PresignedURLData{
			ObjectKey: rpcResp.GetObjectKey(),
			URL:       rpcResp.GetUrl(),
			Method:    rpcResp.GetMethod(),
			Expires:   rpcResp.GetExpires(),
		}, nil)
	}
}

// handleListAttaches 代理分页查询附件元数据列表。
func handleListAttaches(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.ResourceClient },
		errResourceUnavailable,
		func(r *http.Request) (*resourcev1.ListAttachesRequest, error) {
			origName := strings.TrimSpace(r.URL.Query().Get("originalName"))
			if origName == "" {
				origName = strings.TrimSpace(r.URL.Query().Get("original_name"))
			}
			if origName == "" {
				origName = strings.TrimSpace(r.URL.Query().Get("name"))
			}
			return &resourcev1.ListAttachesRequest{
				Current:      parseQueryInt64(r, "current", 1),
				Size:         parseQueryInt64(r, "size", 10),
				OriginalName: origName,
				Extension:    strings.TrimSpace(r.URL.Query().Get("extension")),
			}, nil
		},
		func(ctx context.Context, in *resourcev1.ListAttachesRequest, opts ...grpc.CallOption) (*resourcev1.ListAttachesResponse, error) {
			return svcCtx.ResourceClient.ListAttaches(ctx, in, opts...)
		},
		func(rpcResp *resourcev1.ListAttachesResponse) *response.IPage[*AttachInfoVO] {
			records := make([]*AttachInfoVO, 0, len(rpcResp.GetRecords()))
			for _, a := range rpcResp.GetRecords() {
				if a == nil {
					continue
				}
				records = append(records, &AttachInfoVO{
					ID:              snowflake.ID(a.GetId()),
					TenantID:        a.GetTenantId(),
					Link:            a.GetLink(),
					Domain:          a.GetDomain(),
					Name:            a.GetName(),
					OriginalName:    a.GetOriginalName(),
					Extension:       a.GetExtension(),
					Size:            a.GetAttachSize(),
					AttachSize:      a.GetAttachSize(),
					ContentType:     a.GetContentType(),
					Status:          a.GetStatus(),
					CreateUser:      snowflake.ID(a.GetCreateUser()),
					CreateDept:      snowflake.ID(a.GetCreateDept()),
					CreateTime:      a.GetCreateTime(),
					StorageConfigID: snowflake.ID(a.GetStorageConfigId()),
					StorageState:    a.GetStorageState(),
				})
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// toAttachDeleteVO 将批量删除附件的 RPC 响应适配为兼容 VO。
func toAttachDeleteVO(rpcResp *resourcev1.DeleteAttachesResponse) *AttachDeleteVO {
	result := &AttachDeleteVO{Affected: rpcResp.GetAffected(), Results: make([]AttachDeleteItemVO, 0, len(rpcResp.Results))}
	for _, item := range rpcResp.Results {
		result.Results = append(result.Results, AttachDeleteItemVO{ID: snowflake.ID(item.Id), State: item.State, Message: item.Message})
	}
	return result
}

// handleListOssConfigs 代理分页查询多租户 OSS 配置列表（SecretKey 自动掩码脱敏）。
func handleListOssConfigs(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return HandleQueryToGRPC(
		func() any { return svcCtx.ResourceClient },
		errResourceUnavailable,
		func(r *http.Request) (*resourcev1.ListOssConfigsRequest, error) {
			ossCode := strings.TrimSpace(r.URL.Query().Get("ossCode"))
			if ossCode == "" {
				ossCode = strings.TrimSpace(r.URL.Query().Get("oss_code"))
			}
			return &resourcev1.ListOssConfigsRequest{
				Current:  parseQueryInt64(r, "current", 1),
				Size:     parseQueryInt64(r, "size", 10),
				Category: strings.TrimSpace(r.URL.Query().Get("category")),
				OssCode:  ossCode,
			}, nil
		},
		func(ctx context.Context, in *resourcev1.ListOssConfigsRequest, opts ...grpc.CallOption) (*resourcev1.ListOssConfigsResponse, error) {
			return svcCtx.ResourceClient.ListOssConfigs(ctx, in, opts...)
		},
		func(rpcResp *resourcev1.ListOssConfigsResponse) *response.IPage[*OssConfigInfoVO] {
			records := make([]*OssConfigInfoVO, 0, len(rpcResp.GetRecords()))
			for _, c := range rpcResp.GetRecords() {
				if c == nil {
					continue
				}
				vo := &OssConfigInfoVO{
					ID:         snowflake.ID(c.GetId()),
					TenantID:   c.GetTenantId(),
					Category:   c.GetCategory(),
					OssCode:    c.GetOssCode(),
					Endpoint:   c.GetEndpoint(),
					AccessKey:  c.GetAccessKey(),
					SecretKey:  c.GetSecretKey(),
					BucketName: c.GetBucketName(),
					Region:     c.GetRegion(),
					BaseDir:    c.GetBaseDir(),
					Remark:     c.GetRemark(),
					Status:     c.GetStatus(),
					CreateTime: c.GetCreateTime(),
				}
				crypto.MaskStruct(vo)
				records = append(records, vo)
			}
			return response.NewIPage(records, rpcResp.GetTotal(), rpcResp.GetCurrent(), rpcResp.GetSize())
		},
	)
}

// handleEnableOssConfig 代理启用指定的多租户 OSS 配置。
func handleEnableOssConfig(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type enableReq struct {
		ID snowflake.ID `json:"id"`
	}
	return HandleQueryToGRPC(
		func() any { return svcCtx.ResourceClient }, errResourceUnavailable,
		func(r *http.Request) (*resourcev1.EnableOssConfigRequest, error) {
			id := parseQueryInt64(r, "id", 0)
			if id <= 0 {
				var body enableReq
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "启用参数无效")
				}
				id = body.ID.Int64()
			}
			if id <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "请选择配置")
			}
			return &resourcev1.EnableOssConfigRequest{Id: id}, nil
		},
		func(ctx context.Context, in *resourcev1.EnableOssConfigRequest, opts ...grpc.CallOption) (*resourcev1.EnableOssConfigResponse, error) {
			return svcCtx.ResourceClient.EnableOssConfig(ctx, in, opts...)
		},
		func(out *resourcev1.EnableOssConfigResponse) map[string]bool {
			return map[string]bool{"success": out.Success}
		},
	)
}

// handleBindAttachmentStorage 将显式核对请求通过泛型桥接转发给 Resource。
func handleBindAttachmentStorage(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type request struct {
		ID              snowflake.ID  `json:"id"`
		StorageConfigID *snowflake.ID `json:"storage_config_id"`
	}
	return HandleJSONToGRPC(func() any { return svcCtx.ResourceClient }, errResourceUnavailable,
		func(ctx context.Context, req *request) (*resourcev1.BindAttachmentStorageRequest, error) {
			if req.StorageConfigID == nil {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "必须显式指定原存储配置ID")
			}
			return &resourcev1.BindAttachmentStorageRequest{Id: req.ID.Int64(), StorageConfigId: req.StorageConfigID.Int64()}, nil
		},
		func(ctx context.Context, req *resourcev1.BindAttachmentStorageRequest, opts ...grpc.CallOption) (*resourcev1.BindAttachmentStorageResponse, error) {
			return svcCtx.ResourceClient.BindAttachmentStorage(ctx, req, opts...)
		},
		func(out *resourcev1.BindAttachmentStorageResponse) map[string]any {
			return map[string]any{"id": snowflake.ID(out.Attach.Id), "storage_config_id": snowflake.ID(out.Attach.StorageConfigId), "storage_state": out.Attach.StorageState}
		},
	)
}
