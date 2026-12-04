// Package server 实现客户端目录、实时权限复核和可恢复协议操作。
package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type clientOperator struct {
	*jwt.BladeClaims
	platform bool
}

func (s *AuthServer) clientActor(ctx context.Context, action string) (*clientOperator, error) {
	c := jwt.FromClaims(ctx)
	if c == nil || c.UserID <= 0 || c.TenantID != tenant.FromTenant(ctx) {
		return nil, status.Error(codes.Unauthenticated, "缺少有效身份")
	}
	if s.svcCtx.SystemClient == nil || s.svcCtx.DB == nil || s.svcCtx.ClientAdmin == nil {
		return nil, status.Error(codes.Unavailable, "客户端管理未配置")
	}
	actor, err := s.svcCtx.SystemClient.GetUser(ctx, &systemv1.GetUserRequest{UserId: c.UserID})
	if err != nil {
		return nil, err
	}
	if actor == nil || actor.User == nil || actor.User.Status != 1 || actor.User.TenantId != c.TenantID {
		return nil, status.Error(codes.PermissionDenied, "账号不可用")
	}
	allowed := slices.Contains(actor.Roles, "admin") || slices.Contains(actor.Roles, "administrator")
	for _, p := range actor.Permissions {
		if p == "client:"+action || p == "*" || p == "*:*:*" {
			allowed = true
		}
	}
	if !allowed {
		return nil, status.Error(codes.PermissionDenied, "缺少客户端操作权限")
	}
	return &clientOperator{BladeClaims: c, platform: c.TenantID == tenant.DefaultTenantID && slices.Contains(actor.Roles, "administrator")}, nil
}

func clientInfo(row model.ClientRecord) *authv1.ClientInfo {
	out := &authv1.ClientInfo{}
	_ = json.Unmarshal([]byte(row.Metadata), out)
	if row.TokenPolicy != "" && row.TokenPolicy != "{}" {
		policy := &authv1.ClientTokenPolicy{}
		if json.Unmarshal([]byte(row.TokenPolicy), policy) == nil {
			out.TokenPolicy = policy
		}
	}
	out.Id = row.ID.Int64()
	out.ClientId = row.ClientID
	out.Revision = row.Revision
	out.State = row.State
	out.OperationKey = row.OperationKey
	out.OperationAction = row.OperationAction
	return out
}

// ListClients 分页查询当前租户的真实目录，禁止密钥过滤及回显。
func (s *AuthServer) ListClients(ctx context.Context, req *authv1.ListClientsRequest) (*authv1.ListClientsResponse, error) {
	if _, err := s.clientActor(ctx, "view"); err != nil {
		return nil, err
	}
	if req == nil {
		req = &authv1.ListClientsRequest{}
	}
	page, size := req.Current, req.Size
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 10
	}
	if size > 100 {
		size = 100
	}
	if page > 1000000 {
		return nil, status.Error(codes.InvalidArgument, "页码过大")
	}
	q := s.svcCtx.DB.WithContext(ctx).Model(&model.ClientRecord{}).Where("tenant_id = ? AND state <> ?", tenant.FromTenant(ctx), "deleted")
	if req.ClientId != "" {
		q = q.Where("client_id = ?", req.ClientId)
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询客户端失败")
	}
	var rows []model.ClientRecord
	if err := q.Order("id desc").Limit(int(size)).Offset(int((page - 1) * size)).Find(&rows).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询客户端失败")
	}
	out := &authv1.ListClientsResponse{Total: total, Current: page, Size: size}
	for _, row := range rows {
		out.Records = append(out.Records, clientInfo(row))
	}
	return out, nil
}

// GetClient 按本租户不可变记录查询最近操作状态。
func (s *AuthServer) GetClient(ctx context.Context, req *authv1.GetClientRequest) (*authv1.ClientInfo, error) {
	if _, err := s.clientActor(ctx, "view"); err != nil {
		return nil, err
	}
	if req == nil || req.Id <= 0 {
		return nil, status.Error(codes.InvalidArgument, "客户端ID无效")
	}
	var row model.ClientRecord
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant.FromTenant(ctx), req.Id).First(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "客户端不存在")
		}
		return nil, status.Error(codes.Internal, "查询客户端失败")
	}
	out := clientInfo(row)
	if row.State == "failed" || row.State == "pending" {
		var op model.ClientOperation
		if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND operation_key = ?", row.TenantID, row.OperationKey).First(&op).Error; err != nil {
			return nil, status.Error(codes.Unavailable, "回查原操作失败")
		}
		out.RecoveryRequest = &authv1.ClientMutationRequest{}
		if err := json.Unmarshal([]byte(op.RequestBody), out.RecoveryRequest); err != nil {
			return nil, status.Error(codes.Internal, "原操作记录无效")
		}
	}
	return out, nil
}

var operationKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,80}$`)

func (s *AuthServer) validateClient(ctx context.Context, actor *clientOperator, req *authv1.ClientMutationRequest) error {
	if !operationKeyPattern.MatchString(req.OperationKey) {
		return status.Error(codes.InvalidArgument, "操作键格式无效")
	}
	if req.Action != "create" && req.Action != "edit" {
		return nil
	}
	if strings.TrimSpace(req.Name) == "" || len(req.Name) > 100 || len(req.Scopes) == 0 || len(req.Scopes) > 20 {
		return status.Error(codes.InvalidArgument, "名称或授权范围无效")
	}
	for _, scope := range req.Scopes {
		if !slices.Contains(s.svcCtx.Config.Auth.ClientScopes, scope) || strings.ContainsAny(scope, " \t\r\n") {
			return status.Error(codes.InvalidArgument, "授权范围未列入部署白名单")
		}
		if scope == jwt.RPCMachineScope || strings.HasPrefix(scope, jwt.RPCScopePrefix+"tenant:") || (strings.HasPrefix(scope, jwt.RPCScopePrefix) && (req.Kind != "machine" || !actor.platform)) {
			return status.Error(codes.PermissionDenied, "该授权范围仅可通过内部 RPC 客户端策略授予")
		}
	}
	if req.Kind == "machine" {
		if len(req.RedirectUris) > 0 || req.RefreshEnabled {
			return status.Error(codes.InvalidArgument, "机器客户端不允许回调或刷新授权")
		}
		return s.validateTokenPolicy(ctx, actor, req)
	}
	if req.Kind != "web" || len(req.RedirectUris) == 0 || len(req.RedirectUris) > 10 {
		return status.Error(codes.InvalidArgument, "客户端类型或回调无效")
	}
	for _, raw := range req.RedirectUris {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || strings.Contains(raw, "*") || (u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1"))) || !slices.Contains(s.svcCtx.Config.Auth.ClientRedirectURIs, raw) {
			return status.Error(codes.InvalidArgument, "回调地址未列入精确白名单")
		}
	}
	return s.validateTokenPolicy(ctx, actor, req)
}

// MutateClient 先持久化意图，再执行有界远端操作；重试复用原操作键和确定性凭据。
func (s *AuthServer) MutateClient(ctx context.Context, req *authv1.ClientMutationRequest) (*authv1.ClientMutationResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "请求不能为空")
	}
	actions := map[string]string{"create": "create", "edit": "edit", "rotate": "rotate", "revoke": "rotate", "delete": "delete"}
	perm, ok := actions[req.Action]
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "操作类型无效")
	}
	actor, err := s.clientActor(ctx, perm)
	if err != nil {
		return nil, err
	}
	if err = s.validateClient(ctx, actor, req); err != nil {
		return nil, err
	}
	if len(s.svcCtx.Config.Auth.ClientSecretKey) < 32 {
		return nil, status.Error(codes.Unavailable, "客户端凭据派生密钥未配置")
	}
	raw, _ := json.Marshal(req)
	digest := sha256.Sum256(raw)
	hash := hex.EncodeToString(digest[:])
	now := time.Now().Unix()
	lease := now + 30
	var row model.ClientRecord
	var op model.ClientOperation
	replay := false
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		e := tx.Where("tenant_id = ? AND operation_key = ?", actor.TenantID, req.OperationKey).First(&op).Error
		if e == nil {
			if op.RequestHash != hash || op.ActorID.Int64() != actor.UserID {
				return status.Error(codes.AlreadyExists, "操作键已被其他请求使用")
			}
			if e = tx.Where("tenant_id = ? AND id = ?", actor.TenantID, op.RecordID).First(&row).Error; e != nil {
				return e
			}
			if op.State == "succeeded" {
				replay = true
				return nil
			}
			if row.OperationKey != req.OperationKey {
				return status.Error(codes.Aborted, "请先回查最新操作")
			}
		} else if !errors.Is(e, gorm.ErrRecordNotFound) {
			return e
		} else {
			if req.Action == "create" {
				id := snowflake.NextID()
				meta, _ := json.Marshal(&authv1.ClientInfo{Name: req.Name, Kind: req.Kind, Scopes: req.Scopes, RedirectUris: req.RedirectUris, RefreshEnabled: req.RefreshEnabled})
				row = model.ClientRecord{ID: id, TenantID: actor.TenantID, ClientID: "blade-" + id.String(), Metadata: string(meta), State: "new"}
				if e = tx.Create(&row).Error; e != nil {
					return e
				}
			} else {
				if req.Id <= 0 {
					return status.Error(codes.InvalidArgument, "客户端ID无效")
				}
				if e = tx.Where("tenant_id = ? AND id = ?", actor.TenantID, req.Id).First(&row).Error; e != nil {
					if errors.Is(e, gorm.ErrRecordNotFound) {
						return status.Error(codes.NotFound, "客户端不存在")
					}
					return e
				}
				if row.State != "ready" || row.Revision != req.Revision {
					return status.Error(codes.Aborted, "目录版本或状态已变化，请回查")
				}
				if req.Action == "edit" && clientInfo(row).Kind != req.Kind {
					return status.Error(codes.InvalidArgument, "客户端类型不可变更")
				}
			}
			op = model.ClientOperation{ID: snowflake.NextID(), TenantID: actor.TenantID, OperationKey: req.OperationKey, RecordID: row.ID, RequestHash: hash, RequestBody: string(raw), State: "pending", ActorID: snowflake.ID(actor.UserID)}
			if e = tx.Create(&op).Error; e != nil {
				return e
			}
		}
		update := tx.Model(&model.ClientRecord{}).Where("tenant_id = ? AND id = ? AND revision = ? AND state = ? AND operation_key = ? AND lease_until <= ?", actor.TenantID, row.ID, row.Revision, row.State, row.OperationKey, now).Updates(map[string]any{"state": "pending", "operation_key": req.OperationKey, "operation_action": req.Action, "lease_until": lease})
		if update.Error != nil {
			return update.Error
		}
		if update.RowsAffected != 1 {
			return status.Error(codes.Aborted, "操作执行中，请稍后使用原操作键回查")
		}
		return tx.Model(&op).Update("state", "pending").Error
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, err
		}
		return nil, status.Error(codes.Aborted, "保存操作意图失败，请使用原操作键重试")
	}
	if replay {
		return &authv1.ClientMutationResponse{Client: clientInfo(row), Replayed: true}, nil
	}
	info := clientInfo(row)
	if req.Action == "create" || req.Action == "edit" {
		info.Name = req.Name
		info.Kind = req.Kind
		info.Scopes = req.Scopes
		info.RedirectUris = req.RedirectUris
		info.RefreshEnabled = req.RefreshEnabled
		if req.TokenPolicy != nil {
			info.TokenPolicy = req.TokenPolicy
		}
	}
	secret := ""
	if req.Action == "create" || req.Action == "rotate" {
		mac := hmac.New(sha256.New, []byte(s.svcCtx.Config.Auth.ClientSecretKey))
		_, _ = mac.Write([]byte(actor.TenantID + ":" + row.ClientID + ":" + req.OperationKey))
		secret = base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	}
	remoteCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = s.applyClient(remoteCtx, row, info, req.Action, secret, req.TokenPolicy != nil)
	if err != nil {
		recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = s.svcCtx.DB.WithContext(recovery).Transaction(func(tx *gorm.DB) error {
			u := tx.Model(&model.ClientRecord{}).Where("id = ? AND tenant_id = ? AND operation_key = ? AND lease_until = ?", row.ID, actor.TenantID, req.OperationKey, lease).Updates(map[string]any{"state": "failed", "lease_until": 0})
			if u.Error != nil {
				return u.Error
			}
			return tx.Model(&op).Update("state", "failed").Error
		})
		return nil, status.Error(codes.Unavailable, "协议操作未确认完成，请使用原操作键重试或回查")
	}
	state := "ready"
	if req.Action == "delete" {
		state = "deleted"
	}
	policy, _ := json.Marshal(info.GetTokenPolicy())
	if info.GetTokenPolicy() == nil {
		policy = []byte("{}")
	}
	info.TokenPolicy = nil
	meta, _ := json.Marshal(info)
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		u := tx.Model(&model.ClientRecord{}).Where("id = ? AND tenant_id = ? AND operation_key = ? AND lease_until = ?", row.ID, actor.TenantID, req.OperationKey, lease).Updates(map[string]any{"state": state, "metadata": string(meta), "token_policy": string(policy), "revision": row.Revision + 1, "lease_until": 0})
		if u.Error != nil {
			return u.Error
		}
		if u.RowsAffected != 1 {
			return errors.New("lease changed")
		}
		return tx.Model(&op).Update("state", "succeeded").Error
	})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "远端已响应，本地待确认，请保留原操作键重试")
	}
	row.Metadata = string(meta)
	row.TokenPolicy = string(policy)
	row.Revision++
	row.State = state
	row.OperationKey = req.OperationKey
	row.OperationAction = req.Action
	return &authv1.ClientMutationResponse{Client: clientInfo(row), Secret: secret}, nil
}

func (s *AuthServer) applyClient(ctx context.Context, row model.ClientRecord, info *authv1.ClientInfo, action, secret string, updatePolicy bool) error {
	remote, err := s.svcCtx.ClientAdmin.ReadClient(ctx, row.ClientID)
	if err != nil {
		return err
	}
	marker := map[string]string{"blade_tenant": row.TenantID, "blade_record": row.ID.String()}
	if remote != nil && (remote.Metadata["blade_tenant"] != row.TenantID || remote.Metadata["blade_record"] != row.ID.String()) {
		return errors.New("remote mapping mismatch")
	}
	if action == "delete" {
		if err = s.svcCtx.ClientAdmin.RevokeClient(ctx, row.ClientID); err != nil {
			return err
		}
		return s.svcCtx.ClientAdmin.DeleteClient(ctx, row.ClientID)
	}
	if remote == nil && action != "create" {
		return errors.New("remote missing")
	}
	if action == "revoke" {
		return s.svcCtx.ClientAdmin.RevokeClient(ctx, row.ClientID)
	}
	if action == "rotate" {
		if err = s.svcCtx.ClientAdmin.PatchClient(ctx, row.ClientID, []map[string]any{{"op": "replace", "path": "/client_secret", "value": secret}}); err != nil {
			return err
		}
		return s.svcCtx.ClientAdmin.RevokeClient(ctx, row.ClientID)
	}
	grants := []string{"client_credentials"}
	responses := []string{}
	if info.Kind == "web" {
		grants = []string{"authorization_code"}
		responses = []string{"code"}
		if info.RefreshEnabled {
			grants = append(grants, "refresh_token")
		}
	}
	uris := info.RedirectUris
	if uris == nil {
		uris = []string{}
	}
	body := hydra.ManagedClient{ClientID: row.ClientID, ClientName: info.Name, ClientSecret: secret, GrantTypes: grants, ResponseTypes: responses, RedirectURIs: uris, Scope: clientProtocolScope(info), TokenEndpointAuthMethod: "client_secret_basic", Metadata: marker}
	if updatePolicy {
		applyProtocolPolicy(&body, info)
	}
	if action == "create" && remote == nil {
		return s.svcCtx.ClientAdmin.CreateClient(ctx, body)
	}
	if action == "create" {
		return nil
	}
	patch := []map[string]any{}
	for key, value := range map[string]any{"client_name": body.ClientName, "grant_types": grants, "response_types": responses, "redirect_uris": uris, "scope": body.Scope} {
		patch = append(patch, map[string]any{"op": "add", "path": "/" + key, "value": value})
	}
	if updatePolicy && body.Audience != nil {
		patch = append(patch, map[string]any{"op": "add", "path": "/audience", "value": body.Audience})
	}
	if err := s.svcCtx.ClientAdmin.PatchClient(ctx, row.ClientID, patch); err != nil {
		return err
	}
	if updatePolicy {
		return s.svcCtx.ClientAdmin.SetClientLifespans(ctx, row.ClientID, body.ManagedClientLifespans)
	}
	return nil
}
