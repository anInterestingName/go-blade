// Package logic 实现认证微服务的业务逻辑。
package logic

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// BrowserSessionLogic 使用共享数据库完成浏览器会话的建立、轮换与族撤销。
type BrowserSessionLogic struct{ svcCtx *svc.ServiceContext }

// NewBrowserSessionLogic 创建浏览器会话业务入口。
func NewBrowserSessionLogic(s *svc.ServiceContext) *BrowserSessionLogic {
	return &BrowserSessionLogic{svcCtx: s}
}

func (s *BrowserSessionLogic) now() time.Time {
	if s.svcCtx.SessionClock != nil {
		return s.svcCtx.SessionClock().Truncate(time.Second)
	}
	return time.Now().Truncate(time.Second)
}

func (s *BrowserSessionLogic) policy() int64 {
	if v := s.svcCtx.Config.Auth.BrowserSessionPolicyVersion; v > 0 {
		return v
	}
	return 1
}

func (s *BrowserSessionLogic) graceSeconds() int64 {
	return s.svcCtx.Config.Auth.EffectiveBrowserSessionGraceSeconds()
}

func (s *BrowserSessionLogic) ready() error {
	if !s.svcCtx.Config.Auth.BrowserSessionEnabled {
		return status.Error(codes.FailedPrecondition, "浏览器会话未启用")
	}
	if s.svcCtx.DB == nil || s.svcCtx.JWTHandler == nil {
		return sessionUnavailable()
	}
	return nil
}

func sessionInvalid() error {
	return status.Error(codes.Unauthenticated, "会话已失效，请重新登录")
}

func sessionExpired() error {
	return xerr.ToGrpcError(xerr.NewCodeError(xerr.TokenExpired, "浏览器会话已到期，请重新登录"))
}
func sessionUnavailable() error {
	return status.Error(codes.Unavailable, "会话服务暂不可用，请稍后重试")
}
func sessionUnavailableWithCtx(ctx context.Context) error {
	return xerr.ToGrpcError(xerr.NewLocalizedCodeError(ctx, xerr.ServiceUnavailable, "会话服务暂不可用，请稍后重试", "Session service is temporarily unavailable. Please try again later."))
}

func randomSessionValue() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func sessionDigest(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func parseSessionCredential(raw string) (string, string, bool) {
	parts := strings.Split(raw, ".")
	if len(parts) != 2 || len(parts[0]) != 64 || len(parts[1]) != 64 {
		return "", "", false
	}
	for _, part := range parts {
		if _, err := hex.DecodeString(part); err != nil {
			return "", "", false
		}
	}
	return parts[0], sessionDigest(parts[1]), true
}

// Config 返回服务端固定期限；需同时开启部署开关 BrowserSessionEnabled 与租户开关 auth.login.remember_enabled（ReadCached，异常 fail-closed）。
func (s *BrowserSessionLogic) Config(ctx context.Context) *authv1.BrowserSessionConfigResponse {
	out := &authv1.BrowserSessionConfigResponse{
		Enabled:           false,
		RememberedSeconds: 30 * 24 * 3600,
		OrdinarySeconds:   24 * 3600,
		AccessSeconds:     15 * 60,
	}
	if !s.svcCtx.Config.Auth.BrowserSessionEnabled {
		return out
	}
	enabled, err := readRuntimeAuthSwitch(ctx, s.svcCtx, "", authv1.RememberLoginEnabled, settings.ReadCached)
	if err != nil {
		return out
	}
	out.Enabled = enabled
	return out
}

// Login 复用完整认证，在用户行锁内校验快照并创建不可顺延的会话。
func (s *BrowserSessionLogic) Login(ctx context.Context, req *authv1.BrowserSessionLoginRequest) (*authv1.BrowserSessionResponse, error) {
	if !s.svcCtx.Config.Auth.BrowserSessionEnabled {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.AuthRememberLoginDisabled, "当前租户未开放保持登录会话", "Remember-me login sessions are currently disabled for this tenant")
	}
	if err := s.ready(); err != nil {
		return nil, err
	}
	if req == nil || req.Login == nil {
		return nil, status.Error(codes.InvalidArgument, "登录材料不能为空")
	}
	r := req.Login
	targetTenant := strings.TrimSpace(r.TenantId)
	if targetTenant == "" {
		targetTenant = tenant.FromTenant(ctx)
	}
	enabled, err := readRuntimeAuthSwitch(ctx, s.svcCtx, targetTenant, authv1.RememberLoginEnabled, settings.ReadAuthoritative)
	if err != nil {
		return nil, sessionUnavailableWithCtx(ctx)
	}
	if !enabled {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.AuthRememberLoginDisabled, "当前租户未开放保持登录会话", "Remember-me login sessions are currently disabled for this tenant")
	}
	// 认证使用同一策略快照；认证期间升级策略时，事务内复核拒绝旧因素。
	verifiedConfig := s.svcCtx.Config.Auth
	verificationContext := *s.svcCtx
	verificationContext.Config.Auth = verifiedConfig
	if r.TenantId != "" {
		ctx = tenant.WithTenant(ctx, r.TenantId)
	}
	_, verified, err := NewTokenLogic(ctx, &verificationContext).VerifyCredentials(&types.TokenReq{TenantID: tenant.FromTenant(ctx), Account: r.Account, Password: r.Password, CaptchaKey: r.CaptchaKey, CaptchaCode: r.CaptchaCode, Transaction: r.Transaction, EmailCode: r.EmailCode})
	if err != nil {
		return nil, err
	}
	ctx = tenant.WithTenant(ctx, verified.TenantID)
	id, err := randomSessionValue()
	if err != nil {
		return nil, sessionUnavailable()
	}
	family, err := randomSessionValue()
	if err != nil {
		return nil, sessionUnavailable()
	}
	verifier, err := randomSessionValue()
	if err != nil {
		return nil, sessionUnavailable()
	}
	ownerLocked := NewTokenLogic(ctx, s.svcCtx).GetLoginProtector().IsLocked(ctx, verified.TenantID, verified.Account)
	if ownerLocked {
		return nil, sessionInvalid()
	}
	var out *authv1.BrowserSessionResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		u, t, err := lockSessionOwner(ctx, tx, verified.TenantID, verified.ID.Int64())
		if err != nil {
			return err
		}
		if u.SecurityRevision != verified.SecurityRevision || u.EmailRevision != verified.EmailRevision || u.Password != verified.Password {
			return sessionInvalid()
		}
		now := s.now().Unix()
		ttl := int64(24 * 3600)
		if req.RememberLogin {
			ttl = 30 * 24 * 3600
		}
		method := "password"
		if verifiedConfig.PasswordEmailRequired {
			method = "password_email"
		}
		row := &model.BrowserSession{ID: id, FamilyID: family, OwnerTenant: u.TenantID, UserID: u.ID, AuthenticationMethod: method, AuthenticatedAt: now, AbsoluteExpiresAt: now + ttl, LastUsedAt: now, Remembered: req.RememberLogin, PolicyVersion: max(int64(1), verifiedConfig.BrowserSessionPolicyVersion), SecurityRevision: u.SecurityRevision, TenantRevision: t.SecurityRevision, EmailRevision: u.EmailRevision, PasswordDigest: sessionDigest(u.Password), CredentialDigest: sessionDigest(verifier), PrevCredentialDigest: "", GraceUntil: 0, Version: 1}
		if err := s.checkOwner(ctx, tx, row, u, t, ownerLocked); err != nil {
			return err
		}
		out, err = s.issue(ctx, tx, row, u, id+"."+verifier)
		if err != nil {
			return err
		}
		return tx.Create(row).Error
	})
	if err != nil {
		return nil, mapSessionError(err)
	}
	return out, nil
}

// lockSessionOwner 按租户（共享读锁）、用户（排他写锁）固定顺序加锁；避免跨用户会话操作在租户行上串行阻塞。
func lockSessionOwner(ctx context.Context, tx *gorm.DB, tenantID string, userID int64) (*model.User, *model.Tenant, error) {
	var t model.Tenant
	if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Where("tenant_id = ?", tenantID).First(&t).Error; err != nil {
		return nil, nil, err
	}
	var u model.User
	if err := tx.WithContext(tenant.WithTenant(ctx, tenantID)).Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ?", tenantID, userID).First(&u).Error; err != nil {
		return nil, nil, err
	}
	return &u, &t, nil
}

func (s *BrowserSessionLogic) checkOwner(ctx context.Context, tx *gorm.DB, row *model.BrowserSession, u *model.User, t *model.Tenant, ownerLocked bool) error {
	if u.Status != 1 || u.IsDeleted != 0 || t.Status != 1 || t.IsDeleted != 0 || row.SecurityRevision != u.SecurityRevision || row.TenantRevision != t.SecurityRevision || row.EmailRevision != u.EmailRevision || row.PasswordDigest != sessionDigest(u.Password) || row.PolicyVersion != s.policy() {
		return sessionInvalid()
	}
	if ownerLocked {
		return sessionInvalid()
	}
	if s.svcCtx.Config.Auth.PasswordEmailRequired {
		if row.AuthenticationMethod != "password_email" {
			return sessionInvalid()
		}
		binding, err := NewEmailLogic(s.svcCtx).activeBinding(ctx, tx, u)
		if err != nil {
			return err
		}
		if binding == nil {
			return sessionInvalid()
		}
	}
	return nil
}

func (s *BrowserSessionLogic) issue(ctx context.Context, tx *gorm.DB, row *model.BrowserSession, u *model.User, credential string) (*authv1.BrowserSessionResponse, error) {
	local := *s.svcCtx
	local.DB = tx
	roles, err := NewTokenLogic(ctx, &local).resolveRoleName(ctx, *u)
	if err != nil {
		return nil, err
	}
	token, err := s.svcCtx.JWTHandler.GenerateSessionAccessCtx(ctx, jwt.TokenPayload{TenantID: u.TenantID, UserID: u.ID.Int64(), DeptID: u.DeptID.Int64(), RoleID: u.RoleID, RoleName: roles, Account: u.Account, UserName: u.Name, NickName: u.RealName}, jwt.SessionAccessOptions{SessionID: row.ID, Now: s.now(), AbsoluteExpiresAt: time.Unix(row.AbsoluteExpiresAt, 0)})
	if err != nil {
		return nil, err
	}
	return &authv1.BrowserSessionResponse{Credential: credential, AccessToken: token.AccessToken, SessionId: row.ID, TenantId: row.OwnerTenant, Remembered: row.Remembered, AuthenticatedAt: row.AuthenticatedAt, AbsoluteExpiresAt: row.AbsoluteExpiresAt, ExpiresIn: token.ExpiresIn, SessionVersion: row.Version}, nil
}

func mapSessionError(err error) error {
	if errors.Is(err, jwt.ErrTokenExpired) {
		return sessionExpired()
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return sessionInvalid()
	}
	if status.Code(err) != codes.Unknown {
		return err
	}
	return sessionUnavailable()
}

// Refresh 原子轮换当前凭据，并支持可配置的旧凭据单次宽限窗口；超限或二次重放已消费凭据时提交族撤销，未知 verifier 仅拒绝请求。
func (s *BrowserSessionLogic) Refresh(ctx context.Context, req *authv1.BrowserSessionCredentialRequest) (*authv1.BrowserSessionResponse, error) {
	out, _, _, _, err := s.useCredentialWithOwner(ctx, req, false)
	return out, err
}

func (s *BrowserSessionLogic) useCredentialWithOwner(ctx context.Context, req *authv1.BrowserSessionCredentialRequest, logout bool) (*authv1.BrowserSessionResponse, string, int64, string, error) {
	if err := s.ready(); err != nil {
		return nil, "", 0, "", err
	}
	if req == nil {
		return nil, "", 0, "", sessionInvalid()
	}
	id, digest, ok := parseSessionCredential(req.Credential)
	if !ok {
		return nil, "", 0, "", sessionInvalid()
	}
	// 选择器只用于定位锁顺序；身份和摘要必须在事务内重新读取。
	var snapshot model.BrowserSession
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ?", id).First(&snapshot).Error; err != nil {
		return nil, "", 0, "", mapSessionError(err)
	}
	ctx = tenant.WithTenant(ctx, snapshot.OwnerTenant)
	ownerLocked := false
	if !logout {
		now := s.now().Unix()
		current := subtle.ConstantTimeCompare([]byte(snapshot.CredentialDigest), []byte(digest)) == 1
		inGrace := !current && s.graceSeconds() > 0 && snapshot.RevokedAt == 0 && snapshot.AbsoluteExpiresAt > now && snapshot.PrevCredentialDigest != "" && now <= snapshot.GraceUntil && subtle.ConstantTimeCompare([]byte(snapshot.PrevCredentialDigest), []byte(digest)) == 1
		// 与事务内 L320-358 保持一致的判定顺序与错误码：
		// 当前凭据绝对过期直接返回 sessionExpired；已吊销或未命中已消费重放表的不匹配凭据无写副作用，跳过 blade_user 与 IsLocked。
		if current && snapshot.AbsoluteExpiresAt <= now {
			return nil, "", 0, "", sessionExpired()
		}
		if snapshot.RevokedAt != 0 {
			return nil, "", 0, "", sessionInvalid()
		}
		if !current && !inGrace {
			var count int64
			if err := s.svcCtx.DB.WithContext(ctx).Model(&model.ConsumedSessionCredential{}).
				Where("session_id = ? AND digest = ?", id, digest).Count(&count).Error; err != nil {
				return nil, "", 0, "", mapSessionError(err)
			}
			if count == 0 {
				return nil, "", 0, "", sessionInvalid()
			}
		} else {
			var preUser model.User
			err := s.svcCtx.DB.WithContext(ctx).Select("account").
				Where("tenant_id = ? AND id = ? AND is_deleted = 0", snapshot.OwnerTenant, snapshot.UserID).
				First(&preUser).Error
			if err == nil && preUser.Account != "" {
				ownerLocked = NewTokenLogic(ctx, s.svcCtx).GetLoginProtector().IsLocked(ctx, snapshot.OwnerTenant, preUser.Account)
			} else if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, "", 0, "", mapSessionError(err)
			}
		}
	}
	var out *authv1.BrowserSessionResponse
	accepted := false
	denial := sessionInvalid()
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		u, t, err := lockSessionOwner(ctx, tx, snapshot.OwnerTenant, snapshot.UserID.Int64())
		if err != nil {
			return err
		}
		var row model.BrowserSession
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", id).First(&row).Error; err != nil {
			return err
		}
		if row.OwnerTenant != snapshot.OwnerTenant || row.UserID != snapshot.UserID {
			return sessionInvalid()
		}
		now := s.now().Unix()
		current := subtle.ConstantTimeCompare([]byte(row.CredentialDigest), []byte(digest)) == 1
		inGrace := !logout && !current && s.graceSeconds() > 0 && row.RevokedAt == 0 && row.AbsoluteExpiresAt > now && row.PrevCredentialDigest != "" && now <= row.GraceUntil && subtle.ConstantTimeCompare([]byte(row.PrevCredentialDigest), []byte(digest)) == 1
		if !current && !inGrace {
			var count int64
			if err := tx.Model(&model.ConsumedSessionCredential{}).Where("session_id = ? AND digest = ?", id, digest).Count(&count).Error; err != nil {
				return err
			}
			if count == 0 {
				return nil
			}
			// 此写入必须提交，不能通过返回认证错误使其回滚。
			if err := tx.Model(&row).Updates(map[string]any{
				"revoked_at":             now,
				"prev_credential_digest": "",
				"grace_until":            0,
			}).Error; err != nil {
				return err
			}
			accepted = logout
			return nil
		}
		if logout {
			if err := tx.Model(&row).Updates(map[string]any{
				"revoked_at":             now,
				"prev_credential_digest": "",
				"grace_until":            0,
			}).Error; err != nil {
				return err
			}
			accepted = true
			return nil
		}
		if row.AbsoluteExpiresAt <= now {
			denial = sessionExpired()
			return nil
		}
		if row.RevokedAt != 0 {
			return nil
		}
		if err := s.checkOwner(ctx, tx, &row, u, t, ownerLocked); err != nil {
			if status.Code(err) != codes.Unauthenticated {
				return err
			}
			return tx.Model(&row).Updates(map[string]any{
				"revoked_at":             now,
				"prev_credential_digest": "",
				"grace_until":            0,
			}).Error
		}
		verifier, err := randomSessionValue()
		if err != nil {
			return err
		}
		oldDigest, oldVersion := row.CredentialDigest, row.Version
		row.CredentialDigest, row.LastUsedAt, row.Version = sessionDigest(verifier), now, row.Version+1
		out, err = s.issue(ctx, tx, &row, u, id+"."+verifier)
		if err != nil {
			return err
		}
		// 宽限期内使用旧凭据时 oldDigest 为丢失的 V_{n+1}，写入消费表后若后续再出现 V_{n+1} 将立即撤销会话族。
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&model.ConsumedSessionCredential{SessionID: id, Digest: oldDigest, ExpiresAt: row.AbsoluteExpiresAt}).Error; err != nil {
			return err
		}
		var nextPrevDigest string
		var nextGraceUntil int64
		if inGrace {
			nextPrevDigest = ""
			nextGraceUntil = 0
		} else if grace := s.graceSeconds(); grace > 0 {
			nextPrevDigest = oldDigest
			nextGraceUntil = min(now+grace, row.AbsoluteExpiresAt)
		}
		updated := tx.Model(&model.BrowserSession{}).Where("id = ? AND version = ? AND credential_digest = ? AND revoked_at = 0 AND absolute_expires_at > ?", id, oldVersion, oldDigest, now).Updates(map[string]any{
			"credential_digest":      row.CredentialDigest,
			"prev_credential_digest": nextPrevDigest,
			"grace_until":            nextGraceUntil,
			"version":                row.Version,
			"last_used_at":           now,
		})
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected != 1 {
			return sessionInvalid()
		}
		accepted = true
		return nil
	})
	if err != nil {
		return nil, "", 0, "", mapSessionError(err)
	}
	if !accepted {
		return nil, "", 0, "", denial
	}
	return out, snapshot.OwnerTenant, snapshot.UserID.Int64(), id, nil
}

// Logout 凭当前或已消费凭据撤销会话，访问令牌过期不影响退出，并跨副本广播脱敏踢线事件。
func (s *BrowserSessionLogic) Logout(ctx context.Context, req *authv1.BrowserSessionCredentialRequest) (*authv1.BrowserSessionLogoutResponse, error) {
	_, ownerTenant, ownerUserID, sessionID, err := s.useCredentialWithOwner(ctx, req, true)
	if status.Code(err) == codes.Unauthenticated {
		return &authv1.BrowserSessionLogoutResponse{Revoked: true}, nil
	}
	if err != nil {
		return nil, err
	}
	if req.AccessToken != "" {
		claims, err := s.svcCtx.JWTHandler.ParseTokenCtx(ctx, req.AccessToken)
		if err == nil && claims.SessionID == sessionID {
			if err := jwt.RevokeTokenWithClaims(ctx, req.AccessToken, claims); err != nil {
				return nil, sessionUnavailable()
			}
		}
	}
	s.svcCtx.PublishSessionRevoked(ctx, ownerTenant, ownerUserID, sessionID, "logout")
	return &authv1.BrowserSessionLogoutResponse{Revoked: true}, nil
}
