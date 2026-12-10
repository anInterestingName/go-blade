// Package server 验证商城托管资料不能通过普通附件入口签名、读取、列出或删除。
package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

func resourceActor() context.Context {
	return jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 81})
}
func commerceIdentity(ctx context.Context) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, "shop", rpc.MetadataUserID, "8"))
}

func privateResource(t *testing.T) (*ResourceServer, config.Config) {
	t.Helper()
	db, e := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "private.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if e != nil {
		t.Fatal(e)
	}
	pool, _ := db.DB()
	t.Cleanup(func() { pool.Close() })
	if e := db.Use(tenant.NewTenantPlugin()); e != nil {
		t.Fatal(e)
	}
	if e := db.AutoMigrate(&model.Attach{}, &model.OssConfig{}); e != nil {
		t.Fatal(e)
	}
	return privateResourceForDB(t, db)
}

func privateResourceForDB(t *testing.T, db *gorm.DB) (*ResourceServer, config.Config) {
	t.Helper()
	disabled := false
	cfg := config.Config{CryptoMasterKey: "test-resource-crypto-master-key", OSS: oss.Config{Driver: oss.DriverLocal, BaseDir: t.TempDir(), SecretKey: "synthetic-local-signing"}, CommerceDownloadKey: base64.StdEncoding.EncodeToString([]byte(strings.Repeat("d", 32)))}
	cfg.MQ.Enabled = &disabled
	service := svc.NewServiceContext(cfg)
	service.DB = db
	return NewResourceServer(service), cfg
}

// TestCommercePrivateResourceBypassAndExpiry 验证托管、重复注册、旧通用签名失效及独立60秒下载。
func TestCommercePrivateResourceBypassAndExpiry(t *testing.T) {
	s, cfg := privateResource(t)
	exerciseCommercePrivateResource(t, s, cfg)
}

func exerciseCommercePrivateResource(t *testing.T, s *ResourceServer, cfg config.Config) {
	t.Helper()
	ctx := resourceActor()
	trusted := commerceIdentity(ctx)
	up, e := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "synthetic.txt", Content: []byte("synthetic private contents")})
	if e != nil {
		t.Fatal(e)
	}
	id, key := up.Attach.Id, up.Attach.Name
	old, e := s.GetPresignedURL(ctx, &v1.GetPresignedURLRequest{Method: "GET", ObjectKey: key, Expires: 900})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: id})
	if status.Code(e) != codes.Unauthenticated {
		t.Fatal("missing identity metadata accepted")
	}
	bound, e := s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: id})
	if e != nil {
		t.Fatal(e)
	}
	again, e := s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: id})
	if e != nil || again.ResourceVersion != bound.ResourceVersion {
		t.Fatal("non-idempotent registration")
	}
	_, e = s.GetFile(ctx, &v1.GetFileRequest{ObjectKey: key})
	if status.Code(e) != codes.PermissionDenied {
		t.Fatal("identity bypass")
	}
	_, e = s.GetPresignedURL(ctx, &v1.GetPresignedURLRequest{Method: "GET", ObjectKey: key})
	if status.Code(e) != codes.PermissionDenied {
		t.Fatal("sign bypass")
	}
	_, e = s.GetPresignedURL(ctx, &v1.GetPresignedURLRequest{Method: "PUT", ObjectKey: key, Filename: "overwrite.txt"})
	if status.Code(e) != codes.InvalidArgument {
		t.Fatal("overwrite bypass")
	}
	_, e = s.ValidateCommerceCover(trusted, &v1.RegisterCommerceAssetRequest{AttachId: id})
	if status.Code(e) != codes.PermissionDenied {
		t.Fatal("private cover bypass")
	}
	list, e := s.ListAttaches(ctx, &v1.ListAttachesRequest{})
	if e != nil || list.Total != 0 {
		t.Fatal("private metadata leak")
	}
	deleted, e := s.DeleteAttaches(ctx, &v1.DeleteAttachesRequest{Ids: []int64{id}})
	if e != nil || deleted.Affected != 0 || deleted.Results[0].State != "retained" {
		t.Fatal("private delete bypass")
	}
	oldURL, _ := url.Parse(old.Url)
	oldExpiry, _ := strconv.ParseInt(oldURL.Query().Get("expires"), 10, 64)
	_, e = s.GetFile(context.Background(), &v1.GetFileRequest{ObjectKey: key, Expires: oldExpiry, Signature: oldURL.Query().Get("signature")})
	if status.Code(e) != codes.PermissionDenied {
		t.Fatal("old generic signature bypass")
	}
	signed, e := s.SignCommerceAsset(trusted, &v1.SignCommerceAssetRequest{AttachId: id, ResourceVersion: bound.ResourceVersion, EntitlementId: 99, BuyerId: 8, Expires: 60})
	if e != nil {
		t.Fatal(e)
	}
	link, _ := url.Parse(signed.Url)
	expiry, _ := strconv.ParseInt(link.Query().Get("expires"), 10, 64)
	if expiry-time.Now().Unix() > 60 || expiry-time.Now().Unix() < 58 {
		t.Fatal("download TTL exceeds contract")
	}
	request := &v1.GetFileRequest{ObjectKey: key, Expires: expiry, Signature: link.Query().Get("signature")}
	read, e := s.GetFile(context.Background(), request)
	if e != nil || string(read.Content) != "synthetic private contents" {
		t.Fatal("authorized download")
	}
	request.Expires = time.Now().Unix() - 1
	var stored model.Attach
	if e := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND tenant_id = ?", id, "shop").Take(&stored).Error; e != nil {
		t.Fatal(e)
	}
	signingKey, e := base64.StdEncoding.DecodeString(cfg.CommerceDownloadKey)
	if e != nil {
		t.Fatal(e)
	}
	request.Signature = commerceSignature(signingKey, stored, request.Expires)
	_, e = s.GetFile(context.Background(), request)
	if status.Code(e) != codes.PermissionDenied {
		t.Fatal("expired link accepted")
	}
	request.Expires = expiry
	request.Signature = link.Query().Get("signature")
	restarted := svc.NewServiceContext(cfg)
	restarted.DB = s.svcCtx.DB
	_, e = NewResourceServer(restarted).GetFile(context.Background(), request)
	if e != nil {
		t.Fatal("restart lost signature")
	}
	if e := os.WriteFile(filepath.Join(cfg.OSS.BaseDir, filepath.FromSlash(key)), []byte("synthetic changed contents"), 0600); e != nil {
		t.Fatal(e)
	}
	mutatedSigned, e := s.SignCommerceAsset(trusted, &v1.SignCommerceAssetRequest{AttachId: id, ResourceVersion: bound.ResourceVersion, EntitlementId: 99, BuyerId: 8, Expires: 60})
	if e != nil {
		t.Fatal(e)
	}
	mutatedLink, _ := url.Parse(mutatedSigned.Url)
	mutatedExpiry, _ := strconv.ParseInt(mutatedLink.Query().Get("expires"), 10, 64)
	if _, e = s.GetFile(context.Background(), &v1.GetFileRequest{ObjectKey: key, Expires: mutatedExpiry, Signature: mutatedLink.Query().Get("signature")}); status.Code(e) != codes.FailedPrecondition {
		t.Fatalf("mutated version downloaded: %v", e)
	}
}

// TestPublicCoverCannotBecomePrivate 验证公开封面用途被冻结，缺持久密钥拒绝托管。
func TestPublicCoverCannotBecomePrivate(t *testing.T) {
	s, _ := privateResource(t)
	ctx := resourceActor()
	trusted := commerceIdentity(ctx)
	up, e := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "cover.png", Content: sampleCover(t)})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.ValidateCommerceCover(trusted, &v1.RegisterCommerceAssetRequest{AttachId: up.Attach.Id})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: up.Attach.Id})
	if status.Code(e) != codes.FailedPrecondition {
		t.Fatal("public/private mixed")
	}
	s.svcCtx.Config.CommerceDownloadKey = ""
	_, e = s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: up.Attach.Id})
	if status.Code(e) != codes.FailedPrecondition {
		t.Fatal("missing key")
	}
}

// TestCommerceResourcePlainRPC 验证资料内部接口通过普通RPC接收身份并保持私有文件保护。
func TestCommerceResourcePlainRPC(t *testing.T) {
	s, _ := privateResource(t)
	ctx, cancel := context.WithTimeout(resourceActor(), 5*time.Second)
	defer cancel()
	up, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "private.txt", Content: []byte("synthetic private contents")})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := rpc.NewServer()
	v1.RegisterResourceServiceServer(server, s)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	conn, err := rpc.Dial(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := v1.NewResourceServiceClient(conn)
	bound, err := client.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up.Attach.Id})
	if err != nil || bound.GetResourceVersion() == "" {
		t.Fatalf("plain RPC registration failed: %v, %v", bound, err)
	}
	if _, err := client.GetFile(ctx, &v1.GetFileRequest{ObjectKey: up.Attach.Name}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("private file bypass: %v", err)
	}
	cover, err := client.PutCommerceCover(ctx, &v1.PutCommerceCoverRequest{Filename: "cover.png", Content: sampleCover(t)}, rpc.WithoutRetry())
	if err != nil || cover.GetAttachId() <= 0 {
		t.Fatalf("cover upload failed: %v", err)
	}
	image, err := client.GetCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: cover.GetAttachId()})
	if err != nil || image.GetContentType() != "image/png" {
		t.Fatalf("cover read failed: %v", err)
	}
	if _, err := client.GetCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up.Attach.Id}); status.Code(err) != codes.NotFound {
		t.Fatalf("private file exposed through cover RPC: %v", err)
	}
}

// TestSignCommerceAsset_ZeroObjectReadsAndLegacyEmptySHA256 验证 SignCommerceAsset 不触发磁盘读盘，且安全拦截空/非法 content_sha256。
func TestSignCommerceAsset_ZeroObjectReadsAndLegacyEmptySHA256(t *testing.T) {
	s, cfg := privateResource(t)
	ctx := commerceIdentity(resourceActor())

	up, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "asset.txt", Content: []byte("private binary payload")})
	require.NoError(t, err)
	bound, err := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up.Attach.Id})
	require.NoError(t, err)

	// 删除物理对象文件后 SignCommerceAsset 仍应基于库内 content_sha256 正常签发（证明 0 次对象读盘/Stat），而 GetFile 读盘会拦截。
	diskPath := filepath.Join(cfg.OSS.BaseDir, filepath.FromSlash(up.Attach.Name))
	require.NoError(t, os.Remove(diskPath))

	signed, err := s.SignCommerceAsset(ctx, &v1.SignCommerceAssetRequest{
		AttachId:        up.Attach.Id,
		ResourceVersion: bound.ResourceVersion,
		EntitlementId:   1001,
		BuyerId:         8,
		Expires:         60,
	})
	require.NoError(t, err)
	link, err := url.Parse(signed.Url)
	require.NoError(t, err)
	expiry, err := strconv.ParseInt(link.Query().Get("expires"), 10, 64)
	require.NoError(t, err)
	_, err = s.GetFile(context.Background(), &v1.GetFileRequest{
		ObjectKey: up.Attach.Name,
		Expires:   expiry,
		Signature: link.Query().Get("signature"),
	})
	require.Equal(t, codes.Unavailable, status.Code(err))

	// 存量空 content_sha256（含 CHAR(64) 空格填充）与非法哈希必须被 SignCommerceAsset 安全拒绝。
	for _, legacySHA := range []string{"", strings.Repeat(" ", 64), "not-a-valid-sha256"} {
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).
			Where("tenant_id = ? AND id = ?", "shop", up.Attach.Id).
			Update("content_sha256", legacySHA).Error)
		_, err = s.SignCommerceAsset(ctx, &v1.SignCommerceAssetRequest{
			AttachId:        up.Attach.Id,
			ResourceVersion: bound.ResourceVersion,
			EntitlementId:   1001,
			BuyerId:         8,
			Expires:         60,
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "must reject legacy/invalid content_sha256=%q", legacySHA)
	}
}

// TestGetFile_SingleOssQueryForCommercePrivate 验证 commerce_private 且 storage_config_id > 0 时 GetFile 仅执行 1 次 blade_oss 查询。
func TestGetFile_SingleOssQueryForCommercePrivate(t *testing.T) {
	s, cfg := privateResource(t)
	ctx := commerceIdentity(resourceActor())

	storeDir := filepath.Join(cfg.OSS.BaseDir, "tenant-store")
	savedCfg, err := s.SaveOssConfig(ctx, &v1.SaveOssConfigRequest{
		Category:  "local",
		OssCode:   "private-store",
		BaseDir:   storeDir,
		SecretKey: "tenant-store-secret",
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &v1.EnableOssConfigRequest{Id: savedCfg.Id})
	require.NoError(t, err)

	payload := []byte("commerce private configured store payload")
	up, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "configured.txt", Content: payload})
	require.NoError(t, err)
	require.Equal(t, savedCfg.Id, up.Attach.StorageConfigId)

	bound, err := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up.Attach.Id})
	require.NoError(t, err)
	signed, err := s.SignCommerceAsset(ctx, &v1.SignCommerceAssetRequest{
		AttachId:        up.Attach.Id,
		ResourceVersion: bound.ResourceVersion,
		EntitlementId:   88,
		BuyerId:         8,
		Expires:         60,
	})
	require.NoError(t, err)

	link, err := url.Parse(signed.Url)
	require.NoError(t, err)
	expiry, err := strconv.ParseInt(link.Query().Get("expires"), 10, 64)
	require.NoError(t, err)

	var ossQueries atomic.Int64
	require.NoError(t, s.svcCtx.DB.Callback().Query().Before("gorm:query").Register("test:count_oss_queries", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "blade_oss" {
			ossQueries.Add(1)
		}
	}))
	defer func() { _ = s.svcCtx.DB.Callback().Query().Remove("test:count_oss_queries") }()

	got, err := s.GetFile(context.Background(), &v1.GetFileRequest{
		ObjectKey: up.Attach.Name,
		Expires:   expiry,
		Signature: link.Query().Get("signature"),
	})
	require.NoError(t, err)
	require.Equal(t, payload, got.Content)
	require.EqualValues(t, 1, ossQueries.Load(), "GetFile should query blade_oss only once for commerce_private")
}

// TestRegisterCommerceAsset_ValidateOutsideForUpdateAndTOCTOU 验证 RegisterCommerceAsset 在 FOR UPDATE 锁外校验并在锁内防 DeleteAttaches TOCTOU 与元数据漂移。
func TestRegisterCommerceAsset_ValidateOutsideForUpdateAndTOCTOU(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "register-toctou.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}))

	s, cfg := privateResourceForDB(t, db)
	ctx := commerceIdentity(resourceActor())

	// 1. 验证 objectDigest 在 FOR UPDATE 锁与数据库事务之外执行（单连接下可在钩子中并发执行 DB 查询不死锁）。
	up1, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "outside-lock.txt", Content: []byte("outside lock payload")})
	require.NoError(t, err)

	var forUpdateSeen atomic.Bool
	var digestCheckedOutsideLock atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:register_for_update_order", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" {
				forUpdateSeen.Store(true)
			}
		}
	}))
	s.testOnObjectDigest = func() {
		require.False(t, forUpdateSeen.Load(), "objectDigest must run before FOR UPDATE lock")
		var count int64
		require.NoError(t, db.Session(&gorm.Session{NewDB: true}).WithContext(ctx).Model(&model.Attach{}).Where("id = ?", up1.Attach.Id).Count(&count).Error)
		require.EqualValues(t, 1, count)
		digestCheckedOutsideLock.Store(true)
	}
	bound, err := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up1.Attach.Id})
	require.NoError(t, err)
	require.NotEmpty(t, bound.ResourceVersion)
	require.True(t, digestCheckedOutsideLock.Load())
	s.testOnObjectDigest = nil
	require.NoError(t, db.Callback().Query().Remove("test:register_for_update_order"))

	// 2. 验证 TOCTOU 防护：事务外摘要通过后，若 DeleteAttaches 在进入 FOR UPDATE 前物理删去磁盘文件，锁内 Stat 必须拦截且不冻结用途。
	up2, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "toctou-delete.txt", Content: []byte("delete race payload")})
	require.NoError(t, err)
	var deletedBeforeLock atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:register_toctou_delete", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && deletedBeforeLock.CompareAndSwap(false, true) {
				_ = os.Remove(filepath.Join(cfg.OSS.BaseDir, filepath.FromSlash(up2.Attach.Name)))
			}
		}
	}))
	_, err = s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up2.Attach.Id})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NoError(t, db.Callback().Query().Remove("test:register_toctou_delete"))
	var row2 model.Attach
	require.NoError(t, db.WithContext(ctx).Where("id = ?", up2.Attach.Id).Take(&row2).Error)
	require.Equal(t, "general", row2.Purpose, "deleted object must not be promoted to commerce_private")

	// 3. 验证元数据漂移防护：事务外校验期间若 original_name 发生并发变更，锁内复核必须拒绝。
	up3, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "drift.txt", Content: []byte("drift payload")})
	require.NoError(t, err)
	var drifted atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:register_drift", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && drifted.CompareAndSwap(false, true) {
				_ = tx.Session(&gorm.Session{NewDB: true}).WithContext(ctx).Model(&model.Attach{}).
					Where("id = ?", up3.Attach.Id).Update("original_name", "mutated.txt").Error
			}
		}
	}))
	_, err = s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up3.Attach.Id})
	require.Equal(t, codes.Aborted, status.Code(err))
	require.NoError(t, db.Callback().Query().Remove("test:register_drift"))
}

type coverSpyProvider struct {
	oss.Provider
	onGet func()
}

func (p *coverSpyProvider) GetObject(ctx context.Context, key string) (io.ReadCloser, error) {
	if p.onGet != nil {
		p.onGet()
	}
	return p.Provider.GetObject(ctx, key)
}

// TestValidateCommerceCover_ValidateOutsideForUpdateAndTOCTOU 验证 ValidateCommerceCover 在 FOR UPDATE 锁外读取光栅校验并在锁内防 DeleteAttaches TOCTOU 与漂移。
func TestValidateCommerceCover_ValidateOutsideForUpdateAndTOCTOU(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "cover-toctou.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}))

	s, cfg := privateResourceForDB(t, db)
	ctx := commerceIdentity(resourceActor())

	storeDir := filepath.Join(cfg.OSS.BaseDir, "cover-store")
	savedCfg, err := s.SaveOssConfig(ctx, &v1.SaveOssConfigRequest{
		Category:  "local",
		OssCode:   "cover-store",
		BaseDir:   storeDir,
		SecretKey: "cover-store-secret",
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &v1.EnableOssConfigRequest{Id: savedCfg.Id})
	require.NoError(t, err)

	up1, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "cover1.png", Content: sampleCover(t)})
	require.NoError(t, err)

	var ossRow model.OssConfig
	require.NoError(t, db.WithContext(ctx).First(&ossRow, savedCfg.Id).Error)
	realP, err := s.providerForConfig(ctx, ossRow)
	require.NoError(t, err)
	s.svcCtx.InvalidateTenantProvider("shop")

	rawCfg, _ := json.Marshal(modelStorageConfig(ossRow, s.svcCtx.Config.OSS))
	h := sha256.Sum256(rawCfg)
	cacheKey := "shop:" + ossRow.ID.String() + ":" + hex.EncodeToString(h[:])

	var forUpdateSeen atomic.Bool
	var getCalls atomic.Int64
	_, err = s.svcCtx.LoadStorageProvider(cacheKey, func() (oss.Provider, error) {
		return &coverSpyProvider{
			Provider: realP,
			onGet: func() {
				getCalls.Add(1)
				require.False(t, forUpdateSeen.Load(), "readCommerceCover must run before FOR UPDATE lock")
				var count int64
				require.NoError(t, db.Session(&gorm.Session{NewDB: true}).WithContext(ctx).Model(&model.Attach{}).Where("id = ?", up1.Attach.Id).Count(&count).Error)
				require.EqualValues(t, 1, count)
			},
		}, nil
	})
	require.NoError(t, err)

	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:cover_for_update_order", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" {
				forUpdateSeen.Store(true)
			}
		}
	}))
	_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up1.Attach.Id})
	require.NoError(t, err)
	require.EqualValues(t, 1, getCalls.Load(), "ValidateCommerceCover should read object once outside FOR UPDATE and use Stat inside lock")

	// 验证 TOCTOU 防护：预读后若物理封面被 DeleteAttaches 删去，锁内 Stat 必须拒绝。
	forUpdateSeen.Store(false)
	up2, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "cover2.png", Content: sampleCover(t)})
	require.NoError(t, err)
	var coverDeleted atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:cover_toctou_delete", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && coverDeleted.CompareAndSwap(false, true) {
				_ = os.Remove(filepath.Join(storeDir, filepath.FromSlash(up2.Attach.Name)))
			}
		}
	}))
	_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up2.Attach.Id})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NoError(t, db.Callback().Query().Remove("test:cover_toctou_delete"))
	var row2 model.Attach
	require.NoError(t, db.WithContext(ctx).Where("id = ?", up2.Attach.Id).Take(&row2).Error)
	require.Equal(t, "general", row2.Purpose)

	// 验证元数据漂移与并发转私有拒绝。
	forUpdateSeen.Store(false)
	up3, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "cover3.png", Content: sampleCover(t)})
	require.NoError(t, err)
	var coverDrifted atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:cover_drift", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && coverDrifted.CompareAndSwap(false, true) {
				_ = tx.Session(&gorm.Session{NewDB: true}).WithContext(ctx).Model(&model.Attach{}).
					Where("id = ?", up3.Attach.Id).Update("purpose", commercePrivate).Error
			}
		}
	}))
	_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up3.Attach.Id})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.NoError(t, db.Callback().Query().Remove("test:cover_drift"))
	require.NoError(t, db.Callback().Query().Remove("test:cover_for_update_order"))
}

// TestValidateCommerceCover_S3StatHeadInsideForUpdateAndTOCTOU 验证 P1-9 修复：
// 对 S3/MinIO 封面仅在 FOR UPDATE 锁外发起 1 次 GET，锁内改用 HTTP HEAD 探测（0 次二次 GET），并在 HEAD 404 时拒绝标注封面。
func TestValidateCommerceCover_S3StatHeadInsideForUpdateAndTOCTOU(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "cover-s3-head.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}))

	s, _ := privateResourceForDB(t, db)
	s.svcCtx.Config.OSS.AllowPrivateEndpoint = true
	ctx := commerceIdentity(resourceActor())

	var mu sync.Mutex
	objects := make(map[string][]byte)
	var getCalls, headCalls atomic.Int32

	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			body, readErr := io.ReadAll(r.Body)
			if readErr != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			objects[r.URL.Path] = body
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			getCalls.Add(1)
			mu.Lock()
			data, ok := objects[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
		case http.MethodHead:
			headCalls.Add(1)
			mu.Lock()
			data, ok := objects[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer mockS3.Close()

	savedCfg, err := s.SaveOssConfig(ctx, &v1.SaveOssConfigRequest{
		Category:   "s3",
		OssCode:    "cover-s3",
		Endpoint:   mockS3.URL,
		BucketName: "covers",
		AccessKey:  "ak-test",
		SecretKey:  "sk-test",
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &v1.EnableOssConfigRequest{Id: savedCfg.Id})
	require.NoError(t, err)

	up1, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "s3-cover1.png", Content: sampleCover(t)})
	require.NoError(t, err)

	getCalls.Store(0)
	headCalls.Store(0)
	resp, err := s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up1.Attach.Id})
	require.NoError(t, err)
	require.Equal(t, up1.Attach.Id, resp.AttachId)
	require.EqualValues(t, 1, getCalls.Load(), "S3 封面仅允许在 FOR UPDATE 锁外发起 1 次 GET 预读")
	require.EqualValues(t, 1, headCalls.Load(), "S3 封面在 FOR UPDATE 锁内必须仅发起 1 次轻量 HEAD 探测")

	// 验证 S3 TOCTOU：锁外 GET 成功后远端对象被删除，锁内 HEAD 返回 404 时必须拒绝标为 public_cover。
	up2, err := s.PutFile(ctx, &v1.PutFileRequest{OriginalFilename: "s3-cover2.png", Content: sampleCover(t)})
	require.NoError(t, err)
	var deleted atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:s3_cover_toctou_delete", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && deleted.CompareAndSwap(false, true) {
				mu.Lock()
				delete(objects, "/covers/"+up2.Attach.Name)
				mu.Unlock()
			}
		}
	}))
	defer func() { _ = db.Callback().Query().Remove("test:s3_cover_toctou_delete") }()

	_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up2.Attach.Id})
	require.Equal(t, codes.Unavailable, status.Code(err))
	var row2 model.Attach
	require.NoError(t, db.WithContext(ctx).Where("id = ?", up2.Attach.Id).Take(&row2).Error)
	require.Equal(t, "general", row2.Purpose)
}
