// Package server 验证商城托管资料不能通过普通附件入口签名、读取、列出或删除。
package server

import (
	"context"
	"encoding/base64"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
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
	_, e = s.SignCommerceAsset(trusted, &v1.SignCommerceAssetRequest{AttachId: id, ResourceVersion: bound.ResourceVersion, EntitlementId: 99, BuyerId: 8, Expires: 60})
	if e == nil {
		t.Fatal("mutated version signed")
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
