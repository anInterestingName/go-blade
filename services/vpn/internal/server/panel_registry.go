package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var panelKeyPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{1,31}$`)

type panelRow struct {
	ID                  snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	PanelKey            string
	Name                string
	Origin              string
	AdminUsername       []byte
	AdminPassword       []byte
	CreateProtocol      string
	Revision            int64
	ProbeStatus         int32
	ProbeVersion        string
	SampledAt           *time.Time
	InboundSyncedAt     *time.Time
	InboundAttemptedAt  *time.Time
	InboundSyncOK       bool `gorm:"column:inbound_sync_ok"`
	InboundRevision     snowflake.ID
	InboundSalesManaged bool
	CreateUser          snowflake.ID
	CreateDept          snowflake.ID
	CreateTime          time.Time
	UpdateUser          snowflake.ID
	UpdateTime          time.Time
	Status              int16
	IsDeleted           int16
}

// TableName 返回平台面板配置表。
func (panelRow) TableName() string { return "blade_vpn_panel" }

type panelKeyring struct {
	active int
	keys   map[int][]byte
}

func loadPanelKeys(path, keyringJSON string) (panelKeyring, error) {
	if (path == "") == (keyringJSON == "") {
		return panelKeyring{}, errors.New("VPN 面板需要单一密钥来源")
	}
	contents := []byte(keyringJSON)
	if path != "" {
		var err error
		contents, err = os.ReadFile(path)
		if err != nil {
			return panelKeyring{}, errors.New("VPN 面板密钥文件无法加载")
		}
	}
	var file struct {
		Active int            `json:"active"`
		Keys   map[int]string `json:"keys"`
	}
	if len(contents) > 64<<10 || json.Unmarshal(contents, &file) != nil {
		return panelKeyring{}, errors.New("VPN 面板密钥配置无效")
	}
	out := panelKeyring{active: file.Active, keys: make(map[int][]byte, len(file.Keys))}
	for version, encoded := range file.Keys {
		key, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || version < 1 || len(key) != 32 {
			return panelKeyring{}, errors.New("VPN 面板密钥版本或长度无效")
		}
		out.keys[version] = key
	}
	if out.keys[out.active] == nil {
		return panelKeyring{}, errors.New("VPN 面板缺少当前加密密钥")
	}
	return out, nil
}

func credentialAAD(id snowflake.ID, field, version string) []byte {
	return []byte("vpn:panel:" + strconv.FormatInt(id.Int64(), 10) + ":" + field + ":" + version)
}

func (keys panelKeyring) seal(id snowflake.ID, field, value string) ([]byte, error) {
	version := strconv.Itoa(keys.active)
	ciphertext, err := crypto.EncryptAAD(keys.keys[keys.active], []byte(value), credentialAAD(id, field, version))
	if err != nil {
		return nil, err
	}
	return append([]byte(version+":"), ciphertext...), nil
}

func (keys panelKeyring) open(id snowflake.ID, field string, ciphertext []byte) (string, error) {
	version, sealed, ok := strings.Cut(string(ciphertext), ":")
	number, err := strconv.Atoi(version)
	if !ok || err != nil || keys.keys[number] == nil {
		return "", errors.New("VPN 面板凭据密钥不可用")
	}
	value, err := crypto.DecryptAAD(keys.keys[number], []byte(sealed), credentialAAD(id, field, version))
	return string(value), err
}

type panelClientEntry struct {
	revision int64
	client   *marzban.Client
}

type panelRegistry struct {
	config config.PanelStoreConfig
	keys   panelKeyring
	lookup httputil.LookupNetIPFunc
	mu     sync.Mutex
	cache  map[snowflake.ID]panelClientEntry
}

func (registry *panelRegistry) endpointOptions(skipDNS bool) httputil.RemoteEndpointOptions {
	return httputil.RemoteEndpointOptions{
		AllowedEndpointHosts: registry.config.AllowedOrigins,
		Lookup:               registry.lookup,
		SkipDNSLookup:        skipDNS,
		EndpointName:         "面板源站",
	}
}

func (registry *panelRegistry) validateOrigin(ctx context.Context, origin string) error {
	if len(origin) > 255 || !config.ValidOrigin(origin) {
		return status.Error(codes.InvalidArgument, "面板源站须为不含路径或凭据的 HTTPS 地址")
	}
	if len(registry.config.AllowedOrigins) > 0 && !registry.config.ApprovesOrigin(origin) {
		return status.Error(codes.InvalidArgument, "面板源站不在部署允许列表中")
	}
	validateCtx := ctx
	if validateCtx == nil {
		validateCtx = context.Background()
	}
	var cancel context.CancelFunc
	if deadline, ok := validateCtx.Deadline(); !ok || time.Until(deadline) > 5*time.Second {
		validateCtx, cancel = context.WithTimeout(validateCtx, 5*time.Second)
		defer cancel()
	}
	if err := httputil.ValidateRemoteEndpoint(validateCtx, origin, registry.endpointOptions(registry.config.ProxyURL != "")); err != nil {
		msg := "面板源站地址被安全策略拦截"
		var ce *xerr.CodeError
		if errors.As(err, &ce) && strings.TrimSpace(ce.GetMsg()) != "" {
			msg = ce.GetMsg()
		}
		return status.Error(codes.InvalidArgument, msg)
	}
	return nil
}

// EnablePanelStore 启用数据库面板配置。缺省固定客户端仅用于旧部署的兼容与回退。
func (s *Server) EnablePanelStore(cfg config.PanelStoreConfig, inventoryEnabled bool) error {
	if s.db == nil {
		return errors.New("VPN 面板管理需要 PostgreSQL")
	}
	keys, err := loadPanelKeys(strings.TrimSpace(cfg.KeyFile), strings.TrimSpace(cfg.KeyringJSON))
	if err != nil {
		return err
	}
	s.panels = &panelRegistry{config: cfg, keys: keys, cache: make(map[snowflake.ID]panelClientEntry)}
	s.inventoryOff = !inventoryEnabled
	s.initSubLinkCache()
	return nil
}

// ClosePanelStore 释放面板缓存持有的空闲传输连接。
func (s *Server) ClosePanelStore() {
	if s.panels == nil {
		return
	}
	s.panels.mu.Lock()
	defer s.panels.mu.Unlock()
	for _, entry := range s.panels.cache {
		entry.client.Close()
	}
	clear(s.panels.cache)
}

func panelDB(ctx context.Context, db *gorm.DB) *gorm.DB {
	ctx = database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}))
	return db.WithContext(ctx).Model(&panelRow{}).Where("is_deleted = 0")
}

func loadPanel(ctx context.Context, db *gorm.DB, id int64, key string, lock bool) (panelRow, error) {
	strength := ""
	if lock {
		strength = "UPDATE"
	}
	return loadPanelWithStrength(ctx, db, id, key, strength)
}

func loadPanelShare(ctx context.Context, db *gorm.DB, id int64, key string) (panelRow, error) {
	return loadPanelWithStrength(ctx, db, id, key, "SHARE")
}

func loadPanelWithStrength(ctx context.Context, db *gorm.DB, id int64, key, strength string) (panelRow, error) {
	var row panelRow
	query := panelDB(ctx, db)
	if id > 0 {
		query = query.Where("id = ?", id)
	} else {
		query = query.Where("panel_key = ?", key)
	}
	if strength != "" {
		query = query.Clauses(clause.Locking{Strength: strength})
	}
	err := query.Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return row, status.Error(codes.NotFound, "面板不存在")
	}
	if err != nil {
		return row, status.Error(codes.Unavailable, "面板配置暂不可用")
	}
	return row, nil
}

func (registry *panelRegistry) fresh(row panelRow) (*marzban.Client, error) {
	if !registry.config.ApprovesOrigin(row.Origin) {
		return nil, marzban.ErrUnavailable
	}
	if err := httputil.ValidateRemoteEndpoint(context.Background(), row.Origin, registry.endpointOptions(true)); err != nil {
		return nil, marzban.ErrUnavailable
	}
	user, err := registry.keys.open(row.ID, "username", row.AdminUsername)
	if err != nil {
		return nil, marzban.ErrUnavailable
	}
	password, err := registry.keys.open(row.ID, "password", row.AdminPassword)
	if err != nil {
		return nil, marzban.ErrUnavailable
	}
	client, err := marzban.NewCredentialClient(config.PanelConfig{
		Origin: row.Origin, CAFile: registry.config.CAFile, ProxyURL: registry.config.ProxyURL, Timeout: registry.config.Timeout,
	}, user, password, marzban.WithEndpointOptions(registry.endpointOptions(false)))
	if err != nil {
		return nil, marzban.ErrUnavailable
	}
	return client, nil
}

func (registry *panelRegistry) client(row panelRow) (*marzban.Client, error) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	entry, exists := registry.cache[row.ID]
	if exists && entry.revision == row.Revision {
		return entry.client, nil
	}
	client, err := registry.fresh(row)
	if err != nil {
		return nil, err
	}
	if exists && entry.revision > row.Revision {
		// 另一个请求已读取更新版本。当前请求保留其已读取的配置。
		client.Close()
		return client, nil
	}
	if exists {
		entry.client.Close()
	}
	registry.cache[row.ID] = panelClientEntry{revision: row.Revision, client: client}
	return client, nil
}

func (s *Server) readPanel(ctx context.Context, key string) (Panel, error) {
	_, panel, err := s.resolvePanel(ctx, key)
	return panel, err
}

func (s *Server) resolvePanel(ctx context.Context, key string) (int64, Panel, error) {
	if s.panels == nil {
		if key == panelKey && s.panel != nil {
			return 0, s.panel, nil
		}
		return 0, nil, marzban.ErrUnavailable
	}
	row, err := s.loadCachedPanelByKey(ctx, key)
	if err != nil {
		return 0, nil, marzban.ErrUnavailable
	}
	panel, err := s.panels.client(row)
	return row.ID.Int64(), panel, err
}

func (s *Server) lockPanelTarget(ctx context.Context, tx *gorm.DB, key string, requireEnabled bool) (panelRow, error) {
	if s.panels == nil {
		if key != panelKey {
			return panelRow{}, status.Error(codes.FailedPrecondition, "该面板需要启用数据库面板管理")
		}
		return panelRow{PanelKey: panelKey, CreateProtocol: s.createProtocol, Status: 1}, nil
	}
	row, err := loadPanelShare(ctx, tx, 0, key)
	if err != nil {
		return row, err
	}
	if requireEnabled && row.Status != 1 {
		return row, status.Error(codes.FailedPrecondition, "面板已停用")
	}
	return row, nil
}

func (s *Server) operationPanel(ctx context.Context, key string) (Panel, AccountWriter, error) {
	_, panel, writer, err := s.operationPanelWithID(ctx, key)
	return panel, writer, err
}

func (s *Server) operationPanelWithID(ctx context.Context, key string) (int64, Panel, AccountWriter, error) {
	panelID, panel, err := s.resolvePanel(ctx, key)
	if err != nil {
		return 0, nil, nil, err
	}
	if s.panels == nil {
		return panelID, panel, s.writer, nil
	}
	return panelID, panel, panel.(*marzban.Client), nil
}
