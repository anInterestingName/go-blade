// Package domain 提供商城领域共享的显式身份、事务、范围和成功请求边界。
package domain

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Session 绑定经过入口验证的经营租户身份与数据库句柄。
type Session struct {
	// DB 是当前连接或事务，所有查询仍须显式指定租户。
	DB *gorm.DB
	// Actor 是经过入口复核的操作者。
	Actor jwt.BladeClaims
	// Tenant 是唯一经营租户。
	Tenant string
}

// Open 验证身份与租户并屏蔽敏感SQL参数，不执行外部RPC。
func Open(ctx context.Context, db *gorm.DB, operatingTenant string) (*Session, error) {
	a := jwt.FromClaims(ctx)
	if db == nil || a == nil || a.UserID <= 0 || operatingTenant == "" || a.TenantID != operatingTenant || tenant.FromTenant(ctx) != operatingTenant {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.Unauthorized, "身份无效", "Invalid user identity")
	}
	return &Session{DB: db.WithContext(queryContext(ctx)), Actor: *a, Tenant: operatingTenant}, nil
}

// queryContext 关闭插件的列名推断；领域查询使用原ctx显式Scope及逐表租户条件。
func queryContext(ctx context.Context) context.Context {
	return database.WithDataScope(database.WithSensitiveSQL(ctx), database.DataScope{Type: database.DataScopeAll})
}

// Table 只接受代码内固定表名并显式加入租户条件；连接别名由调用者逐表核对。
func (s *Session) Table(name string) *gorm.DB {
	return s.DB.Table("blade_commerce_"+name).Where("tenant_id = ?", s.Tenant)
}

// Live 额外排除普通业务对象的逻辑删除记录。
func (s *Session) Live(name string) *gorm.DB { return s.Table(name).Where("is_deleted = 0") }

// Lock 为同一事务内的记录查询增加排他行锁。
func Lock(q *gorm.DB) *gorm.DB { return q.Clauses(clause.Locking{Strength: "UPDATE"}) }

// LockShare 为同一事务内的只读引用校验增加共享行锁（PostgreSQL 下输出 FOR SHARE，SQLite 兼容忽略）。
func LockShare(q *gorm.DB) *gorm.DB { return q.Clauses(clause.Locking{Strength: "SHARE"}) }

// Scope 对明确的部门和本人列叠加可信DataScope，缺失时拒绝。
func Scope(ctx context.Context, q *gorm.DB, dept, user string) *gorm.DB {
	s, ok := database.FromDataScope(ctx)
	a := jwt.FromClaims(ctx)
	if !ok || a == nil {
		q.AddError(Fail(xerr.CommerceScopeUnavailable))
		return q
	}
	if s.UserID <= 0 {
		s.UserID = a.UserID
	}
	if s.DeptID <= 0 {
		s.DeptID = a.DeptID
	}
	validDepts := make([]int64, 0, len(s.DeptIDs))
	for _, id := range s.DeptIDs {
		if id > 0 {
			validDepts = append(validDepts, id)
		}
	}
	s.DeptIDs = validDepts
	switch s.Type {
	case database.DataScopeAll:
		return q
	case database.DataScopeSelf:
		return q.Where(user+" = ?", s.UserID)
	case database.DataScopeDept:
		if s.DeptID <= 0 {
			return q.Where("1 = 0")
		}
		return q.Where(dept+" = ?", s.DeptID)
	case database.DataScopeCustom, database.DataScopeDeptAndChild:
		return q.Where(dept+" IN ?", s.DeptIDs)
	case database.DataScopeUnion:
		if s.IncludeSelf {
			return q.Where("("+dept+" IN ? OR "+user+" = ?)", s.DeptIDs, s.UserID)
		}
		return q.Where(dept+" IN ?", s.DeptIDs)
	default:
		return q.Where("1 = 0")
	}
}

// AllowsCreate 检查新目录对象的服务端创建归属是否落在可信范围内。
func AllowsCreate(ctx context.Context, dept, user int64) bool {
	s, ok := database.FromDataScope(ctx)
	a := jwt.FromClaims(ctx)
	if !ok || a == nil {
		return false
	}
	if s.UserID <= 0 {
		s.UserID = a.UserID
	}
	if s.DeptID <= 0 {
		s.DeptID = a.DeptID
	}
	switch s.Type {
	case database.DataScopeAll:
		return true
	case database.DataScopeSelf:
		return user == s.UserID
	case database.DataScopeDept:
		return dept > 0 && dept == s.DeptID
	case database.DataScopeUnion:
		if s.IncludeSelf && user == s.UserID {
			return true
		}
		fallthrough
	case database.DataScopeCustom, database.DataScopeDeptAndChild:
		for _, id := range s.DeptIDs {
			if id > 0 && id == dept {
				return true
			}
		}
	}
	return false
}

// CatalogScope 限制目录创建归属范围。
func CatalogScope(ctx context.Context, q *gorm.DB) *gorm.DB {
	return Scope(ctx, q, "create_dept", "create_user")
}

// Insert 复用底座写模型填充与关联校验，不接受外部DTO。
func (s *Session) Insert(ctx context.Context, v any) error {
	return persistence.New(s.DB, s.Tenant).Create(ctx, v)
}

// Updates 为实际修改刷新真实操作者与UTC毫秒时间。
func (s *Session) Updates(values map[string]any) map[string]any {
	values["update_user"] = s.Actor.UserID
	values["update_time"] = Now()
	return values
}

// Now 返回UTC毫秒时间。
func Now() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }

// Transaction 使用 READ COMMITTED 整体重试死锁、序列化冲突和锁超时，最多三次且有请求总时限。
func (s *Session) Transaction(ctx context.Context, fn func(*Session) error) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		err = s.DB.WithContext(queryContext(ctx)).Transaction(func(tx *gorm.DB) error { c := *s; c.DB = tx; return fn(&c) }, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		switch database.ClassifyError(err) {
		case database.ErrorDeadlock, database.ErrorSerialization, database.ErrorLockUnavailable:
		default:
			return err
		}
		if attempt == 2 {
			break
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 15 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

// ParsePositive 只接受规范十进制正int64，拒绝前导零和溢出。
func ParsePositive(raw string) (int64, error) {
	n, e := strconv.ParseInt(raw, 10, 64)
	if e != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
		return 0, Fail(xerr.CommerceArithmeticInvalid)
	}
	return n, nil
}

// ID 解析规范雪花引用。
func ID(raw string) (snowflake.ID, error) {
	id, err := snowflake.ParseStrictID(raw)
	if err != nil {
		return 0, Invalid()
	}
	return id, nil
}

// OptionalID 解析可空引用。
func OptionalID(raw string) (*snowflake.ID, error) {
	if raw == "" {
		return nil, nil
	}
	n, e := ID(raw)
	return &n, e
}

// Page 校验稳定分页边界。
func Page(current, size int32) (int32, int32, error) {
	c, s, err := database.ValidatePageWithDefault(int64(current), int64(size), 20, 100)
	if err != nil || c*s > 2147483647 {
		return 0, 0, Invalid()
	}
	return int32(c), int32(s), nil
}

// Digest 以固定数组字段次序计算规范参数摘要。
func Digest(parts ...any) string {
	b, _ := json.Marshal(parts)
	d := sha256.Sum256(b)
	return hex.EncodeToString(d[:])
}

var requestPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)

// RequestID 验证稳定业务确认号。
func RequestID(v string) error {
	if !requestPattern.MatchString(v) {
		return Invalid()
	}
	return nil
}

// Duplicate 识别数据库唯一约束竞争，不暴露 SQL 参数。
func Duplicate(err error) bool {
	return database.ClassifyError(err) == database.ErrorDuplicateKey
}

// Replay 查询仅当前主体的持久成功记录。
func (s *Session) Replay(ctx context.Context, op, key, digest string) (*model.Request, error) {
	var r model.Request
	err := s.Table("request").Where("actor_id = ? AND operation = ? AND request_id = ?", s.Actor.UserID, op, key).Take(&r).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if r.ParamsDigest != digest {
		return nil, Fail(xerr.CommerceRequestConflict)
	}
	return &r, nil
}

// Command 先抢占成功请求唯一键，所有业务写入与请求行一同提交或回滚。
func (s *Session) Command(ctx context.Context, op, key, digest, kind string, fn func(*Session, snowflake.ID) error) (snowflake.ID, error) {
	if err := RequestID(key); err != nil {
		return 0, err
	}
	if r, err := s.Replay(ctx, op, key, digest); r != nil || err != nil {
		if r != nil {
			return r.ResultID, err
		}
		return 0, err
	}
	id := snowflake.NextID()
	err := s.Transaction(ctx, func(tx *Session) error {
		r := model.Request{ActorID: snowflake.ID(s.Actor.UserID), Operation: op, RequestID: key, ParamsDigest: digest, ResultType: kind, ResultID: id}
		if err := tx.Insert(ctx, &r); err != nil {
			return err
		}
		return fn(tx, id)
	})
	if Duplicate(err) {
		r, e := s.Replay(ctx, op, key, digest)
		if e != nil {
			return 0, e
		}
		if r != nil {
			return r.ResultID, nil
		}
	}
	return id, err
}

// Invalid 返回固定安全参数错误。
func Invalid() error { return xerr.NewCode(xerr.RequestParamError) }

// Fail 返回固定安全业务文案，避免把数据库或解密错误发送给调用者。
func Fail(code int) error {
	return xerr.NewCode(code)
}

// PublicError 收敛内部异常，保留明确业务错误和安全未找到语义。
func PublicError(err error) error {
	if err == nil {
		return nil
	}
	var ce *xerr.CodeError
	if errors.As(err, &ce) {
		return xerr.ToGrpcError(ce)
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return xerr.ToGrpcError(Fail(xerr.CommerceNotFound))
	}
	if errors.Is(err, persistence.ErrConflict) {
		return xerr.ToGrpcError(Fail(xerr.CommerceConflict))
	}
	if errors.Is(err, persistence.ErrReference) {
		return xerr.ToGrpcError(Fail(xerr.CommerceNotFound))
	}
	if errors.Is(err, persistence.ErrInvalidWrite) {
		return xerr.ToGrpcError(Invalid())
	}
	return xerr.ToGrpcError(xerr.NewCodeError(xerr.ServerCommonError, "商城操作失败，请稍后重试"))
}
