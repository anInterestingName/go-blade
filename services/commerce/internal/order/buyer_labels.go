// Package order 从已授权订单装配兑换人名称与筛选候选。
package order

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	buyerBatchSize   = 100
	buyerOptionLimit = 20
)

var orderLogger = logger.Component("commerce.order")

// BuyerLabelClient 定义 System 的业务引用名称读取契约。
type BuyerLabelClient interface {
	ResolveReferencedUserLabels(context.Context, *systemv1.ResolveReferencedUserLabelsRequest, ...grpc.CallOption) (*systemv1.ResolveReferencedUserLabelsResponse, error)
}

// BuyerDirectory 透传已授权的请求身份并读取订单引用的用户。
type BuyerDirectory struct {
	// Client 是 System 内网客户端。
	Client BuyerLabelClient
}

func (d BuyerDirectory) lookup(ctx context.Context, ids []string, keyword string) ([]*systemv1.ReferencedUserLabel, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if d.Client == nil {
		return nil, status.Error(codes.Unavailable, "兑换人名称暂不可用")
	}
	call, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	out, err := d.Client.ResolveReferencedUserLabels(call, &systemv1.ResolveReferencedUserLabelsRequest{
		Purpose: systemv1.ReferencedUserPurpose_REFERENCED_USER_PURPOSE_COMMERCE_ORDER_BUYER,
		UserIds: ids, Keyword: keyword,
	}, rpc.WithoutRetry())
	if err != nil {
		return nil, err
	}
	return out.GetUsers(), nil
}

func (d BuyerDirectory) attach(ctx context.Context, rows []*v1.Order, known []*systemv1.ReferencedUserLabel) {
	users := make(map[string]*systemv1.ReferencedUserLabel, len(known))
	for _, user := range known {
		users[user.GetId()] = user
	}
	if d.Client != nil {
		seen := make(map[string]struct{}, len(rows))
		ids := make([]string, 0, len(rows))
		for _, row := range rows {
			if row == nil {
				continue
			}
			id := row.GetBuyerId()
			if _, ok := users[id]; ok {
				continue
			}
			if _, err := domain.ID(id); err != nil {
				continue
			}
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				ids = append(ids, id)
			}
		}
		if len(ids) > 0 {
			found, err := d.lookup(ctx, ids, "")
			if err != nil {
				orderLogger.Warn(ctx, "订单兑换人名称查询失败",
					logger.Event("commerce.order.buyer_labels.failed"),
					logger.String(logger.FieldGRPCCode, status.Code(err).String()),
				)
			}
			for _, user := range found {
				users[user.GetId()] = user
			}
		}
	}
	for _, row := range rows {
		user := users[row.GetBuyerId()]
		row.BuyerName, row.BuyerAccount = user.GetName(), user.GetAccount()
		if label := buyerLabel(user); label != "" {
			row.Translations = map[string]*systemv1.TranslationField{
				"buyer_id": {Items: []*systemv1.TranslationItem{{Value: row.GetBuyerId(), Label: label}}},
			}
		}
	}
}

func buyerLabel(user *systemv1.ReferencedUserLabel) string {
	if name := strings.TrimSpace(user.GetName()); name != "" {
		return name
	}
	return strings.TrimSpace(user.GetAccount())
}

// BuyerOptions 按当前可见订单查找兑换人选项，最多返回 20 项。
func (o Service) BuyerOptions(ctx context.Context, keyword string) (*v1.OrderBuyerOptions, error) {
	if utf8.RuneCountInString(keyword) > 254 {
		return nil, domain.Invalid()
	}
	s, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}
	keyword = strings.TrimSpace(keyword)
	out := &v1.OrderBuyerOptions{}
	if keyword == "" {
		return out, nil
	}
	q := VisibleOrders(ctx, s, false)
	var users []*systemv1.ReferencedUserLabel
	seenUsers := make(map[string]struct{})
	appendUsers := func(items []*systemv1.ReferencedUserLabel) {
		for _, user := range items {
			id := user.GetId()
			if id == "" {
				continue
			}
			if _, ok := seenUsers[id]; ok {
				continue
			}
			seenUsers[id] = struct{}{}
			users = append(users, user)
		}
	}
	if id, idErr := domain.ID(keyword); idErr == nil {
		exactUsers, exactErr := o.findBuyers(ctx, q.Session(&gorm.Session{}).Where("buyer_id = ?", id), "", 1)
		if exactErr != nil {
			return nil, exactErr
		}
		appendUsers(exactUsers)
	}
	matchedUsers, err := o.findBuyers(ctx, q, keyword, buyerOptionLimit)
	if err != nil {
		return nil, err
	}
	appendUsers(matchedUsers)
	if len(users) > buyerOptionLimit {
		users = users[:buyerOptionLimit]
	}
	for _, user := range users {
		label := buyerLabel(user)
		if label == "" {
			continue
		}
		if account := strings.TrimSpace(user.GetAccount()); account != "" && account != label {
			label += " · " + account
		}
		out.Records = append(out.Records, &systemv1.TranslationItem{Value: user.GetId(), Label: label})
	}
	return out, nil
}

func (o Service) findBuyers(ctx context.Context, q *gorm.DB, keyword string, limit int) ([]*systemv1.ReferencedUserLabel, error) {
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	var users []*systemv1.ReferencedUserLabel
	var after snowflake.ID
	for len(users) < limit {
		var ids []snowflake.ID
		err := q.WithContext(ctx).Distinct("buyer_id").Where("buyer_id > ?", after).
			Order("buyer_id ASC").Limit(buyerBatchSize).Pluck("buyer_id", &ids).Error
		if err != nil {
			if ctx.Err() != nil {
				return nil, status.Error(codes.Unavailable, "兑换人查询暂不可用")
			}
			return nil, err
		}
		if len(ids) == 0 {
			break
		}
		raw := make([]string, 0, len(ids))
		for _, id := range ids {
			raw = append(raw, id.String())
		}
		batch, err := o.Directory.lookup(ctx, raw, keyword)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "兑换人名称暂不可用")
		}
		users = append(users, batch...)
		if len(ids) < buyerBatchSize {
			break
		}
		after = ids[len(ids)-1]
	}
	if len(users) > limit {
		users = users[:limit]
	}
	return users, nil
}
