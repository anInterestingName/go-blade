package server

import (
	"context"
	"errors"
	"strings"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const regionTreeCacheScope = "global"

// GetRegionTree 获取国家/省/市/区县多级行政区划树。
func (s *SystemServer) GetRegionTree(ctx context.Context, req *systemv1.GetRegionTreeRequest) (*systemv1.GetRegionTreeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	name := strings.TrimSpace(req.GetName())
	parentFilter := strings.TrimSpace(req.GetParentCode())
	if name != "" {
		var regions []model.Region
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).
			Where("is_deleted = 0 AND name LIKE ?", "%"+name+"%").
			Order("sort asc, code asc").
			Find(&regions).Error; err != nil {
			logger.Component("system.region").Error(ctx, "query regions failed",
				logger.Event("system.region.tree.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "query regions failed")
		}
		return &systemv1.GetRegionTreeResponse{
			Tree: buildRegionTree(regions, parentFilter),
		}, nil
	}

	tree, err := s.loadRegionTree(ctx, parentFilter)
	if err != nil {
		if errors.Is(err, cache.ErrNotFound) {
			return &systemv1.GetRegionTreeResponse{}, nil
		}
		logger.Component("system.region").Error(ctx, "query regions failed",
			logger.Event("system.region.tree.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query regions failed")
	}
	return &systemv1.GetRegionTreeResponse{
		Tree: tree,
	}, nil
}

func regionTreeCacheKey(parentFilter string) (string, bool) {
	if strings.ContainsAny(parentFilter, "{}") {
		return "", false
	}
	if parentFilter == "" {
		return "tree:all", true
	}
	return "sub:" + parentFilter, true
}

func findRegionSubtree(nodes []*systemv1.RegionInfo, parentFilter string) []*systemv1.RegionInfo {
	if parentFilter == "" {
		return nodes
	}
	if children, found := findRegionChildrenByCode(nodes, parentFilter); found {
		return children
	}
	var matched []*systemv1.RegionInfo
	collectRegionsByParentCode(nodes, parentFilter, &matched)
	return matched
}

func findRegionChildrenByCode(nodes []*systemv1.RegionInfo, code string) ([]*systemv1.RegionInfo, bool) {
	for _, node := range nodes {
		if node == nil {
			continue
		}
		if node.Code == code {
			return node.Children, true
		}
		if children, found := findRegionChildrenByCode(node.Children, code); found {
			return children, true
		}
	}
	return nil, false
}

func collectRegionsByParentCode(nodes []*systemv1.RegionInfo, parentCode string, out *[]*systemv1.RegionInfo) {
	for _, node := range nodes {
		if node == nil {
			continue
		}
		if node.ParentCode == parentCode {
			*out = append(*out, node)
		}
		collectRegionsByParentCode(node.Children, parentCode, out)
	}
}

func (s *SystemServer) loadRegionTree(ctx context.Context, parentFilter string) ([]*systemv1.RegionInfo, error) {
	if parentFilter != "" {
		if cacheKey, ok := regionTreeCacheKey(parentFilter); ok && s.regionTreeCache != nil {
			tree, err := s.regionTreeCache.GetOrLoadInScopeWithGeneration(ctx, regionTreeCacheScope, cacheKey, 30*time.Minute, func(loadCtx context.Context) ([]*systemv1.RegionInfo, error) {
				// 优先从全局 tree:all 派生子树，避免每个父编码冷缓存重复全表扫描 blade_region。
				allTree, err := s.loadRegionTree(loadCtx, "")
				if err != nil {
					return nil, err
				}
				sub := findRegionSubtree(allTree, parentFilter)
				if len(sub) == 0 {
					return nil, cache.ErrNotFound
				}
				return sub, nil
			})
			if err != nil {
				return nil, err
			}
			return svc.CloneRegionTree(tree), nil
		}
	}
	load := func(loadCtx context.Context) ([]*systemv1.RegionInfo, error) {
		var regions []model.Region
		if err := s.svcCtx.DB.WithContext(loadCtx).Model(&model.Region{}).
			Where("is_deleted = 0").
			Order("sort asc, code asc").
			Find(&regions).Error; err != nil {
			return nil, err
		}
		tree := buildRegionTree(regions, parentFilter)
		if len(tree) == 0 {
			return nil, cache.ErrNotFound
		}
		return tree, nil
	}
	if cacheKey, ok := regionTreeCacheKey(parentFilter); ok && s.regionTreeCache != nil {
		tree, err := s.regionTreeCache.GetOrLoadInScopeWithGeneration(ctx, regionTreeCacheScope, cacheKey, 30*time.Minute, load)
		if err != nil {
			return nil, err
		}
		return svc.CloneRegionTree(tree), nil
	}
	return load(ctx)
}

func (s *SystemServer) invalidateRegionTreeCache(ctx context.Context) {
	if s == nil || s.regionTreeCache == nil {
		return
	}
	_ = s.regionTreeCache.InvalidateScope(ctx, regionTreeCacheScope)
}

// ListRegions 查询行政区划平铺或按父节点懒加载列表。
func (s *SystemServer) ListRegions(ctx context.Context, req *systemv1.ListRegionsRequest) (*systemv1.ListRegionsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("is_deleted = 0")
	if req != nil {
		if pCode := strings.TrimSpace(req.GetParentCode()); pCode != "" {
			query = query.Where("parent_code = ?", pCode)
		}
		if code := strings.TrimSpace(req.GetCode()); code != "" {
			query = query.Where("code LIKE ?", "%"+code+"%")
		}
		if name := strings.TrimSpace(req.GetName()); name != "" {
			query = query.Where("name LIKE ?", "%"+name+"%")
		}
		if req.GetRegionLevel() > 0 {
			query = query.Where("region_level = ?", req.GetRegionLevel())
		}
	}

	var total int64
	var regions []model.Region
	paginated := req != nil && (req.GetCurrent() > 0 || req.GetSize() > 0)
	if paginated {
		if err := query.Count(&total).Error; err != nil {
			logger.Component("system.region").Error(ctx, "count regions failed",
				logger.Event("system.region.count.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "count regions failed")
		}
		if total == 0 {
			return &systemv1.ListRegionsResponse{Total: 0}, nil
		}
		current, size := normalizePage(int64(req.GetCurrent()), int64(req.GetSize()))
		offset := int((current - 1) * size)
		if err := query.Order("sort asc, code asc").Offset(offset).Limit(int(size)).Find(&regions).Error; err != nil {
			logger.Component("system.region").Error(ctx, "list regions failed",
				logger.Event("system.region.list.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "list regions failed")
		}
	} else {
		if err := query.Order("sort asc, code asc").Find(&regions).Error; err != nil {
			logger.Component("system.region").Error(ctx, "list regions failed",
				logger.Event("system.region.list.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "list regions failed")
		}
		total = int64(len(regions))
	}

	records := make([]*systemv1.RegionInfo, 0, len(regions))
	for _, r := range regions {
		records = append(records, toRegionInfo(r))
	}
	return &systemv1.ListRegionsResponse{
		Records: records,
		Total:   total,
	}, nil
}

// SaveRegion 新增或修改行政区划节点（按 code 存在性执行 Upsert，并自动推导 ancestors）。
func (s *SystemServer) SaveRegion(ctx context.Context, req *systemv1.SaveRegionRequest) (*systemv1.SaveRegionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
		return nil, status.Error(codes.PermissionDenied, "仅平台租户可维护行政区划")
	}

	code := strings.TrimSpace(req.GetCode())
	name := strings.TrimSpace(req.GetName())
	if code == "" || name == "" {
		return nil, status.Error(codes.InvalidArgument, "code and name cannot be empty")
	}

	parentCode := strings.TrimSpace(req.GetParentCode())
	if parentCode == "" {
		parentCode = "00"
	}

	if code == "00" || len(code) > 12 || strings.ContainsAny(code, "/\\\\,") {
		return nil, status.Error(codes.InvalidArgument, "区划编码无效")
	}
	if err := s.validateRegionParent(ctx, code, parentCode); err != nil {
		return nil, err
	}
	ancestors := ""
	if parentCode == "00" {
		ancestors = "0,00"
	}
	if ancestors == "" {
		var parent model.Region
		if err := s.svcCtx.DB.WithContext(ctx).Where("code = ? AND is_deleted = 0", parentCode).First(&parent).Error; err == nil {
			if strings.TrimSpace(parent.Ancestors) != "" {
				ancestors = parent.Ancestors + "," + parent.Code
			} else {
				ancestors = parent.Code
			}
		} else {
			ancestors = parentCode
		}
	}

	var existing model.Region
	err := s.svcCtx.DB.WithContext(ctx).Where("code = ?", code).First(&existing).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		entity := model.Region{
			Code:         code,
			ParentCode:   parentCode,
			Ancestors:    ancestors,
			Name:         name,
			ProvinceCode: strings.TrimSpace(req.GetProvinceCode()),
			ProvinceName: strings.TrimSpace(req.GetProvinceName()),
			CityCode:     strings.TrimSpace(req.GetCityCode()),
			CityName:     strings.TrimSpace(req.GetCityName()),
			DistrictCode: strings.TrimSpace(req.GetDistrictCode()),
			DistrictName: strings.TrimSpace(req.GetDistrictName()),
			RegionLevel:  int(req.GetRegionLevel()),
			Sort:         int(req.GetSort()),
			Remark:       strings.TrimSpace(req.GetRemark()),
			IsDeleted:    0,
		}
		if createErr := s.svcCtx.DB.WithContext(ctx).Create(&entity).Error; createErr != nil {
			logger.Component("system.region").Error(ctx, "create region failed",
				logger.Event("system.region.create.failed"),
				logger.Err(createErr),
			)
			return nil, status.Error(codes.Internal, "create region failed")
		}
		s.invalidateRegionTreeCache(ctx)
		return &systemv1.SaveRegionResponse{Code: code}, nil
	} else if err != nil {
		return nil, status.Error(codes.Internal, "query region failed")
	}

	if existing.ParentCode != parentCode {
		var children int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("parent_code = ? AND is_deleted = 0", code).Count(&children).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询子区划失败")
		}
		if children > 0 {
			return nil, status.Error(codes.InvalidArgument, "存在下级区划，不能直接调整上级")
		}
	}
	updates := map[string]any{
		"parent_code":   parentCode,
		"ancestors":     ancestors,
		"name":          name,
		"province_code": strings.TrimSpace(req.GetProvinceCode()),
		"province_name": strings.TrimSpace(req.GetProvinceName()),
		"city_code":     strings.TrimSpace(req.GetCityCode()),
		"city_name":     strings.TrimSpace(req.GetCityName()),
		"district_code": strings.TrimSpace(req.GetDistrictCode()),
		"district_name": strings.TrimSpace(req.GetDistrictName()),
		"region_level":  int(req.GetRegionLevel()),
		"sort":          int(req.GetSort()),
		"remark":        strings.TrimSpace(req.GetRemark()),
		"is_deleted":    0,
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("code = ?", code).Updates(updates).Error; err != nil {
		logger.Component("system.region").Error(ctx, "update region failed",
			logger.Event("system.region.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update region failed")
	}
	s.invalidateRegionTreeCache(ctx)
	return &systemv1.SaveRegionResponse{Code: code}, nil
}

// DeleteRegions 批量逻辑删除行政区划节点。
func (s *SystemServer) DeleteRegions(ctx context.Context, req *systemv1.DeleteRegionsRequest) (*systemv1.DeleteRegionsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
		return nil, status.Error(codes.PermissionDenied, "仅平台租户可删除行政区划")
	}
	if req == nil || len(req.GetCodes()) == 0 {
		return &systemv1.DeleteRegionsResponse{Affected: 0}, nil
	}

	validCodes := make([]string, 0, len(req.GetCodes()))
	for _, c := range req.GetCodes() {
		if trimmed := strings.TrimSpace(c); trimmed != "" {
			validCodes = append(validCodes, trimmed)
		}
	}
	if len(validCodes) == 0 {
		return &systemv1.DeleteRegionsResponse{Affected: 0}, nil
	}

	for _, code := range validCodes {
		if code == "00" {
			return nil, status.Error(codes.InvalidArgument, "根区划不可删除")
		}
	}
	var children int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("parent_code IN ? AND is_deleted = 0", validCodes).Count(&children).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询子区划失败")
	}
	if children > 0 {
		return nil, status.Error(codes.InvalidArgument, "存在下级区划，请先处理子项")
	}
	res := s.svcCtx.DB.WithContext(ctx).Model(&model.Region{}).Where("code IN ? AND is_deleted = 0", validCodes).Update("is_deleted", 1)
	if res.Error != nil {
		logger.Component("system.region").Error(ctx, "delete regions failed",
			logger.Event("system.region.delete.failed"),
			logger.Err(res.Error),
		)
		return nil, status.Error(codes.Internal, "delete regions failed")
	}
	if res.RowsAffected > 0 {
		s.invalidateRegionTreeCache(ctx)
	}
	return &systemv1.DeleteRegionsResponse{Affected: res.RowsAffected}, nil
}

func toRegionInfo(r model.Region) *systemv1.RegionInfo {
	return &systemv1.RegionInfo{
		Code:         r.Code,
		ParentCode:   r.ParentCode,
		Ancestors:    r.Ancestors,
		Name:         r.Name,
		ProvinceCode: r.ProvinceCode,
		ProvinceName: r.ProvinceName,
		CityCode:     r.CityCode,
		CityName:     r.CityName,
		DistrictCode: r.DistrictCode,
		DistrictName: r.DistrictName,
		RegionLevel:  int32(r.RegionLevel),
		Sort:         int32(r.Sort),
		Remark:       r.Remark,
	}
}

func buildRegionTree(regions []model.Region, parentCodeFilter string) []*systemv1.RegionInfo {
	if len(regions) == 0 {
		return nil
	}
	nodes := make([]*systemv1.RegionInfo, len(regions))
	nodeMap := make(map[string]*systemv1.RegionInfo, len(regions))
	for i, r := range regions {
		node := toRegionInfo(r)
		nodes[i] = node
		nodeMap[node.Code] = node
	}

	var roots []*systemv1.RegionInfo
	for _, node := range nodes {
		if node.ParentCode != "" && node.ParentCode != "0" {
			if parent, ok := nodeMap[node.ParentCode]; ok {
				parent.Children = append(parent.Children, node)
				continue
			}
		}
		roots = append(roots, node)
	}

	if parentCodeFilter != "" {
		if parentNode, ok := nodeMap[parentCodeFilter]; ok {
			return parentNode.Children
		}
		var matched []*systemv1.RegionInfo
		for _, node := range nodes {
			if node.ParentCode == parentCodeFilter {
				matched = append(matched, node)
			}
		}
		return matched
	}
	return roots
}
