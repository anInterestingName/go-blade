// Package handler 将商城选品接口桥接到受信履约目录。
package handler

import (
	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/response"
)

type commerceEntitlementVO struct {
	VersionID    string            `json:"version_id"`
	Title        string            `json:"title"`
	DisplayItems []commerceDisplay `json:"display_items"`
	MaxQuantity  int32             `json:"max_quantity"`
	NodeNames    []string          `json:"node_names,omitempty"`
}

type commerceDisplay struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

func commerceEntitlementView(version *fv1.EntitlementVersion) commerceEntitlementVO {
	items := make([]commerceDisplay, 0, len(version.GetDisplayItems()))
	for _, item := range version.GetDisplayItems() {
		items = append(items, commerceDisplay{Label: item.GetLabel(), Value: item.GetValue()})
	}
	return commerceEntitlementVO{VersionID: version.GetVersionId(), Title: version.GetTitle(), DisplayItems: items, MaxQuantity: version.GetMaxQuantity(), NodeNames: version.GetNodeNames()}
}

type commerceProviderVO struct {
	Code         string `json:"code"`
	Name         string `json:"name"`
	SalesEnabled bool   `json:"sales_enabled"`
}

func commerceProvidersView(r *cv1.FulfillmentProviders) any {
	records := make([]commerceProviderVO, 0, len(r.GetRecords()))
	for _, provider := range r.GetRecords() {
		records = append(records, commerceProviderVO{Code: provider.GetCode(), Name: provider.GetName(), SalesEnabled: provider.GetSalesEnabled()})
	}
	return records
}

func commerceFulfillmentVersionsView(r *fv1.ListEntitlementVersionsResponse) any {
	records := make([]commerceEntitlementVO, 0, len(r.GetRecords()))
	for _, version := range r.GetRecords() {
		records = append(records, commerceEntitlementView(version))
	}
	return response.NewIPage(records, r.GetTotal(), int64(r.GetCurrent()), int64(r.GetSize()))
}
