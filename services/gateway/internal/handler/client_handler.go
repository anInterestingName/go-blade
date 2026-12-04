// Package handler 提供客户端管理的 VO 适配模型。
package handler

import (
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/snowflake"
)

type clientTokenPolicy struct {
	Audiences           []string `json:"audiences,omitempty"`
	TenantIDs           []string `json:"tenantIds,omitempty"`
	AccessTokenSeconds  int32    `json:"accessTokenSeconds,omitempty"`
	RefreshTokenSeconds int32    `json:"refreshTokenSeconds,omitempty"`
}

func toClientTokenPolicy(p *authv1.ClientTokenPolicy) *clientTokenPolicy {
	if p == nil {
		return nil
	}
	return &clientTokenPolicy{Audiences: p.Audiences, TenantIDs: p.TenantIds, AccessTokenSeconds: p.AccessTokenSeconds, RefreshTokenSeconds: p.RefreshTokenSeconds}
}

type clientMutationRequest struct {
	Action         string             `json:"action" validate:"required" label_en:"Action"`
	OperationKey   string             `json:"operationKey" validate:"required" label_en:"Operation key"`
	ID             snowflake.ID       `json:"id"`
	Revision       int64              `json:"revision"`
	Name           string             `json:"name"`
	Kind           string             `json:"kind"`
	Scopes         []string           `json:"scopes"`
	RedirectURIs   []string           `json:"redirectUris"`
	RefreshEnabled bool               `json:"refreshEnabled"`
	TokenPolicy    *clientTokenPolicy `json:"tokenPolicy,omitempty"`
}

type clientVO struct {
	ID              snowflake.ID           `json:"id"`
	ClientID        string                 `json:"clientId"`
	Name            string                 `json:"name"`
	Kind            string                 `json:"kind"`
	Scopes          []string               `json:"scopes"`
	RedirectURIs    []string               `json:"redirectUris"`
	RefreshEnabled  bool                   `json:"refreshEnabled"`
	TokenPolicy     *clientTokenPolicy     `json:"tokenPolicy,omitempty"`
	Revision        int64                  `json:"revision"`
	State           string                 `json:"state"`
	OperationKey    string                 `json:"operationKey"`
	OperationAction string                 `json:"operationAction"`
	RecoveryRequest *clientMutationRequest `json:"recoveryRequest,omitempty"`
}

func toClientVO(in *authv1.ClientInfo) clientVO {
	if in == nil {
		return clientVO{}
	}
	out := clientVO{ID: snowflake.ID(in.Id), ClientID: in.ClientId, Name: in.Name, Kind: in.Kind, Scopes: in.Scopes, RedirectURIs: in.RedirectUris, RefreshEnabled: in.RefreshEnabled, TokenPolicy: toClientTokenPolicy(in.TokenPolicy), Revision: in.Revision, State: in.State, OperationKey: in.OperationKey, OperationAction: in.OperationAction}
	if r := in.RecoveryRequest; r != nil {
		out.RecoveryRequest = &clientMutationRequest{Action: r.Action, OperationKey: r.OperationKey, ID: snowflake.ID(r.Id), Revision: r.Revision, Name: r.Name, Kind: r.Kind, Scopes: r.Scopes, RedirectURIs: r.RedirectUris, RefreshEnabled: r.RefreshEnabled, TokenPolicy: toClientTokenPolicy(r.TokenPolicy)}
	}
	return out
}

type clientMutationVO struct {
	Client   clientVO `json:"client"`
	Secret   string   `json:"secret,omitempty"`
	Replayed bool     `json:"replayed"`
}

func toListClientsVO(in *authv1.ListClientsResponse) map[string]any {
	rows := []clientVO{}
	if in == nil {
		return map[string]any{"records": rows, "total": int64(0), "current": int64(0), "size": int64(0)}
	}
	for _, row := range in.Records {
		rows = append(rows, toClientVO(row))
	}
	return map[string]any{"records": rows, "total": in.Total, "current": in.Current, "size": in.Size}
}

func toClientMutationVO(in *authv1.ClientMutationResponse) clientMutationVO {
	if in == nil {
		return clientMutationVO{}
	}
	return clientMutationVO{Client: toClientVO(in.Client), Secret: in.Secret, Replayed: in.Replayed}
}
