// Package logic 实现认证微服务的具体业务逻辑。
package logic

import (
	"strings"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/xerr"
)

// GetConsentChallenge 查询授权页面展示信息；不会因为 skip=true 自动批准授权。
func (l *HydraLogic) GetConsentChallenge(challenge string) (*authv1.GetConsentChallengeResponse, error) {
	challenge = strings.TrimSpace(challenge)
	if challenge == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "consent_challenge 不能为空")
	}
	cli, err := l.ensureHydraClient()
	if err != nil {
		return nil, err
	}
	req, err := cli.GetConsentRequest(l.ctx, challenge)
	if err != nil || req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "授权请求无效或已过期")
	}
	return &authv1.GetConsentChallengeResponse{ClientId: req.Client.ClientID, ClientName: req.Client.ClientName, RequestedScope: req.RequestedScope}, nil
}
