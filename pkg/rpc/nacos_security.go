// Package rpc 装配由配置中心提供的内网 RPC 安全配置。
package rpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/go-blade/pkg/discovery"
)

// ConfigureNacosSecurity 在内存中加载共享 RPC 配置和当前服务凭据。
func ConfigureNacosSecurity(service string, servesRPC bool, shared, credential []byte) error {
	var settings struct {
		CA       string
		Issuer   string
		Policies []machineRule
		Clients  map[string]string
	}
	if err := decodeRPCSecurityJSON(shared, &settings); err != nil {
		return errors.New("Nacos 内网 RPC 共享配置无效")
	}
	var owned struct {
		Certificate  string
		PrivateKey   string
		ClientSecret string
	}
	if err := decodeRPCSecurityJSON(credential, &owned); err != nil {
		return errors.New("Nacos 服务专属 RPC 凭据无效")
	}
	transport, err := newInternalTransport(discovery.ServiceName(service), []byte(settings.CA), []byte(owned.Certificate), []byte(owned.PrivateKey), servesRPC)
	if err != nil {
		return err
	}
	machine, err := newMachineSecurity(transport, service, settings.Issuer, settings.Policies, settings.Clients, strings.TrimSpace(owned.ClientSecret))
	if err != nil {
		return err
	}
	processTransport.Store(transport)
	processMachine.Store(machine)
	return nil
}

func decodeRPCSecurityJSON(content []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(content))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("RPC 配置必须只有一个 JSON 文档")
	}
	return nil
}
