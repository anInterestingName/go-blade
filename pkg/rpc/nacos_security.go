// Package rpc 装配由配置中心提供的内网 RPC 安全配置。
package rpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/discovery"
)

// SecuritySnapshot 保存进程级内网传输与机器鉴权状态的快照，用于在隔离测试后恢复原状态。
type SecuritySnapshot struct {
	transport *internalTransport
	machine   *machineSecurity
}

// SnapshotSecurity 读取当前进程级内网传输与机器鉴权状态快照。
func SnapshotSecurity() SecuritySnapshot {
	return SecuritySnapshot{
		transport: processTransport.Load(),
		machine:   processMachine.Load(),
	}
}

// Restore 将进程级内网传输与机器鉴权状态恢复为快照保存时的值。
func (s SecuritySnapshot) Restore() {
	processTransport.Store(s.transport)
	processMachine.Store(s.machine)
}

// ConfigureNacosSecurity 按环境等级在内存中校验并装配共享 RPC 配置和当前服务凭据。
// 仅当 profile 显式为 dev 且未提供证书材料时允许豁免 gRPC TLS；test、prod 及空值一律按严格 TLS 校验。
func ConfigureNacosSecurity(profile, service string, servesRPC bool, shared, credential []byte) error {
	transport, machine, err := buildNacosSecurity(profile, service, servesRPC, shared, credential)
	if err != nil {
		return err
	}
	processTransport.Store(transport)
	processMachine.Store(machine)
	return nil
}

// ValidateNacosSecurity 校验给定环境等级下的共享 RPC 配置与服务凭据是否合法，不修改当前进程级安全状态。
func ValidateNacosSecurity(profile, service string, servesRPC bool, shared, credential []byte) error {
	_, _, err := buildNacosSecurity(profile, service, servesRPC, shared, credential)
	return err
}

func buildNacosSecurity(profile, service string, servesRPC bool, shared, credential []byte) (*internalTransport, *machineSecurity, error) {
	effProfile, err := config.ParseProfile(profile)
	if err != nil {
		return nil, nil, err
	}
	var settings struct {
		CA       string
		Issuer   string
		Policies []machineRule
		Clients  map[string]string
	}
	if err := decodeRPCSecurityJSON(shared, &settings); err != nil {
		return nil, nil, errors.New("Nacos 内网 RPC 共享配置无效")
	}
	var owned struct {
		Certificate  string
		PrivateKey   string
		ClientSecret string
	}
	if err := decodeRPCSecurityJSON(credential, &owned); err != nil {
		return nil, nil, errors.New("Nacos 服务专属 RPC 凭据无效")
	}
	hasTLS := strings.TrimSpace(settings.CA) != "" ||
		strings.TrimSpace(owned.Certificate) != "" ||
		strings.TrimSpace(owned.PrivateKey) != ""
	var transport *internalTransport
	if effProfile != config.ProfileDev || hasTLS {
		transport, err = newInternalTransport(discovery.ServiceName(service), []byte(settings.CA), []byte(owned.Certificate), []byte(owned.PrivateKey), servesRPC)
		if err != nil {
			return nil, nil, err
		}
	}
	machine, err := newMachineSecurity(effProfile, transport, service, settings.Issuer, settings.Policies, settings.Clients, strings.TrimSpace(owned.ClientSecret))
	if err != nil {
		return nil, nil, err
	}
	return transport, machine, nil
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
