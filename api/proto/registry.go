// Package proto 导出全仓业务微服务 Protobuf 文件描述符清单。
package proto

import (
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// AllProtoFiles 返回仓库全部 14 个业务服务 Protobuf 文件描述符（不含元模型 contract.proto）。
// 每次调用返回独立切片，调用方修改切片内容不会影响其他调用方。
func AllProtoFiles() []protoreflect.FileDescriptor {
	return []protoreflect.FileDescriptor{
		aiv1.File_api_proto_ai_v1_ai_proto,
		authv1.File_api_proto_auth_v1_auth_proto,
		commercev1.File_api_proto_commerce_v1_commerce_proto,
		commercev1.File_api_proto_commerce_v1_payment_proto,
		commercev1.File_api_proto_commerce_v1_promo_proto,
		deskv1.File_api_proto_desk_v1_desk_proto,
		fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
		mailv1.File_api_proto_mail_v1_mail_proto,
		notificationv1.File_api_proto_notification_v1_notification_proto,
		reportv1.File_api_proto_report_v1_report_proto,
		resourcev1.File_api_proto_resource_v1_resource_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
		systemv1.File_api_proto_system_v1_system_proto,
		vpnv1.File_api_proto_vpn_v1_vpn_proto,
	}
}
