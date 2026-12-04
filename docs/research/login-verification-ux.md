# 登录验证码交互调研

调研日期为 2026-11-16。场景为账号密码与邮箱验证码共同完成登录，图形验证码用于保护邮件验证码发送。调研时页面在发送请求结束后重新加载并清空图形验证码，用户容易误认为刚才的输入有误。

本次依据官方帮助文档与产品接入文档核查，未使用真实账号执行浏览器登录验收。产品实际流程、验证码组件能力和当前项目建议分别标明。

## 主流应用的实际流程

| 应用 | 官方资料能够确认的流程 | 对当前交互的参考价值 |
| --- | --- | --- |
| GitHub | 先填写用户名和密码。未开启 2FA 的用户在新设备或未知设备登录时，可能进入设备验证。采用邮件路径时，验证码发送到账号关联邮箱，页面提供收件邮箱线索。已安装 GitHub Mobile 时可优先通过移动应用验证，并可在移动设备不可用时请求邮件码。 | 将账号密码与邮箱验证码安排为先后两步，进入邮箱验证阶段后明确告诉用户去哪里收码。 |
| AWS | 提供账号邮箱与密码后，有时还需要输入邮件中的一次性验证码。 | 密码提交后再展示所需的邮箱验证步骤。 |
| Atlassian | 管理员可以要求用户在访问应用前完成额外身份验证。用户从邮件获取六位验证码，在指定输入框提交。邮件码有效期为 30 分钟，验证会话有效期为 7 天。帮助文档明确提供重发入口。 | 邮箱验证阶段保留明确输入框、重发入口与有效期提示。 |
| Slack Frontline Members | 用户名登录路径为选择 Sign In with Password，提交用户名密码并继续，收到邮件验证码后输入并继续。该路径限 Frontline Members。 | 提供了密码提交后再输入邮件验证码的直接案例。Slack 普通邮箱登录还支持邮件码、Passkey 与 SSO 等路径。 |
| Notion | 官方分别列出“邮箱和邮件验证码”与“邮箱和密码”两种登录方式。 | 如果将来调整登录策略，可参考独立的邮箱验证码登录入口。当前项目采用密码与邮箱联合验证，直接套用需要同步调整认证规则。 |
| 腾讯云账号保护 | 手机验证码登录保护先输入账号密码，再进入手机验证码页面，获取并提交验证码。MFA 登录保护也在密码后进入专门验证页面。 | 手机渠道展示了可参考的两阶段结构，当前邮箱渠道可采用类似的信息组织。 |

上述各项对应来源如下。

- GitHub《Verifying new devices when signing in》说明账号密码、设备验证和邮箱码的先后关系，以及收件邮箱提示。[官方文档](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/verifying-new-devices-when-signing-in)
- AWS《Troubleshooting AWS account sign-in issues》的“I need my account verification code”段落说明邮箱密码提交后的邮件码要求。[官方文档](https://docs.aws.amazon.com/signin/latest/userguide/troubleshooting-sign-in-issues.html)
- Atlassian《Verify your identity》说明六位邮件码、验证码有效期与会话有效期。[官方文档](https://support.atlassian.com/atlassian-account/docs/verify-your-identity/)
- Atlassian《Login issues related to identity verification》列出重发验证码入口和收件排查步骤。[官方文档](https://support.atlassian.com/atlassian-account/docs/login-issues-related-to-identity-verification/)
- Slack《Sign in to Slack》的“Sign in with a username”段落说明 Frontline Members 的密码与邮件码顺序。根代理已打开核查。[官方文档](https://slack.com/help/articles/212681477-Sign-in-to-Slack)
- Notion《Log in & out》分别列出邮箱验证码与密码登录方式。[官方文档](https://www.notion.com/help/log-in-and-out)
- 腾讯云《账号保护》说明手机验证码与 MFA 登录保护的分阶段操作。根代理核查页面更新时间为 2026-07-17。[官方文档](https://cloud.tencent.com/document/product/378/131648)

## 图形验证码与风险检测组件的能力

| 服务 | 官方资料能够确认的行为 | 与当前问题的关系 |
| --- | --- | --- |
| 阿里云验证码 2.0 | 弹出式验证失败会刷新，验证成功后完成校验并关闭弹窗。 | 图形验证通过后结束该交互，以关闭弹窗表达成功。用户继续处理邮件验证码。 |
| 阿里云验证码 2.0 无痕验证 | 无痕形态可以让安全用户无感通过，对风险用户弹出基础挑战。基础验证形态为全量展示。 | 后续可以评估基于风险减少手动验证，需配合验证码服务与后端校验能力。 |
| 腾讯云验证码 Web 接入 | 可通过按钮打开验证码弹窗。成功回调返回 `ret = 0` 及 `ticket`，业务后端继续校验票据。 | 可把图形验证绑定到“获取验证码”操作，业务请求根据校验结果推进。 |
| Auth0 Bot Detection | CAPTCHA 触发可配置为 Never、When Risky 或 Always，适用于密码、无密码及密码重置流程。支持按风险要求额外验证，当前默认响应为 Auth Challenge。 | 按风险触发验证码是认证平台提供的能力，采用时需要服务端检测与校验支持。 |

- 阿里云《客户端 UI 展示及自定义配置》说明弹出式验证码的成功关闭、失败刷新行为。[官方文档](https://help.aliyun.com/zh/captcha/captcha2-0/user-guide/client-ui-description-and-custom-configuration)
- 阿里云《功能相关问题》的第 7 至第 9 个问题说明无痕验证与基础验证的触发差异。根代理已打开核查。[官方文档](https://help.aliyun.com/zh/captcha/captcha2-0/user-guide/function-related-issues)
- 腾讯云《Web 接入》说明按钮触发弹窗、成功回调及后端票据验证。根代理核查页面更新时间为 2026-11-03。[官方文档](https://cloud.tencent.com/document/product/1110/36841)
- Auth0《Bot Detection》说明验证码触发策略与支持流程。[官方文档](https://auth0.com/docs/secure/attack-protection/bot-detection)

这些接入文档证明组件支持相应交互。要确认某个应用在特定账号、地区和风险状态下使用的验证码流程，仍需该应用的实际登录验收。

## 当前项目可采用的流程

以下为结合调研与当前代码提出的产品建议。

1. 初始页面显示租户、账号和密码，主按钮为“获取邮箱验证码”。
2. 用户点击后弹出图形验证，提交时同时调用现有发信接口，保持服务器对验证码的校验与一次性消费。
3. 图形码错误时保留弹窗，明确提示错误并提供新挑战。
4. 发送请求受理后关闭弹窗，转入邮箱验证页面或同一表单的邮箱验证状态，自动聚焦邮箱验证码输入框。
5. 邮箱验证阶段显示受理状态、重发倒计时、“验证并登录”和“返回修改账号”。
6. 用户重新发送时获取新的图形挑战，再发起发送请求。

当前代码核查表明，前端发送请求结束时会调用 `loadCaptcha()`，该方法会清空图形验证码。后端使用 `VerifyCaptcha(..., true)` 一次性消费图形验证码。可将新挑战的获取推迟到重发操作，已消费的挑战需要失效处理。

发信接口的 `accepted` 表达请求已受理。界面提示可以使用“验证码请求已受理，请查收已绑定邮箱”，投递成功提示需要与后端确认的投递状态对应。

## 核查边界

后续工程已采用分步与弹窗交互，并补齐四角星Logo、错误凭据反馈及冷却期间原事务继续验证。最新实现规则见[Saber需求0.3](../../../Saber/doc/requirements/REQ-2026-021-two-method-login.md)，本笔记保留当时调研事实与来源。

- 应用帮助文档能够确认登录步骤及邮件验证反馈，部分文档没有说明图形验证码出现条件和刷新行为。
- 本次材料支持分阶段验证、明确重发入口及成功关闭图形验证组件的设计依据。
- 阿里云、腾讯云验证码接入示例属于组件能力材料。腾讯云账号保护属于产品实际操作文档。
- 图形验证码按风险出现需要认证系统具备风险判断能力，前端交互调整可以先采用发送操作触发弹窗。
