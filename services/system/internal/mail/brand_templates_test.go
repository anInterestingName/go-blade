package mail

import (
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

func TestBrandProfile_CRUDValidationOptimisticLockAndCache(t *testing.T) {
	env := newMailTestEnv(t)
	platCtx := actorCtx("000000", 1, "platform-admin")
	tenantCtx := actorCtx("100001", 2, "tenant-admin")

	// 1. 未配置时返回系统默认值（revision=0, is_customized=false）。
	defPlat, err := env.svc.GetBrandProfile(platCtx, "000000")
	require.NoError(t, err)
	require.False(t, defPlat.GetIsCustomized())
	require.Zero(t, defPlat.GetRevision())
	require.Equal(t, pkgmail.ChannelModeCustom, defPlat.GetChannelMode())
	require.Equal(t, "Blade", defPlat.GetBrandName())
	require.Equal(t, "#1677FF", defPlat.GetPrimaryColor())

	defTenant, err := env.svc.GetBrandProfile(tenantCtx, "100001")
	require.NoError(t, err)
	require.Equal(t, pkgmail.ChannelModeInheritPlatform, defTenant.GetChannelMode())

	// 2. 校验非法 URL、非法主题色与邮件头控制字符注入（含首尾 \r\n）。
	_, err = env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "Acme",
		LogoUrl:      "http://insecure.example.com/logo.png",
		PrimaryColor: "#1677FF",
	})
	assertBizCode(t, err, xerr.RequestParamError)

	_, err = env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "Acme",
		PrimaryColor: "blue",
	})
	assertBizCode(t, err, xerr.RequestParamError)

	_, err = env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:       "Acme",
		PrimaryColor:    "#1677FF",
		DefaultFromName: "Acme Mail\r\n",
	})
	assertBizCode(t, err, xerr.MailHeaderInjection)

	_, err = env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "Acme",
		PrimaryColor: "#1677FF",
		SupportUrl:   "javascript:alert(1)",
	})
	assertBizCode(t, err, xerr.RequestParamError)

	// 3. 首次保存成功，校验 revision 递增、小写 hex 规范化为大写、Redis 缓存与策略总览版本号即时收敛。
	saved, err := env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:       "Acme Cloud",
		LogoUrl:         "https://cdn.example.com/logo.png",
		PrimaryColor:    "#2563eb",
		DefaultFromName: "Acme Security",
		FooterText:      "© 2026 Acme Cloud",
		SupportEmail:    "support@example.com",
		SupportUrl:      "https://help.example.com",
		Revision:        0,
	})
	require.NoError(t, err)
	require.True(t, saved.GetIsCustomized())
	require.Equal(t, int64(1), saved.GetRevision())
	require.Equal(t, "#2563EB", saved.GetPrimaryColor())
	require.NotEmpty(t, saved.GetUpdateTime())

	// 策略概览中的 policy_revision 应立即反映最新版本号 1（缓存已同步失效）。
	ov, err := env.svc.GetMailOverview(platCtx, "000000", pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.Equal(t, int64(1), ov.GetPolicyRevision())

	// 4. 过期 revision 更新返回 48410。
	_, err = env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "Stale Update",
		PrimaryColor: "#2563EB",
		Revision:     0,
	})
	assertBizCode(t, err, xerr.MailTemplateConflict)

	// 5. Redis 缓存命中与保存后即时失效验证（TTL <= 30s）。
	gotCached, err := env.svc.GetBrandProfile(platCtx, "000000")
	require.NoError(t, err)
	require.Equal(t, "Acme Cloud", gotCached.GetBrandName())
	ttl := env.mr.TTL(BrandCacheKey("000000"))
	require.Greater(t, ttl, time.Duration(0))
	require.LessOrEqual(t, ttl, 30*time.Second)

	// 旁路修改 DB 时未失效前仍命中缓存；正常保存后缓存立刻失效并刷新。
	require.NoError(t, env.db.WithContext(mailDBCtx(platCtx, "000000")).
		Model(&BrandProfileModel{}).
		Where("tenant_id = ? AND is_deleted = 0", "000000").
		Update("brand_name", "OutOfBand").Error)
	hitBeforeInv, err := env.svc.GetBrandProfile(platCtx, "000000")
	require.NoError(t, err)
	require.Equal(t, "Acme Cloud", hitBeforeInv.GetBrandName())

	savedV2, err := env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "Acme Cloud v2",
		PrimaryColor: "#0EA5E9",
		Revision:     1,
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), savedV2.GetRevision())
	gotAfterSave, err := env.svc.GetBrandProfile(platCtx, "000000")
	require.NoError(t, err)
	require.Equal(t, "Acme Cloud v2", gotAfterSave.GetBrandName())

	// 6. 跨租户隔离：非管理租户 100001 查询自身品牌配置仍为系统默认值。
	tenantBrand, err := env.svc.GetBrandProfile(tenantCtx, "100001")
	require.NoError(t, err)
	require.False(t, tenantBrand.GetIsCustomized())
	require.Equal(t, "Blade", tenantBrand.GetBrandName())
}

func TestTemplates_ListSaveSanitizePreviewResetAndOptimisticLock(t *testing.T) {
	env := newMailTestEnv(t)
	ctx := actorCtx("000000", 1, "admin")

	// 1. ListTemplates 默认返回全部 5 场景 × 双语 = 10 条内置模板与变量契约。
	listResp, err := env.svc.ListTemplates(ctx, "000000", "", "")
	require.NoError(t, err)
	require.Len(t, listResp.GetRecords(), 10)
	for _, rec := range listResp.GetRecords() {
		require.False(t, rec.GetIsCustomized())
		require.Zero(t, rec.GetId())
		require.Zero(t, rec.GetRevision())
		require.NotEmpty(t, rec.GetSceneName())
		require.NotEmpty(t, rec.GetVariables())
	}

	// 按场景与语言过滤；非法场景返回 48408，非法语言返回 48409。
	filtered, err := env.svc.ListTemplates(ctx, "000000", pkgmail.SceneAuthResetPasswordCode, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.Len(t, filtered.GetRecords(), 1)
	require.Equal(t, pkgmail.SceneAuthResetPasswordCode, filtered.GetRecords()[0].GetSceneCode())

	_, err = env.svc.ListTemplates(ctx, "000000", "unknown.scene", "")
	assertBizCode(t, err, xerr.MailTemplateNotFound)
	_, err = env.svc.ListTemplates(ctx, "000000", "", "ja-JP")
	assertBizCode(t, err, xerr.MailTemplateInvalid)

	// 2. 变量白名单与必选变量校验（48409）及邮件头防注入（48411）。
	_, err = env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		Format:    pkgmail.FormatHTML,
		EditMode:  pkgmail.EditModeStructured,
		Subject:   "【{{brandName}}】登录通知",
		Structured: &mailv1.MailTemplateStructured{
			Heading:  "登录验证",
			BodyNote: "缺少 code 必选变量",
		},
	})
	assertBizCode(t, err, xerr.MailTemplateInvalid)

	_, err = env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		Format:    pkgmail.FormatHTML,
		EditMode:  pkgmail.EditModeStructured,
		Subject:   "【{{brandName}}】登录验证",
		Structured: &mailv1.MailTemplateStructured{
			Heading:  "登录验证",
			BodyNote: "验证码 {{code}}，泄露未授权变量 {{password}}",
		},
	})
	assertBizCode(t, err, xerr.MailTemplateInvalid)

	_, err = env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		Format:    pkgmail.FormatHTML,
		EditMode:  pkgmail.EditModeStructured,
		Subject:   "非法主题\r\nBcc: evil@example.com",
		Structured: &mailv1.MailTemplateStructured{
			BodyNote: "{{code}}",
		},
	})
	assertBizCode(t, err, xerr.MailHeaderInjection)

	// 3. CUSTOM_HTML 落库清洗：剥离 <script> / onerror，若把必选变量藏在 <script> 中则清洗后因缺必选变量被拒绝（48409）。
	_, err = env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatHTML,
		EditMode:   pkgmail.EditModeCustomHTML,
		Subject:    "【{{brandName}}】登录验证码",
		CustomHtml: `<script>alert('{{code}}')</script><p>Hello</p>`,
	})
	assertBizCode(t, err, xerr.MailTemplateInvalid)

	savedHTML, err := env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatHTML,
		EditMode:   pkgmail.EditModeCustomHTML,
		Subject:    "【{{brandName}}】自定义登录验证码",
		CustomHtml: `<div style="color:#111"><script>alert(1)</script><p onclick="evil()">您的验证码是 <strong>{{code}}</strong>，{{expiresMinutes}} 分钟内有效。</p></div>`,
		Revision:   0,
	})
	require.NoError(t, err)
	require.True(t, savedHTML.GetIsCustomized())
	require.Equal(t, int64(1), savedHTML.GetRevision())
	require.NotContains(t, savedHTML.GetCustomHtml(), "<script")
	require.NotContains(t, savedHTML.GetCustomHtml(), "onclick")
	require.Contains(t, savedHTML.GetCustomHtml(), "{{code}}")

	// 4. 过期 revision 更新返回 48410。
	_, err = env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatTEXT,
		EditMode:   pkgmail.EditModeStructured,
		Subject:    "【{{brandName}}】纯文本验证码",
		CustomText: "验证码 {{code}}",
		Revision:   0,
	})
	assertBizCode(t, err, xerr.MailTemplateConflict)

	// 5. 切换至 TEXT 格式并验证保存成功且即使残留恶意 custom_html 也被清洗。
	savedText, err := env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatTEXT,
		EditMode:   pkgmail.EditModeStructured,
		Subject:    "【{{brandName}}】纯文本验证码",
		CustomHtml: `<script>bad()</script><p>safe</p>`,
		CustomText: "您的登录验证码为 {{code}}，有效期 {{expiresMinutes}} 分钟。",
		Revision:   1,
	})
	require.NoError(t, err)
	require.Equal(t, pkgmail.FormatTEXT, savedText.GetFormat())
	require.Equal(t, int64(2), savedText.GetRevision())
	require.NotContains(t, savedText.GetCustomHtml(), "<script")

	// 6. PreviewTemplate：结合当前品牌外观渲染草稿，校验 XSS 清洗、变量转义与草稿变量错误列表回传。
	_, err = env.svc.SaveBrandProfile(ctx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "PreviewBrand",
		PrimaryColor: "#10B981",
		Revision:     0,
	})
	require.NoError(t, err)

	prevOK, err := env.svc.PreviewTemplate(ctx, "000000", &mailv1.PreviewMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthResetPasswordCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatHTML,
		EditMode:   pkgmail.EditModeCustomHTML,
		Subject:    "【{{brandName}}】重置验证码",
		CustomHtml: `<p>Code: {{code}}</p><img src="https://cdn.example.com/a.png" onerror="alert(1)">`,
		Variables:  map[string]string{"code": `<b>654321</b>`},
	})
	require.NoError(t, err)
	require.Empty(t, prevOK.GetMissingRequiredVariables())
	require.Empty(t, prevOK.GetUnknownVariables())
	require.Equal(t, "【PreviewBrand】重置验证码", prevOK.GetSubject())
	require.NotContains(t, prevOK.GetHtmlBody(), "onerror")
	require.Contains(t, prevOK.GetHtmlBody(), "&lt;b&gt;654321&lt;/b&gt;")
	require.NotEmpty(t, prevOK.GetTextBody())

	prevMissing, err := env.svc.PreviewTemplate(ctx, "000000", &mailv1.PreviewMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthResetPasswordCode,
		Locale:    pkgmail.LocaleZHCN,
		Format:    pkgmail.FormatHTML,
		EditMode:  pkgmail.EditModeStructured,
		Subject:   "【{{brandName}}】重置 {{badVar}}",
		Structured: &mailv1.MailTemplateStructured{
			Heading: "无验证码占位",
		},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"code"}, prevMissing.GetMissingRequiredVariables())
	require.Equal(t, []string{"badVar"}, prevMissing.GetUnknownVariables())

	// 7. ResetTemplate：逻辑删除租户覆盖并失效缓存，随后允许再次自定义覆盖（验证部分唯一索引与 P1-7 Generation 写栅栏兼容）。
	// 先预热当前 revision=2 的自定义模板至 Redis。
	warmTpl, err := env.svc.loadTenantTemplateRecord(ctx, "000000", pkgmail.SceneAuthLoginCode, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.True(t, warmTpl.Found)
	require.Equal(t, int64(2), warmTpl.Revision)

	_, err = env.svc.ResetTemplate(ctx, "000000", &mailv1.ResetMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		Revision:  1, // 过期版本 -> 48410
	})
	assertBizCode(t, err, xerr.MailTemplateConflict)

	resetResp, err := env.svc.ResetTemplate(ctx, "000000", &mailv1.ResetMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		Revision:  2,
	})
	require.NoError(t, err)
	require.False(t, resetResp.GetIsCustomized())
	require.Zero(t, resetResp.GetId())
	require.Zero(t, resetResp.GetRevision())
	require.Equal(t, pkgmail.FormatHTML, resetResp.GetFormat())

	// P1-7 关键路径：Reset 后空查回源命中负缓存（Found=false），紧接着 SaveTemplate 重建（revision 归 1），
	// 不得因历史 revision=2 触发 stale_skip，再次读取必须立即可见新模板。
	resetLoaded, err := env.svc.loadTenantTemplateRecord(ctx, "000000", pkgmail.SceneAuthLoginCode, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.False(t, resetLoaded.Found)

	// 恢复默认后再次自定义应成功创建新行（revision=0 -> 1）。
	reSaved, err := env.svc.SaveTemplate(ctx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatTEXT,
		EditMode:   pkgmail.EditModeStructured,
		Subject:    "【{{brandName}}】重新自定义",
		CustomText: "新模板验证码 {{code}}",
		Revision:   0,
	})
	require.NoError(t, err)
	require.True(t, reSaved.GetIsCustomized())
	require.Equal(t, int64(1), reSaved.GetRevision())

	reloaded, err := env.svc.loadTenantTemplateRecord(ctx, "000000", pkgmail.SceneAuthLoginCode, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.True(t, reloaded.Found, "重建 revision=1 模板后缓存不得被历史版本栅栏 stale_skip")
	require.Equal(t, int64(1), reloaded.Revision)
	require.Equal(t, "【{{brandName}}】重新自定义", reloaded.Subject)

	// 8. 未自定义场景模板走 ErrNotFound 30s 负缓存，SaveTemplate 后立即失效。
	tplKey := TemplateCacheKey("100001", pkgmail.SceneAuthLoginCode, pkgmail.LocaleENUS)
	tpl1, err := env.svc.loadTenantTemplateRecord(ctx, "100001", pkgmail.SceneAuthLoginCode, pkgmail.LocaleENUS)
	require.NoError(t, err)
	require.False(t, tpl1.Found)
	require.True(t, env.mr.Exists(tplKey))
	negTTL := env.mr.TTL(tplKey)
	require.Greater(t, negTTL, time.Duration(0))
	require.LessOrEqual(t, negTTL, 30*time.Second)

	_, err = env.svc.SaveTemplate(actorCtx("100001", 2, "tenant-admin"), "100001", &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleENUS,
		Format:     pkgmail.FormatTEXT,
		EditMode:   pkgmail.EditModeStructured,
		Subject:    "Code {{code}}",
		CustomText: "Your code is {{code}}",
		Revision:   0,
	})
	require.NoError(t, err)
	tpl2, err := env.svc.loadTenantTemplateRecord(ctx, "100001", pkgmail.SceneAuthLoginCode, pkgmail.LocaleENUS)
	require.NoError(t, err)
	require.True(t, tpl2.Found)
	require.Equal(t, "Code {{code}}", tpl2.Subject)
}
