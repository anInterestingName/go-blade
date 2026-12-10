package mail

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/cache"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"gorm.io/gorm"
)

const (
	maxMailTemplateSubjectRunes = 200
	maxMailTemplateHTMLBytes    = 256 * 1024
	maxMailTemplateTextBytes    = 64 * 1024
)

type cachedTemplateRecord struct {
	Found      bool                       `json:"found"`
	ID         snowflake.ID               `json:"id"`
	SceneCode  string                     `json:"sceneCode"`
	Locale     string                     `json:"locale"`
	Format     string                     `json:"format"`
	EditMode   string                     `json:"editMode"`
	Subject    string                     `json:"subject"`
	Structured pkgmail.StructuredTemplate `json:"structured"`
	CustomHTML string                     `json:"customHtml"`
	CustomText string                     `json:"customText"`
	Revision   int64                      `json:"revision"`
	UpdateTime string                     `json:"updateTime"`
}

// ListTemplates 返回全部内置 5 场景 × 双语（zh-CN / en-US）的合并生效模板清单（含租户覆盖标识与变量契约元数据）。
func (s *Service) ListTemplates(ctx context.Context, tenantID, sceneCodeFilter, localeFilter string) (*mailv1.ListMailTemplatesResponse, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	sceneFilter := strings.TrimSpace(sceneCodeFilter)
	if sceneFilter != "" {
		if _, ok := pkgmail.LookupScene(sceneFilter); !ok {
			return nil, xerr.NewCode(xerr.MailTemplateNotFound)
		}
	}
	locFilter := strings.TrimSpace(localeFilter)
	if locFilter != "" && !pkgmail.IsSupportedLocale(locFilter) {
		return nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的模板语言，仅支持 zh-CN 或 en-US")
	}

	var rows []TemplateModel
	q := s.db.WithContext(mailDBCtx(ctx, tid)).
		Where("tenant_id = ? AND is_deleted = 0", tid)
	if sceneFilter != "" {
		q = q.Where("scene_code = ?", sceneFilter)
	}
	if locFilter != "" {
		q = q.Where("locale = ?", locFilter)
	}
	if err := q.Find(&rows).Error; err != nil {
		return nil, xerr.NewCode(xerr.MailUnavailable)
	}

	overrides := make(map[string]TemplateModel, len(rows))
	for _, row := range rows {
		overrides[row.SceneCode+"|"+row.Locale] = row
	}

	locales := []string{pkgmail.LocaleZHCN, pkgmail.LocaleENUS}
	if locFilter != "" {
		locales = []string{locFilter}
	}

	scenes := pkgmail.Scenes()
	records := make([]*mailv1.MailTemplate, 0, len(scenes)*len(locales))
	for _, scene := range scenes {
		if sceneFilter != "" && scene.Code != sceneFilter {
			continue
		}
		for _, loc := range locales {
			if row, exists := overrides[scene.Code+"|"+loc]; exists {
				records = append(records, templateModelToProto(scene, row))
				continue
			}
			defSpec, err := pkgmail.DefaultTemplate(scene.Code, loc)
			if err != nil {
				return nil, err
			}
			records = append(records, defaultTemplateToProto(scene, defSpec))
		}
	}

	return &mailv1.ListMailTemplatesResponse{Records: records}, nil
}

// SaveTemplate 校验并保存当前租户指定「场景 × 语言」的自定义模板（变量契约 48409、防头注入 48411、CUSTOM_HTML 清洗、行锁 + revision 乐观锁 48410）并立即失效缓存。
func (s *Service) SaveTemplate(ctx context.Context, tenantID string, req *mailv1.SaveMailTemplateRequest) (*mailv1.MailTemplate, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "模板保存请求不能为空")
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}
	if req.GetRevision() < 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "期望版本号不能为负数")
	}

	spec, scene, err := normalizeAndValidateTemplateInput(
		req.GetSceneCode(),
		req.GetLocale(),
		req.GetFormat(),
		req.GetEditMode(),
		req.GetSubject(),
		req.GetStructured(),
		req.GetCustomHtml(),
		req.GetCustomText(),
		true,
	)
	if err != nil {
		return nil, err
	}

	structuredBytes, err := json.Marshal(spec.Structured)
	if err != nil {
		return nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "序列化结构化模板内容失败")
	}

	userID, deptID, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	var saved TemplateModel
	err = s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var rows []TemplateModel
		if err := withForUpdate(tx.Model(&TemplateModel{})).
			Where("tenant_id = ? AND scene_code = ? AND locale = ? AND is_deleted = 0", tid, spec.SceneCode, spec.Locale).
			Limit(2).
			Find(&rows).Error; err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}

		if len(rows) == 0 {
			if req.GetRevision() != 0 {
				return xerr.NewCode(xerr.MailTemplateConflict)
			}
			row := TemplateModel{
				ID:                snowflake.NextID(),
				SceneCode:         spec.SceneCode,
				Locale:            spec.Locale,
				Format:            spec.Format,
				EditMode:          spec.EditMode,
				Subject:           spec.Subject,
				StructuredPayload: string(structuredBytes),
				CustomHTML:        spec.CustomHTML,
				CustomText:        spec.CustomText,
				Revision:          1,
				TenantID:          tid,
				CreateUser:        userID,
				CreateDept:        deptID,
				CreateTime:        now,
				UpdateUser:        userID,
				UpdateTime:        now,
				Status:            1,
				IsDeleted:         0,
			}
			if err := tx.Create(&row).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.NewCode(xerr.MailTemplateConflict)
				}
				return xerr.NewCode(xerr.MailUnavailable)
			}
			saved = row
			return nil
		}

		existing := rows[0]
		if existing.Revision != req.GetRevision() {
			return xerr.NewCode(xerr.MailTemplateConflict)
		}

		nextRev := existing.Revision + 1
		res := tx.Model(&TemplateModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", existing.ID, tid, existing.Revision).
			Updates(map[string]any{
				"format":             spec.Format,
				"edit_mode":          spec.EditMode,
				"subject":            spec.Subject,
				"structured_payload": string(structuredBytes),
				"custom_html":        spec.CustomHTML,
				"custom_text":        spec.CustomText,
				"revision":           nextRev,
				"update_user":        userID,
				"update_time":        now,
			})
		if res.Error != nil {
			if isUniqueConstraintErr(res.Error) {
				return xerr.NewCode(xerr.MailTemplateConflict)
			}
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailTemplateConflict)
		}

		existing.Format = spec.Format
		existing.EditMode = spec.EditMode
		existing.Subject = spec.Subject
		existing.StructuredPayload = string(structuredBytes)
		existing.CustomHTML = spec.CustomHTML
		existing.CustomText = spec.CustomText
		existing.Revision = nextRev
		existing.UpdateUser = userID
		existing.UpdateTime = now
		saved = existing
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.invalidateTemplateCache(ctx, tid, spec.SceneCode, spec.Locale, saved.Revision)
	return templateModelToProto(scene, saved), nil
}

// PreviewTemplate 结合当前租户品牌外观与示例/指定变量实时渲染并清洗未保存的邮件模板草稿。
// 若草稿仅存在必选变量缺失或未授权变量，返回结构化 missing_required_variables / unknown_variables 供前端实时高亮提示。
func (s *Service) PreviewTemplate(ctx context.Context, tenantID string, req *mailv1.PreviewMailTemplateRequest) (*mailv1.PreviewMailTemplateResponse, error) {
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "模板预览请求不能为空")
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}

	spec, scene, err := normalizeBaseTemplateInput(
		req.GetSceneCode(),
		req.GetLocale(),
		req.GetFormat(),
		req.GetEditMode(),
		req.GetSubject(),
		req.GetStructured(),
		req.GetCustomHtml(),
		req.GetCustomText(),
	)
	if err != nil {
		return nil, err
	}

	missing, unknown, valErr := pkgmail.ValidateTemplate(spec)
	if valErr != nil {
		if len(missing) > 0 || len(unknown) > 0 {
			return &mailv1.PreviewMailTemplateResponse{
				Format:                   spec.Format,
				MissingRequiredVariables: missing,
				UnknownVariables:         unknown,
			}, nil
		}
		return nil, valErr
	}

	brand := s.loadEffectiveBrandProfile(ctx, tid)
	vars := pkgmail.SampleVariables(scene.Code, spec.Locale, brand)
	allowed := make(map[string]bool, len(scene.Variables))
	for _, v := range scene.Variables {
		allowed[v.Name] = true
	}
	for k, v := range req.GetVariables() {
		if !allowed[k] {
			continue
		}
		if err := pkgmail.ValidateHeaderValue(k, v); err != nil {
			return nil, err
		}
		if strings.TrimSpace(v) != "" {
			vars[k] = v
		}
	}

	rendered, err := pkgmail.RenderTemplate(spec, brand, vars)
	if err != nil {
		return nil, err
	}
	return &mailv1.PreviewMailTemplateResponse{
		Subject:  rendered.Subject,
		HtmlBody: rendered.HTMLBody,
		TextBody: rendered.TextBody,
		Format:   rendered.Format,
	}, nil
}

// ResetTemplate 逻辑删除当前租户对指定「场景 × 语言」的自定义覆盖行，立即失效缓存并回退返回系统内置默认模板。
func (s *Service) ResetTemplate(ctx context.Context, tenantID string, req *mailv1.ResetMailTemplateRequest) (*mailv1.MailTemplate, error) {
	if err := s.requireDB(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "恢复默认模板请求不能为空")
	}
	tid := strings.TrimSpace(tenantID)
	if !tenant.IsValidTenantID(tid) {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}
	if req.GetRevision() < 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "期望版本号不能为负数")
	}

	sceneCode := strings.TrimSpace(req.GetSceneCode())
	scene, ok := pkgmail.LookupScene(sceneCode)
	if !ok {
		return nil, xerr.NewCode(xerr.MailTemplateNotFound)
	}
	locale := strings.TrimSpace(req.GetLocale())
	if !pkgmail.IsSupportedLocale(locale) {
		return nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的模板语言，仅支持 zh-CN 或 en-US")
	}

	userID, _, _ := extractActor(ctx)
	now := s.now()
	writeCtx := mailDBCtx(ctx, tid)

	var committedRev int64
	err := s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var existing TemplateModel
		err := withForUpdate(tx.Model(&TemplateModel{})).
			Where("tenant_id = ? AND scene_code = ? AND locale = ? AND is_deleted = 0", tid, sceneCode, locale).
			Take(&existing).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if req.GetRevision() > 0 {
				return xerr.NewCode(xerr.MailTemplateConflict)
			}
			return nil
		}
		if err != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if req.GetRevision() > 0 && existing.Revision != req.GetRevision() {
			return xerr.NewCode(xerr.MailTemplateConflict)
		}

		nextRev := existing.Revision + 1
		res := tx.Model(&TemplateModel{}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0 AND revision = ?", existing.ID, tid, existing.Revision).
			Updates(map[string]any{
				"is_deleted":  int16(1),
				"revision":    nextRev,
				"update_user": userID,
				"update_time": now,
			})
		if res.Error != nil {
			return xerr.NewCode(xerr.MailUnavailable)
		}
		if res.RowsAffected != 1 {
			return xerr.NewCode(xerr.MailTemplateConflict)
		}
		committedRev = nextRev
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.invalidateTemplateCache(ctx, tid, sceneCode, locale, committedRev)
	defSpec, err := pkgmail.DefaultTemplate(sceneCode, locale)
	if err != nil {
		return nil, err
	}
	return defaultTemplateToProto(scene, defSpec), nil
}

func normalizeBaseTemplateInput(
	rawSceneCode, rawLocale, rawFormat, rawEditMode, rawSubject string,
	rawStructured *mailv1.MailTemplateStructured,
	rawCustomHTML, rawCustomText string,
) (pkgmail.TemplateSpec, pkgmail.SceneSpec, error) {
	sceneCode := strings.TrimSpace(rawSceneCode)
	scene, ok := pkgmail.LookupScene(sceneCode)
	if !ok {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, xerr.NewCode(xerr.MailTemplateNotFound)
	}
	locale := strings.TrimSpace(rawLocale)
	if !pkgmail.IsSupportedLocale(locale) {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的模板语言，仅支持 zh-CN 或 en-US")
	}
	format := strings.TrimSpace(rawFormat)
	if format != pkgmail.FormatHTML && format != pkgmail.FormatTEXT {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的邮件发送格式，仅支持 HTML 或 TEXT")
	}
	editMode := strings.TrimSpace(rawEditMode)
	if editMode != pkgmail.EditModeStructured && editMode != pkgmail.EditModeCustomHTML {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的模板编辑模式，仅支持 STRUCTURED 或 CUSTOM_HTML")
	}
	if err := pkgmail.ValidateHeaderValue("subject", rawSubject); err != nil {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, err
	}
	subject := strings.TrimSpace(rawSubject)
	if subject == "" || utf8.RuneCountInString(subject) > maxMailTemplateSubjectRunes {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, xerr.NewCodeError(xerr.MailTemplateInvalid, "邮件主题模板不能为空且不超过 200 字符")
	}
	if len(rawCustomHTML) > maxMailTemplateHTMLBytes {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, xerr.NewCodeError(xerr.MailTemplateInvalid, "自定义 HTML 模板体积超过上限")
	}
	if len(rawCustomText) > maxMailTemplateTextBytes {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, xerr.NewCodeError(xerr.MailTemplateInvalid, "纯文本模板体积超过上限")
	}

	spec := pkgmail.TemplateSpec{
		SceneCode:  sceneCode,
		Locale:     locale,
		Format:     format,
		EditMode:   editMode,
		Subject:    subject,
		Structured: protoToStructured(rawStructured),
		CustomHTML: rawCustomHTML,
		CustomText: rawCustomText,
	}
	return spec, scene, nil
}

func normalizeAndValidateTemplateInput(
	rawSceneCode, rawLocale, rawFormat, rawEditMode, rawSubject string,
	rawStructured *mailv1.MailTemplateStructured,
	rawCustomHTML, rawCustomText string,
	sanitizeCustomHTML bool,
) (pkgmail.TemplateSpec, pkgmail.SceneSpec, error) {
	spec, scene, err := normalizeBaseTemplateInput(
		rawSceneCode, rawLocale, rawFormat, rawEditMode, rawSubject, rawStructured, rawCustomHTML, rawCustomText,
	)
	if err != nil {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, err
	}
	if _, _, err := pkgmail.ValidateTemplate(spec); err != nil {
		return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, err
	}
	if sanitizeCustomHTML && strings.TrimSpace(spec.CustomHTML) != "" {
		// 落库前始终按白名单清洗自定义 HTML（无论当前 format/edit_mode 组合），彻底阻断未清洗脚本落库，随后再次校对变量契约。
		spec.CustomHTML = pkgmail.SanitizeHTML(spec.CustomHTML)
		if _, _, err := pkgmail.ValidateTemplate(spec); err != nil {
			return pkgmail.TemplateSpec{}, pkgmail.SceneSpec{}, err
		}
	}
	return spec, scene, nil
}

func (s *Service) loadTenantTemplateRecord(ctx context.Context, tenantID, sceneCode, locale string) (cachedTemplateRecord, error) {
	normLocale := pkgmail.NormalizeLocale(locale)
	notFoundRecord := cachedTemplateRecord{
		Found:     false,
		SceneCode: sceneCode,
		Locale:    normLocale,
	}
	load := func(loadCtx context.Context) (cache.RevisionedValue[cachedTemplateRecord], error) {
		var row TemplateModel
		err := s.db.WithContext(loadCtx).
			Where("tenant_id = ? AND scene_code = ? AND locale = ? AND is_deleted = 0", tenantID, sceneCode, normLocale).
			Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return cache.RevisionedValue[cachedTemplateRecord]{}, cache.ErrNotFound
		}
		if err != nil {
			return cache.RevisionedValue[cachedTemplateRecord]{}, xerr.NewCode(xerr.MailUnavailable)
		}
		var st pkgmail.StructuredTemplate
		if strings.TrimSpace(row.StructuredPayload) != "" {
			_ = json.Unmarshal([]byte(row.StructuredPayload), &st)
		}
		rec := cachedTemplateRecord{
			Found:      true,
			ID:         row.ID,
			SceneCode:  row.SceneCode,
			Locale:     row.Locale,
			Format:     row.Format,
			EditMode:   row.EditMode,
			Subject:    row.Subject,
			Structured: st,
			CustomHTML: row.CustomHTML,
			CustomText: row.CustomText,
			Revision:   row.Revision,
			UpdateTime: formatRFC3339(row.UpdateTime),
		}
		return cache.RevisionedValue[cachedTemplateRecord]{Value: rec, Version: rec.Revision}, nil
	}

	if s.templateCache == nil || s.redis == nil {
		rv, err := load(mailDBCtx(ctx, tenantID))
		if errors.Is(err, cache.ErrNotFound) {
			return notFoundRecord, nil
		}
		return rv.Value, err
	}
	rec, err := s.templateCache.GetOrLoadWithRevision(mailDBCtx(ctx, tenantID), TemplateCacheKey(tenantID, sceneCode, normLocale), s.cacheTTL, func(loadCtx context.Context) (cache.RevisionedValue[cachedTemplateRecord], error) {
		return load(mailDBCtx(loadCtx, tenantID))
	})
	if errors.Is(err, cache.ErrNotFound) {
		return notFoundRecord, nil
	}
	return rec, err
}

// loadEffectiveTemplateForSend 按「本租户自定义覆盖 -> (继承平台模式下的 000000 覆盖) -> 系统内置默认模板」解析发信模板。
func (s *Service) loadEffectiveTemplateForSend(ctx context.Context, tenantID, effectiveSource, sceneCode, locale string) (pkgmail.TemplateSpec, error) {
	normLocale := pkgmail.NormalizeLocale(locale)
	defTpl, err := pkgmail.DefaultTemplate(sceneCode, normLocale)
	if err != nil {
		return pkgmail.TemplateSpec{}, err
	}
	if s == nil || s.db == nil {
		return defTpl, nil
	}

	rec, err := s.loadTenantTemplateRecord(ctx, tenantID, sceneCode, normLocale)
	if err != nil {
		return pkgmail.TemplateSpec{}, err
	}
	if rec.Found {
		return cachedTemplateToSpec(rec), nil
	}
	if effectiveSource == pkgmail.SourceInheritPlatform && tenantID != tenant.DefaultTenantID {
		platRec, platErr := s.loadTenantTemplateRecord(ctx, tenant.DefaultTenantID, sceneCode, normLocale)
		if platErr != nil {
			return pkgmail.TemplateSpec{}, platErr
		}
		if platRec.Found {
			return cachedTemplateToSpec(platRec), nil
		}
	}
	return defTpl, nil
}

func cachedTemplateToSpec(rec cachedTemplateRecord) pkgmail.TemplateSpec {
	return pkgmail.TemplateSpec{
		SceneCode:  rec.SceneCode,
		Locale:     rec.Locale,
		Format:     rec.Format,
		EditMode:   rec.EditMode,
		Subject:    rec.Subject,
		Structured: rec.Structured,
		CustomHTML: rec.CustomHTML,
		CustomText: rec.CustomText,
	}
}

func protoToStructured(in *mailv1.MailTemplateStructured) pkgmail.StructuredTemplate {
	if in == nil {
		return pkgmail.StructuredTemplate{}
	}
	return pkgmail.StructuredTemplate{
		Heading:        strings.TrimSpace(in.GetHeading()),
		Intro:          strings.TrimSpace(in.GetIntro()),
		HighlightLabel: strings.TrimSpace(in.GetHighlightLabel()),
		BodyNote:       strings.TrimSpace(in.GetBodyNote()),
		SecurityNotice: strings.TrimSpace(in.GetSecurityNotice()),
	}
}

func structuredToProto(st pkgmail.StructuredTemplate) *mailv1.MailTemplateStructured {
	return &mailv1.MailTemplateStructured{
		Heading:        st.Heading,
		Intro:          st.Intro,
		HighlightLabel: st.HighlightLabel,
		BodyNote:       st.BodyNote,
		SecurityNotice: st.SecurityNotice,
	}
}

func sceneDisplayName(scene pkgmail.SceneSpec, locale string) string {
	if pkgmail.NormalizeLocale(locale) == pkgmail.LocaleENUS {
		return scene.NameEN
	}
	return scene.NameZH
}

func sceneVariablesToProto(scene pkgmail.SceneSpec, locale string) []*mailv1.MailTemplateVariable {
	en := pkgmail.NormalizeLocale(locale) == pkgmail.LocaleENUS
	vars := make([]*mailv1.MailTemplateVariable, 0, len(scene.Variables))
	for _, v := range scene.Variables {
		label := v.LabelZH
		example := v.ExampleZH
		if en {
			label = v.LabelEN
			example = v.ExampleEN
		}
		vars = append(vars, &mailv1.MailTemplateVariable{
			Name:     v.Name,
			Label:    label,
			Required: v.Required,
			Example:  example,
		})
	}
	return vars
}

func defaultTemplateToProto(scene pkgmail.SceneSpec, spec pkgmail.TemplateSpec) *mailv1.MailTemplate {
	return &mailv1.MailTemplate{
		Id:           0,
		SceneCode:    spec.SceneCode,
		SceneName:    sceneDisplayName(scene, spec.Locale),
		Locale:       spec.Locale,
		Format:       spec.Format,
		EditMode:     spec.EditMode,
		Subject:      spec.Subject,
		Structured:   structuredToProto(spec.Structured),
		CustomHtml:   spec.CustomHTML,
		CustomText:   spec.CustomText,
		IsCustomized: false,
		Revision:     0,
		UpdateTime:   "",
		Variables:    sceneVariablesToProto(scene, spec.Locale),
	}
}

func templateModelToProto(scene pkgmail.SceneSpec, row TemplateModel) *mailv1.MailTemplate {
	var st pkgmail.StructuredTemplate
	if strings.TrimSpace(row.StructuredPayload) != "" {
		_ = json.Unmarshal([]byte(row.StructuredPayload), &st)
	}
	return &mailv1.MailTemplate{
		Id:           row.ID.Int64(),
		SceneCode:    row.SceneCode,
		SceneName:    sceneDisplayName(scene, row.Locale),
		Locale:       row.Locale,
		Format:       row.Format,
		EditMode:     row.EditMode,
		Subject:      row.Subject,
		Structured:   structuredToProto(st),
		CustomHtml:   row.CustomHTML,
		CustomText:   row.CustomText,
		IsCustomized: true,
		Revision:     row.Revision,
		UpdateTime:   formatRFC3339(row.UpdateTime),
		Variables:    sceneVariablesToProto(scene, row.Locale),
	}
}
