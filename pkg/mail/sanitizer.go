package mail

import (
	"bytes"
	"net/url"
	"regexp"
	"strings"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

var allowedHTMLTags = map[string]bool{
	"table":  true,
	"tr":     true,
	"td":     true,
	"th":     true,
	"tbody":  true,
	"thead":  true,
	"p":      true,
	"div":    true,
	"span":   true,
	"strong": true,
	"b":      true,
	"em":     true,
	"a":      true,
	"img":    true,
	"br":     true,
	"hr":     true,
	"h1":     true,
	"h2":     true,
	"h3":     true,
	"h4":     true,
	"ul":     true,
	"ol":     true,
	"li":     true,
}

var voidHTMLTags = map[string]bool{
	"br":  true,
	"hr":  true,
	"img": true,
}

// dropSubtreeTags 中的标签及其全部子节点与文本会被彻底剥离，防止脚本、样式或 SVG/MathML 变异 XSS。
var dropSubtreeTags = map[string]bool{
	"script":   true,
	"style":    true,
	"iframe":   true,
	"object":   true,
	"embed":    true,
	"applet":   true,
	"svg":      true,
	"math":     true,
	"noscript": true,
	"template": true,
	"textarea": true,
	"title":    true,
	"head":     true,
	"form":     true,
	"input":    true,
	"button":   true,
	"select":   true,
	"option":   true,
	"meta":     true,
	"link":     true,
	"base":     true,
}

var allowedStyleProps = map[string]bool{
	"color":            true,
	"background":       true,
	"background-color": true,
	"font-family":      true,
	"font-size":        true,
	"font-weight":      true,
	"font-style":       true,
	"line-height":      true,
	"letter-spacing":   true,
	"text-align":       true,
	"text-decoration":  true,
	"padding":          true,
	"padding-top":      true,
	"padding-right":    true,
	"padding-bottom":   true,
	"padding-left":     true,
	"margin":           true,
	"margin-top":       true,
	"margin-right":     true,
	"margin-bottom":    true,
	"margin-left":      true,
	"border":           true,
	"border-top":       true,
	"border-right":     true,
	"border-bottom":    true,
	"border-left":      true,
	"border-collapse":  true,
	"border-radius":    true,
	"width":            true,
	"max-width":        true,
	"min-width":        true,
	"height":           true,
	"display":          true,
	"vertical-align":   true,
	"word-break":       true,
	"white-space":      true,
}

var (
	dimensionAttrPattern = regexp.MustCompile(`^[0-9]{1,4}(px|%)?$`)
	integerAttrPattern   = regexp.MustCompile(`^[0-9]{1,4}$`)
	shortHexPattern      = regexp.MustCompile(`^#([0-9A-Fa-f]{3}|[0-9A-Fa-f]{6})$`)
	blankLinesPattern    = regexp.MustCompile(`\n{3,}`)
)

// SanitizeHTML 使用 HTML5 解析器对自定义 HTML 源码执行严格白名单标签、属性、URL 协议与内联样式清洗。
func SanitizeHTML(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	bodyCtx := &html.Node{
		Type:     html.ElementNode,
		DataAtom: atom.Body,
		Data:     "body",
	}
	nodes, err := html.ParseFragment(strings.NewReader(raw), bodyCtx)
	if err != nil {
		return html.EscapeString(raw)
	}
	var out bytes.Buffer
	for _, n := range nodes {
		writeSanitizedNode(&out, n)
	}
	return strings.TrimSpace(out.String())
}

func writeSanitizedNode(out *bytes.Buffer, n *html.Node) {
	if n == nil {
		return
	}
	switch n.Type {
	case html.TextNode:
		out.WriteString(html.EscapeString(n.Data))
	case html.ElementNode:
		tag := strings.ToLower(strings.TrimSpace(n.Data))
		if dropSubtreeTags[tag] {
			return
		}
		if !allowedHTMLTags[tag] {
			for c := n.FirstChild; c != nil; c = c.NextSibling {
				writeSanitizedNode(out, c)
			}
			return
		}

		attrs := sanitizeAttributes(tag, n.Attr)
		out.WriteByte('<')
		out.WriteString(tag)
		for _, a := range attrs {
			out.WriteByte(' ')
			out.WriteString(a.Key)
			out.WriteString(`="`)
			out.WriteString(html.EscapeString(a.Val))
			out.WriteByte('"')
		}
		out.WriteByte('>')
		if voidHTMLTags[tag] {
			return
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			writeSanitizedNode(out, c)
		}
		out.WriteString("</")
		out.WriteString(tag)
		out.WriteByte('>')
	case html.DocumentNode:
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			writeSanitizedNode(out, c)
		}
	default:
		// 丢弃 CommentNode / DoctypeNode 等节点。
	}
}

func sanitizeAttributes(tag string, rawAttrs []html.Attribute) []html.Attribute {
	var out []html.Attribute
	seen := make(map[string]bool, len(rawAttrs))
	hasHTTPSHref := false

	for _, a := range rawAttrs {
		if a.Namespace != "" {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(a.Key))
		if key == "" || strings.HasPrefix(key, "on") || seen[key] {
			continue
		}
		val := strings.TrimSpace(a.Val)
		switch tag {
		case "a":
			switch key {
			case "href":
				safeHref, isHTTPS, ok := sanitizeLinkHref(val)
				if ok {
					out = append(out, html.Attribute{Key: "href", Val: safeHref})
					seen["href"] = true
					hasHTTPSHref = isHTTPS
				}
			case "title":
				if val != "" {
					out = append(out, html.Attribute{Key: "title", Val: val})
					seen["title"] = true
				}
			case "style":
				if safe := sanitizeInlineStyle(val); safe != "" {
					out = append(out, html.Attribute{Key: "style", Val: safe})
					seen["style"] = true
				}
			}
		case "img":
			switch key {
			case "src":
				if safeSrc, ok := sanitizeHTTPSMediaURL(val); ok {
					out = append(out, html.Attribute{Key: "src", Val: safeSrc})
					seen["src"] = true
				}
			case "alt":
				out = append(out, html.Attribute{Key: "alt", Val: val})
				seen["alt"] = true
			case "width", "height":
				if dimensionAttrPattern.MatchString(val) {
					out = append(out, html.Attribute{Key: key, Val: val})
					seen[key] = true
				}
			case "style":
				if safe := sanitizeInlineStyle(val); safe != "" {
					out = append(out, html.Attribute{Key: "style", Val: safe})
					seen["style"] = true
				}
			}
		case "table", "tr", "td", "th", "tbody", "thead":
			switch key {
			case "style":
				if safe := sanitizeInlineStyle(val); safe != "" {
					out = append(out, html.Attribute{Key: "style", Val: safe})
					seen["style"] = true
				}
			case "align":
				lower := strings.ToLower(val)
				if lower == "left" || lower == "center" || lower == "right" {
					out = append(out, html.Attribute{Key: "align", Val: lower})
					seen["align"] = true
				}
			case "valign":
				lower := strings.ToLower(val)
				if lower == "top" || lower == "middle" || lower == "bottom" {
					out = append(out, html.Attribute{Key: "valign", Val: lower})
					seen["valign"] = true
				}
			case "width", "height":
				if dimensionAttrPattern.MatchString(val) {
					out = append(out, html.Attribute{Key: key, Val: val})
					seen[key] = true
				}
			case "cellpadding", "cellspacing", "border", "colspan", "rowspan":
				if integerAttrPattern.MatchString(val) {
					out = append(out, html.Attribute{Key: key, Val: val})
					seen[key] = true
				}
			case "bgcolor":
				if shortHexPattern.MatchString(val) {
					out = append(out, html.Attribute{Key: "bgcolor", Val: val})
					seen["bgcolor"] = true
				}
			}
		default:
			if key == "style" {
				if safe := sanitizeInlineStyle(val); safe != "" {
					out = append(out, html.Attribute{Key: "style", Val: safe})
					seen["style"] = true
				}
			}
		}
	}

	if tag == "a" && hasHTTPSHref {
		out = append(out,
			html.Attribute{Key: "target", Val: "_blank"},
			html.Attribute{Key: "rel", Val: "noopener noreferrer"},
		)
	}
	return out
}

func containsControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func sanitizeLinkHref(raw string) (safe string, isHTTPS bool, ok bool) {
	if raw == "" || containsControlChar(raw) {
		return "", false, false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", false, false
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
		if strings.TrimSpace(u.Host) == "" {
			return "", false, false
		}
		return u.String(), true, true
	case "mailto":
		addr := strings.TrimSpace(u.Opaque)
		if addr == "" || !strings.Contains(addr, "@") {
			return "", false, false
		}
		return "mailto:" + addr, false, true
	default:
		return "", false, false
	}
}

func sanitizeHTTPSMediaURL(raw string) (string, bool) {
	if raw == "" || containsControlChar(raw) {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || strings.TrimSpace(u.Host) == "" {
		return "", false
	}
	return u.String(), true
}

func sanitizeInlineStyle(raw string) string {
	if raw == "" || containsControlChar(raw) {
		return ""
	}
	lowerAll := strings.ToLower(raw)
	for _, forbidden := range []string{"url(", "expression(", "javascript:", "vbscript:", "@import", "behavior", "-moz-binding", "/*", "*/", `\`} {
		if strings.Contains(lowerAll, forbidden) {
			return ""
		}
	}
	parts := strings.Split(raw, ";")
	var kept []string
	for _, decl := range parts {
		decl = strings.TrimSpace(decl)
		if decl == "" {
			continue
		}
		idx := strings.IndexByte(decl, ':')
		if idx <= 0 {
			continue
		}
		prop := strings.ToLower(strings.TrimSpace(decl[:idx]))
		val := strings.TrimSpace(decl[idx+1:])
		if !allowedStyleProps[prop] || val == "" || strings.ContainsAny(val, `"<>`) {
			continue
		}
		kept = append(kept, prop+": "+val)
	}
	return strings.Join(kept, "; ")
}

// HTMLToPlainText 将受控 HTML 转换为可读的纯文本降级正文，供 multipart/alternative 的 text/plain 部分使用。
func HTMLToPlainText(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	bodyCtx := &html.Node{
		Type:     html.ElementNode,
		DataAtom: atom.Body,
		Data:     "body",
	}
	nodes, err := html.ParseFragment(strings.NewReader(raw), bodyCtx)
	if err != nil {
		return strings.TrimSpace(raw)
	}
	var out strings.Builder
	for _, n := range nodes {
		writePlainTextNode(&out, n)
	}
	lines := strings.Split(out.String(), "\n")
	cleaned := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.Join(strings.Fields(line), " ")
		cleaned = append(cleaned, trimmed)
	}
	joined := strings.Join(cleaned, "\n")
	joined = blankLinesPattern.ReplaceAllString(joined, "\n\n")
	return strings.TrimSpace(joined)
}

func writePlainTextNode(out *strings.Builder, n *html.Node) {
	if n == nil {
		return
	}
	switch n.Type {
	case html.TextNode:
		out.WriteString(n.Data)
	case html.ElementNode:
		tag := strings.ToLower(n.Data)
		if dropSubtreeTags[tag] {
			return
		}
		switch tag {
		case "br":
			out.WriteByte('\n')
			return
		case "hr":
			out.WriteString("\n---\n")
			return
		case "li":
			out.WriteString("\n- ")
		case "p", "div", "tr", "h1", "h2", "h3", "h4":
			if out.Len() > 0 {
				out.WriteByte('\n')
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			writePlainTextNode(out, c)
		}
		switch tag {
		case "a":
			for _, a := range n.Attr {
				if strings.EqualFold(a.Key, "href") {
					if safeHref, _, ok := sanitizeLinkHref(strings.TrimSpace(a.Val)); ok {
						out.WriteString(" (")
						out.WriteString(safeHref)
						out.WriteByte(')')
					}
					break
				}
			}
		case "p", "div", "tr", "h1", "h2", "h3", "h4":
			out.WriteByte('\n')
		}
	case html.DocumentNode:
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			writePlainTextNode(out, c)
		}
	}
}
