package api

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static/index.html
var staticFS embed.FS

// UIHandler 返回内置控制台：单文件 HTML，无任何外部依赖（CDN / 字体 / 图片都不需要），
// 因此离线环境和沙箱 iframe 预览里也能完整渲染。
func UIHandler() http.Handler {
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		return http.NotFoundHandler()
	}
	return http.FileServer(http.FS(sub))
}
