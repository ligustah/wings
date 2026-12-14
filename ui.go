package wings

import (
	"embed"
	"io/fs"
	"net/http"
)

// The web UI is a React app in ui/, built into ui/dist and committed, so that
// building wings needs no Node.
//
//go:generate npm --prefix ui ci
//go:generate npm --prefix ui run build

//go:embed ui/dist
var uiFiles embed.FS

// uiFS is the embedded web UI, rooted so "/" serves index.html.
func uiFS() fs.FS {
	sub, err := fs.Sub(uiFiles, "ui/dist")
	if err != nil {
		panic(err) // the embed directive guarantees ui/dist exists
	}
	return sub
}

func uiStatic() http.Handler {
	files := http.FileServer(http.FS(uiFS()))
	built, err := fs.ReadFile(uiFS(), "source.sha256")
	if err != nil {
		panic(err) // the build writes it beside the rest
	}
	etag := `"` + string(built) + `"`
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The files keep their names from one version to the next.
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("ETag", etag)
		files.ServeHTTP(w, r)
	})
}
