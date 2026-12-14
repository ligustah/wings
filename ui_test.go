package wings

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// THE POINT: the UI that ships is the one in the sources. Run "go generate ."
// after changing anything under ui/.
func TestTheEmbeddedUIIsBuiltFromItsSources(t *testing.T) {
	files := []string{"index.html", "package-lock.json", "vite.config.ts"}
	root := os.DirFS("ui")
	err := fs.WalkDir(root, "src", func(name string, d fs.DirEntry, err error) error {
		if err == nil && slices.Contains([]string{".ts", ".tsx", ".css"}, filepath.Ext(name)) {
			files = append(files, name)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(files)
	hash := sha256.New()
	for _, name := range files {
		b, err := fs.ReadFile(root, name)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(hash, "%s\n%s", name, b)
	}
	built, err := fs.ReadFile(uiFS(), "source.sha256")
	if err != nil {
		t.Fatal(err)
	}
	if want := hex.EncodeToString(hash.Sum(nil)); string(built) != want {
		t.Fatalf("ui/dist was built from other sources (%s, now %s): run go generate .", built, want)
	}
}
