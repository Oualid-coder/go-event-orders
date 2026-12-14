// Package migrations embeds the SQL migrations of each service. Every
// service owns its database and applies only its own directory.
package migrations

import (
	"embed"
	"io/fs"
)

//go:embed order/*.sql payment/*.sql activation/*.sql
var files embed.FS

// Order returns the migrations of the order service.
func Order() fs.FS { return sub("order") }

// Payment returns the migrations of the payment service.
func Payment() fs.FS { return sub("payment") }

// Activation returns the migrations of the activation service.
func Activation() fs.FS { return sub("activation") }

func sub(dir string) fs.FS {
	fsys, err := fs.Sub(files, dir)
	if err != nil {
		panic(err) // unreachable: dir is a compile-time constant embedded above
	}
	return fsys
}
