// Command control provisions the MySQL directory without adding public
// administrator routes. Credentials and pairing codes are never CLI arguments.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"personal-agent/platform/internal/access"
)

func run() error {
	dsn := flag.String("mysql-file", "", "private MySQL DSN file")
	account := flag.String("account", "", "account")
	device := flag.String("device", "", "device")
	computer := flag.String("instance", "", "enrolled computer certificate identity")
	out := flag.String("out", "", "new private file for the single-use pairing code")
	flag.Parse()
	if flag.NArg() != 1 || *dsn == "" {
		return errors.New("expected init, enroll or issue with -mysql-file")
	}
	bytes, err := os.ReadFile(*dsn)
	if err != nil {
		return errors.New("private DSN file required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, err := access.Connect(ctx, strings.TrimSpace(string(bytes)))
	if err != nil {
		return err
	}
	defer dir.Close()
	switch flag.Arg(0) {
	case "init":
		return dir.Init(ctx)
	case "enroll":
		return dir.Enroll(ctx, *account, *device)
	case "issue":
		if *out == "" || !access.Name(*account) || !access.Instance(*computer) {
			return errors.New("invalid pairing arguments")
		}
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return errors.New("use a new file in a private directory")
		}
		defer f.Close()
		code, err := dir.Issue(ctx, *account, *computer, 5*time.Minute)
		if err != nil {
			return err
		}
		if _, err = f.WriteString(code); err != nil {
			return errors.New("private file write failed")
		}
		return f.Sync()
	default:
		return errors.New("unknown action")
	}
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
