package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/luminyra/fleet/internal/identity"
)

// Secrets are read from a pipe or redirected file, never from arguments.
func enroll(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("fleet enroll", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	data := fs.String("data", "", "existing private Fleet data directory on the execution host")
	agent := fs.String("agent", "", "Fleet agent ID")
	owner := fs.String("owner", "", "Ward user UUID for a new machine")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *agent == "" || *data == "" {
		return errors.New("usage: fleet enroll -data DIR -agent ID [-owner USER_UUID]; pipe a Ward enrollment code or, with -owner, an app secret key to stdin")
	}
	raw, err := io.ReadAll(io.LimitReader(in, 4097))
	defer clear(raw)
	if err != nil || len(raw) > 4096 {
		return errors.New("cannot read Ward credential from stdin")
	}
	id, err := identity.EnrollBerth(ctx, *data, *agent, *owner, strings.TrimSpace(string(raw)))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, id)
	return err
}
