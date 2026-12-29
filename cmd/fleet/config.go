package main

import (
	"errors"
	"flag"

	"github.com/luminyra/conf"
	"github.com/luminyra/sl"
)

// Keep secrets off the command line. conf also accepts mounted secrets via
// the corresponding FLEET_*_FILE variables.
type config struct {
	Worker    string `flag:"worker" usage:"outbound Fleet Crew URL including /crew (worker mode)"`
	Runtime   string `flag:"runtime" default:"process" usage:"ordinary agents: process or shared"`
	MaxRuns   int    `flag:"max-runs" default:"32" usage:"concurrent shared Keel runs"`
	Capacity  int    `flag:"capacity" default:"4" usage:"worker concurrency"`
	Templates string `flag:"templates" usage:"allowed Atoll templates, comma-separated"`
	Listen    string `flag:"listen" default:"127.0.0.1:8742" usage:"loopback listen address"`
	Root      string `flag:"root" usage:"absolute trusted workspace root"`
	Data      string `flag:"data" usage:"private state directory outside root"`
	Keel      string `flag:"keel" default:"keel" usage:"path to keel binary"`
	Models    string `flag:"models" usage:"comma-separated allowed Keel model references"`

	Log         sl.Config `env:"LOG"`
	Token       string    `env:"TOKEN" secret:"true"`
	JobGrants   string    `env:"JOB_GRANTS" secret:"true"`
	WardAuthz   bool      `env:"WARD_AUTHZ"`
	WardIssuer  string    `env:"WARD_ISSUER"`
	WardApp     string    `env:"WARD_APP"`
	TugSnapshot string    `env:"TUG_SNAPSHOT"`
	WorkerToken string    `env:"WORKER_TOKEN" secret:"true"`
	Workers     string    `env:"WORKERS" secret:"true"`
	DatabaseURL string    `env:"DATABASE_URL" secret:"true"`
}

func loadConfig(args []string, lookup func(string) (string, bool)) (config, error) {
	fs := flag.NewFlagSet("fleet", flag.ContinueOnError)
	cfg, err := conf.Load[config](conf.Lookup("FLEET", lookup), conf.Flags(fs, args))
	if err == nil && fs.NArg() != 0 {
		err = errors.New("unexpected positional arguments")
	}
	return cfg, err
}
