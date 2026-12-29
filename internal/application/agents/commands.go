package agents

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/writ"
)

// Commands holds all write use cases of the agent control plane as typed
// writ.Command handlers wrapped with shared logging and validation layers.
type Commands struct {
	SetAdmission func(context.Context, string, string, int) error
	Supervisor   Supervisor
	Policy       Policy
	Logger       *slog.Logger
	Layers       []writ.Layer

	once sync.Once
	cmd  commandSet
}

type commandSet struct {
	admission    writ.Command[AdmissionCmd, struct{}]
	createAgent  writ.Command[CreateAgentCmd, agent.Agent]
	updateAgent  writ.Command[UpdateAgentCmd, agent.Agent]
	deleteAgent  writ.Command[DeleteAgentCmd, struct{}]
	startAgent   writ.Command[StartAgentCmd, struct{}]
	stopAgent    writ.Command[StopAgentCmd, struct{}]
	restartAgent writ.Command[RestartAgentCmd, struct{}]
	abortAgent   writ.Command[AbortAgentCmd, struct{}]
	submitPrompt writ.Command[SubmitPromptCmd, struct{}]
}

func (c *Commands) init() *commandSet {
	c.once.Do(func() {
		base := make([]writ.Layer, 0, len(c.Layers)+2)
		base = append(base, c.Layers...)
		base = append(base,
			writ.Log(c.Logger, writ.RefusedWhen(agent.IsRefusal)),
			writ.Validate(),
		)
		layers := func(extra ...writ.Layer) []writ.Layer {
			return append(slices.Clone(base), extra...)
		}
		c.cmd = commandSet{
			admission:    writ.NewCommand("agents.SetAdmission", admissionHandler{c}, layers()...),
			createAgent:  writ.NewCommand("agents.CreateAgent", createAgentHandler{c}, layers()...),
			updateAgent:  writ.NewCommand("agents.UpdateAgent", updateAgentHandler{c}, layers()...),
			deleteAgent:  writ.NewCommand("agents.DeleteAgent", deleteAgentHandler{c}, layers()...),
			startAgent:   writ.NewCommand("agents.StartAgent", startAgentHandler{c}, layers()...),
			stopAgent:    writ.NewCommand("agents.StopAgent", stopAgentHandler{c}, layers()...),
			restartAgent: writ.NewCommand("agents.RestartAgent", restartAgentHandler{c}, layers()...),
			abortAgent:   writ.NewCommand("agents.AbortAgent", abortAgentHandler{c}, layers()...),
			submitPrompt: writ.NewCommand("agents.SubmitPrompt", submitPromptHandler{c}, layers()...),
		}
	})
	return &c.cmd
}

// AdmissionCmd changes one setting without overwriting other operators' changes.
type AdmissionCmd struct {
	Node, Action string
	Limit        int
}

func (cmd AdmissionCmd) Validate() error {
	switch cmd.Action {
	case "pause", "resume", "reset":
		if cmd.Limit == 0 {
			return nil
		}
	case "limit":
		if cmd.Limit > 0 && cmd.Limit <= 1024 {
			return nil
		}
	default:
		return agent.ErrUnknownAction
	}
	return agent.ValidationError{Msg: "invalid worker capacity limit"}
}

func (c *Commands) Admission(ctx context.Context, cmd AdmissionCmd) error {
	_, err := c.init().admission.Handle(ctx, cmd)
	return err
}

type admissionHandler struct{ c *Commands }

func (h admissionHandler) Handle(ctx context.Context, cmd AdmissionCmd) (struct{}, error) {
	if h.c.SetAdmission == nil {
		return struct{}{}, agent.ErrNoWorker
	}
	return struct{}{}, h.c.SetAdmission(ctx, cmd.Node, cmd.Action, cmd.Limit)
}

// CreateAgentCmd registers a new agent definition in the catalog.
type CreateAgentCmd struct {
	Config agent.Config
}

// Validate checks pure value invariants before entering the handler.
func (cmd CreateAgentCmd) Validate() error {
	return cmd.Config.ValidateStructure()
}

// CreateAgent executes the agents.CreateAgent command.
func (c *Commands) CreateAgent(ctx context.Context, cmd CreateAgentCmd) (agent.Agent, error) {
	return c.init().createAgent.Handle(ctx, cmd)
}

type createAgentHandler struct{ c *Commands }

func (h createAgentHandler) Handle(ctx context.Context, cmd CreateAgentCmd) (agent.Agent, error) {
	cfg, err := h.c.prepareConfig(cmd.Config)
	if err != nil {
		return agent.Agent{}, err
	}
	return h.c.Supervisor.Create(ctx, cfg)
}

// UpdateAgentCmd replaces the persisted configuration of a stopped agent.
type UpdateAgentCmd struct {
	ID     string
	Config agent.Config
}

// Validate checks identifier presence and pure config structure.
func (cmd UpdateAgentCmd) Validate() error {
	if cmd.ID == "" {
		return agent.ErrNotFound
	}
	return cmd.Config.ValidateStructure()
}

// UpdateAgent executes the agents.UpdateAgent command.
func (c *Commands) UpdateAgent(ctx context.Context, cmd UpdateAgentCmd) (agent.Agent, error) {
	return c.init().updateAgent.Handle(ctx, cmd)
}

type updateAgentHandler struct{ c *Commands }

func (h updateAgentHandler) Handle(ctx context.Context, cmd UpdateAgentCmd) (agent.Agent, error) {
	cfg, err := h.c.prepareConfig(cmd.Config)
	if err != nil {
		return agent.Agent{}, err
	}
	return h.c.Supervisor.Update(ctx, cmd.ID, cfg)
}

// DeleteAgentCmd removes a stopped agent definition from the catalog.
type DeleteAgentCmd struct {
	ID string
}

// Validate checks that an agent ID was provided.
func (cmd DeleteAgentCmd) Validate() error {
	if cmd.ID == "" {
		return agent.ErrNotFound
	}
	return nil
}

// DeleteAgent executes the agents.DeleteAgent command.
func (c *Commands) DeleteAgent(ctx context.Context, cmd DeleteAgentCmd) error {
	_, err := c.init().deleteAgent.Handle(ctx, cmd)
	return err
}

type deleteAgentHandler struct{ c *Commands }

func (h deleteAgentHandler) Handle(ctx context.Context, cmd DeleteAgentCmd) (struct{}, error) {
	return struct{}{}, h.c.Supervisor.Delete(ctx, cmd.ID)
}

// StartAgentCmd launches the runtime process for an agent.
type StartAgentCmd struct {
	ID string
}

// Validate checks that an agent ID was provided.
func (cmd StartAgentCmd) Validate() error {
	if cmd.ID == "" {
		return agent.ErrNotFound
	}
	return nil
}

// StartAgent executes the agents.StartAgent command.
func (c *Commands) StartAgent(ctx context.Context, cmd StartAgentCmd) error {
	_, err := c.init().startAgent.Handle(ctx, cmd)
	return err
}

type startAgentHandler struct{ c *Commands }

func (h startAgentHandler) Handle(ctx context.Context, cmd StartAgentCmd) (struct{}, error) {
	return struct{}{}, h.c.Supervisor.Action(ctx, cmd.ID, agent.ActionStart, "")
}

// StopAgentCmd stops a running agent process.
type StopAgentCmd struct {
	ID string
}

// Validate checks that an agent ID was provided.
func (cmd StopAgentCmd) Validate() error {
	if cmd.ID == "" {
		return agent.ErrNotFound
	}
	return nil
}

// StopAgent executes the agents.StopAgent command.
func (c *Commands) StopAgent(ctx context.Context, cmd StopAgentCmd) error {
	_, err := c.init().stopAgent.Handle(ctx, cmd)
	return err
}

type stopAgentHandler struct{ c *Commands }

func (h stopAgentHandler) Handle(ctx context.Context, cmd StopAgentCmd) (struct{}, error) {
	return struct{}{}, h.c.Supervisor.Action(ctx, cmd.ID, agent.ActionStop, "")
}

// RestartAgentCmd stops (if running) and re-launches an agent process.
type RestartAgentCmd struct {
	ID string
}

// Validate checks that an agent ID was provided.
func (cmd RestartAgentCmd) Validate() error {
	if cmd.ID == "" {
		return agent.ErrNotFound
	}
	return nil
}

// RestartAgent executes the agents.RestartAgent command.
func (c *Commands) RestartAgent(ctx context.Context, cmd RestartAgentCmd) error {
	_, err := c.init().restartAgent.Handle(ctx, cmd)
	return err
}

type restartAgentHandler struct{ c *Commands }

func (h restartAgentHandler) Handle(ctx context.Context, cmd RestartAgentCmd) (struct{}, error) {
	return struct{}{}, h.c.Supervisor.Action(ctx, cmd.ID, agent.ActionRestart, "")
}

// AbortAgentCmd aborts an in-flight prompt run on a busy agent.
type AbortAgentCmd struct {
	ID string
}

// Validate checks that an agent ID was provided.
func (cmd AbortAgentCmd) Validate() error {
	if cmd.ID == "" {
		return agent.ErrNotFound
	}
	return nil
}

// AbortAgent executes the agents.AbortAgent command.
func (c *Commands) AbortAgent(ctx context.Context, cmd AbortAgentCmd) error {
	_, err := c.init().abortAgent.Handle(ctx, cmd)
	return err
}

type abortAgentHandler struct{ c *Commands }

func (h abortAgentHandler) Handle(ctx context.Context, cmd AbortAgentCmd) (struct{}, error) {
	return struct{}{}, h.c.Supervisor.Action(ctx, cmd.ID, agent.ActionAbort, "")
}

// SubmitPromptCmd sends a user prompt to a running agent process.
type SubmitPromptCmd struct {
	ID   string
	Text string
}

// Validate checks identifier presence and non-empty prompt text.
func (cmd SubmitPromptCmd) Validate() error {
	if cmd.ID == "" {
		return agent.ErrNotFound
	}
	if strings.TrimSpace(cmd.Text) == "" {
		return agent.ValidationError{Msg: "empty prompt"}
	}
	return nil
}

// SubmitPrompt executes the agents.SubmitPrompt command.
func (c *Commands) SubmitPrompt(ctx context.Context, cmd SubmitPromptCmd) error {
	_, err := c.init().submitPrompt.Handle(ctx, cmd)
	return err
}

type submitPromptHandler struct{ c *Commands }

func (h submitPromptHandler) Handle(ctx context.Context, cmd SubmitPromptCmd) (struct{}, error) {
	return struct{}{}, h.c.Supervisor.Action(ctx, cmd.ID, agent.ActionPrompt, cmd.Text)
}

func (c *Commands) prepareConfig(cfg agent.Config) (agent.Config, error) {
	cfg.Name = strings.TrimSpace(cfg.Name)
	if c.Policy == nil {
		return cfg, nil
	}
	if cfg.Node == "" && cfg.Template == "" {
		resolved, err := c.Policy.ResolveLocalDir(cfg.Workspace)
		if err != nil {
			return agent.Config{}, agent.ValidationError{Msg: err.Error()}
		}
		cfg.Workspace = resolved
	}
	if err := ValidateConfigWithPolicy(cfg, c.Policy); err != nil {
		return agent.Config{}, err
	}
	return cfg, nil
}

// ValidateConfigWithPolicy validates cfg against policy's live allowlists and
// local workspace scope.
func ValidateConfigWithPolicy(cfg agent.Config, policy Policy) error {
	nodes, hasRemote := policy.Nodes()
	root := policy.Root()
	return agent.ValidateConfig(cfg, agent.PlacementPolicy{
		Models:         policy.Models(),
		Templates:      policy.Templates(),
		Nodes:          nodes,
		HasRemoteNodes: hasRemote,
		ValidateLocalWorkspace: func(workspace string) error {
			dir, err := policy.ResolveLocalDir(workspace)
			if err != nil || !agent.Within(root, dir) || dir != workspace {
				return agent.ValidationError{Msg: "invalid workspace"}
			}
			return nil
		},
	})
}
