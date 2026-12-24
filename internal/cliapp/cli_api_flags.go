package cliapp

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"
)

func bindCLIAPIConnectionFlags(cmd *cobra.Command, opts *rootCommandOptions) {
	bindCLIAPIConnectionFlagsWithClass(cmd, opts, cliAPICommandClassReadOnly, "")
}

func bindCLIAPIConnectionFlagsWithClass(cmd *cobra.Command, opts *rootCommandOptions, class cliAPICommandClass, commandName string) {
	if opts != nil {
		opts.apiCommandClass = class
		opts.apiCommandName = strings.TrimSpace(commandName)
		opts.apiTargetNotice = nil
		if class == cliAPICommandClassReadOnly {
			opts.apiTargetNotice = func(target cliAPITargetResolution) {
				writeCLIForeignContextNotice(cmd, target)
			}
		}
	}
	cmd.Flags().StringVar(&opts.apiServer, "api-server", "", "Swarm API server base URL")
	bindCLIAPITokenFileFlag(cmd, opts)
	cmd.Flags().StringVar(&opts.contextName, "context", "", "Local Swarm context descriptor name")
}

func writeCLIForeignContextNotice(cmd *cobra.Command, target cliAPITargetResolution) {
	if target.source != cliAPISelectedContextSource || target.invocationProject == "" ||
		target.projectRoot == "" || target.projectRoot == target.invocationProject {
		return
	}
	for _, mode := range []string{cliOutputJSONFlag, cliOutputQuietFlag, cliOutputYAMLFlag} {
		if enabled, _ := cmd.Flags().GetBool(mode); enabled {
			return
		}
	}
	fmt.Fprintf(cmd.ErrOrStderr(), "Using another project's server at %s. Pass --context or --api-server to choose a target explicitly.\n", cliTargetDisplayAddress(target.rpcEndpoint))
}

func bindCLIAPITokenFileFlag(cmd *cobra.Command, opts *rootCommandOptions) {
	cmd.Flags().StringVar(&opts.apiTokenFile, "api-token-file", "", "Path to file containing the Swarm API bearer token")
}

func cliAPIConnectionFlagsChanged(cmd *cobra.Command) bool {
	return cmd.Flags().Changed("api-server") || cmd.Flags().Changed("api-token-file") || cmd.Flags().Changed("context")
}

func validateCLIAPIConnectionFlagPlacement(args []string) error {
	stripped := stripRootPersistentFlags(args)
	index, flag := firstCLIAPIConnectionFlagIndex(stripped)
	if index >= 0 && flag == "--api-token-file" && argsHaveCommandPrefix(stripped[:index], []string{"run", "start"}) {
		return nil
	}
	if index < 0 || cliAPIConnectionFlagAfterLeafCommand(stripped[:index]) {
		return nil
	}
	return &cliAPIValidationError{message: "unknown flag: " + flag}
}

func firstCLIAPIConnectionFlagIndex(args []string) (int, string) {
	for i, arg := range args {
		switch {
		case arg == "--api-server" || arg == "--api-token-file":
			return i, arg
		case arg == "--context":
			return i, arg
		case strings.HasPrefix(arg, "--api-server="):
			return i, "--api-server"
		case strings.HasPrefix(arg, "--api-token-file="):
			return i, "--api-token-file"
		case strings.HasPrefix(arg, "--context="):
			return i, "--context"
		}
	}
	return -1, ""
}

func cliAPIConnectionFlagAfterLeafCommand(prefix []string) bool {
	leafCommands := [][]string{
		{"run", "list"},
		{"run", "fan-out", "list"},
		{"run", "status"},
		{"run", "trace"},
		{"test"},
		{"health"},
		{"logs"},
		{"incidents"},
		{"version"},
		{"event", "list"},
		{"event", "follow"},
		{"event", "view"},
		{"event", "publish"},
		{"event", "replay"},
		{"agent", "list"},
		{"agent", "deliveries"},
		{"agent", "diagnose"},
		{"agent", "view"},
		{"agent", "frame"},
		{"agent", "restart"},
		{"agent", "replay"},
		{"agent", "directive"},
		{"conversation", "list"},
		{"conversation", "view"},
		{"conversation", "turn"},
		{"entity", "list"},
		{"entity", "view"},
		{"entity", "aggregate"},
		{"mailbox", "list"},
		{"mailbox", "view"},
		{"mailbox", "defer"},
		{"mailbox", "decide"},
		{"channel", "connect"},
		{"channel", "reconnect"},
		{"channel", "rebind"},
		{"channel", "resume"},
		{"channel", "list"},
		{"channel", "status"},
		{"channel", "unbind"},
		{"channel", "revoke-proof"},
		{"channel", "logout"},
		{"control", "pause"},
		{"control", "continue"},
		{"control", "stop"},
		{"control", "nuke"},
		{"run", "fork"},
		{"forkchat", "new"},
		{"forkchat", "resume"},
		{"forkchat", "list"},
		{"forkchat", "view"},
		{"forkchat", "delete"},
		{"doctor"},
		{"serve"},
	}
	for _, command := range leafCommands {
		if argsHaveCommandPrefix(prefix, command) {
			return true
		}
	}
	return false
}

// stripRootPersistentFlags normalizes argv the way cobra will after parsing
// root persistent flags. Every pre-dispatch argv interpreter MUST classify
// command paths against this normalized view, never raw argv — a validator
// reading raw argv sees ["--swarm-dir","X","run","list"] where cobra sees
// ["run","list"] and misfires before dispatch (#1686 re-review ten).
func stripRootPersistentFlags(args []string) []string {
	if len(args) == 0 {
		return args
	}
	stripped := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--swarm-dir" && i+1 < len(args):
			i++
			continue
		case strings.HasPrefix(arg, "--swarm-dir="):
			continue
		case arg == "--config" && i+1 < len(args):
			i++
			continue
		case strings.HasPrefix(arg, "--config="):
			continue
		default:
			stripped = append(stripped, arg)
		}
	}
	return stripped
}

func argsHaveCommandPrefix(args, command []string) bool {
	if len(args) < len(command) {
		return false
	}
	for i, want := range command {
		if args[i] != want {
			return false
		}
	}
	return true
}
