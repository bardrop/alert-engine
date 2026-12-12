// Package cmd holds the run modes. Each mode wires packages together; no
// business logic lives here.
package cmd

import "github.com/spf13/cobra"

// Execute runs the command line.
func Execute() error {
	root := &cobra.Command{
		Use:           "alert-engine",
		Short:         "Rules on a live market feed; every firing is stored exactly once",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(serveCmd())
	root.AddCommand(loadtestCmd())
	return root.Execute()
}
