package application

import (
	"github.com/woxQAQ/haven/node"
	"github.com/woxQAQ/haven/types"
)

// InspectState validates offline metadata under the normal exclusive writer lock.
// It never constructs a runtime or dispatches retained workflows.
func InspectState(directory string) (types.NodeStatus, error) {
	state, err := openStore(directory, false)
	if err != nil {
		return types.NodeStatus{}, err
	}
	return node.ReadNodeStatus(state), state.Close()
}
