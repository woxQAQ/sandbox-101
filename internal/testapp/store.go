package testapp

import (
	"github.com/woxQAQ/haven/internal/application"
	"github.com/woxQAQ/haven/internal/store"
)

func OpenStore(directory string, initialize bool) (*store.State, error) {
	return application.OpenStore(directory, initialize)
}
