package application

import "github.com/woxQAQ/silo/internal/store"

func OpenStore(directory string, initialize bool) (*store.State, error) {
	return store.Open(directory, initialize)
}
