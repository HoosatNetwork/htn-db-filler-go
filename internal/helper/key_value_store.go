// Package helper provides utility functions
package helper

import (
	"context"
	"github.com/HoosatNetwork/htn-db-filler-go/internal/db"
)

// KeyValueStore provides key-value storage using the database
func Get(key string) (string, error) {
	ctx := context.Background()
	return db.GetVariable(ctx, key)
}

// Set sets a key-value pair in the database
func Set(key, value string) error {
	ctx := context.Background()
	return db.SetVariable(ctx, key, value)
}
