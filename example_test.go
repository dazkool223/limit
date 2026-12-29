package limit_test

import (
	"context"
	"fmt"
	"time"

	"github.com/dazkool223/limit"
)

func Example() {
	limiter, err := limit.New(limit.Config{
		Store: limit.NewMemory(limit.MemoryConfig{}),
		Policy: limit.ByPrefix(map[string]limit.Limit{
			"org":  {Max: 100_000, Per: time.Minute},
			"user": {Max: 10_000, Per: time.Minute},
		}),
	})
	if err != nil {
		panic(err)
	}

	lease, err := limiter.Reserve(context.Background(), 4000, "org:acme", "user:42")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer lease.Cancel() // does nothing once settled

	tokensUsed := int64(500) // the real work happens here
	fmt.Println(lease.Settle(tokensUsed))
	// Output: <nil>
}
