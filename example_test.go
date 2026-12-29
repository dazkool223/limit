package limit_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/dazkool223/limit"
)

func Example() {
	apps, err := limit.LoadApps("limits.example.yaml", limit.NewMemory(limit.MemoryConfig{}))
	if err != nil {
		panic(err)
	}

	call, err := apps.Start(context.Background(), "chatbot", "any-key")
	if errors.Is(err, limit.ErrDenied) {
		fmt.Println("rejected")
		return
	} else if err != nil {
		panic(err)
	}
	defer call.Close() // charges what was used

	for _, tokens := range []int64{300, 500, 400} { // a streamed answer
		if err := call.Use(tokens); err != nil {
			fmt.Println("stop:", err)
			return
		}
	}
	fmt.Println("finished")
	// Output: finished
}
