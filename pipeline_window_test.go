package redimos_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aura-studio/redimos/v2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/redis/go-redis/v9"
)

// Out-of-range pipeline settings are rejected before anything is built, so this
// needs no DynamoDB.
func TestNewClientRejectsBadPipelineOptions(t *testing.T) {
	ddb := dynamodb.New(dynamodb.Options{Region: "us-east-1"})
	bad := []redimos.Options{
		{PipelineWindow: -1, PipelineShards: 4},
		{PipelineWindow: 8, PipelineShards: -1},
		{PipelineWindow: 65537, PipelineShards: 4},
		{PipelineWindow: 8, PipelineShards: 1025},
	}
	for _, o := range bad {
		_, closer, err := redimos.NewClient(ddb, o)
		if err == nil {
			_ = closer.Close()
			t.Errorf("window=%d shards=%d: want an error", o.PipelineWindow, o.PipelineShards)
			continue
		}
		if !strings.Contains(err.Error(), "Pipeline") {
			t.Errorf("window=%d shards=%d: error %q does not name the option", o.PipelineWindow, o.PipelineShards, err)
		}
	}
}

// A go-redis pipeline mixing reads and writes over several keys returns the same
// results with window mode on as with the zero-value (serial) Options.
func TestNewClientPipelineWindow(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)

	run := func(o redimos.Options, ns string) []string {
		o.Table = table
		o.AutoCreate = true
		client, closer, err := redimos.NewClient(ddb, o)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer closer.Close()
		defer client.Close()

		ctx := context.Background()
		k := func(i int) string { return ns + strconv.Itoa(i%5) }
		// Kept small: serially, a few dozen DynamoDB round trips already exceed
		// go-redis's 3s ReadTimeout, which is the bug window mode fixes.
		cmds, err := client.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i := 0; i < 12; i++ {
				switch i % 4 {
				case 0:
					p.Set(ctx, k(i), strconv.Itoa(i), 0)
				case 1:
					p.Incr(ctx, k(i)+":n")
				case 2:
					p.Get(ctx, k(i))
				case 3:
					p.MGet(ctx, k(i), k(i+1)) // barrier
				}
			}
			return nil
		})
		if err != nil && err != redis.Nil {
			t.Fatalf("Pipelined: %v", err)
		}
		out := make([]string, len(cmds))
		for i, c := range cmds {
			out[i] = strings.ReplaceAll(c.String(), ns, "")
		}
		return out
	}

	stamp := time.Now().Format("150405.000000")
	serial := run(redimos.Options{}, "pw-serial:"+stamp+":")
	windowed := run(redimos.Options{PipelineWindow: 16, PipelineShards: 4}, "pw-window:"+stamp+":")
	if len(serial) != len(windowed) {
		t.Fatalf("reply counts differ: %d vs %d", len(serial), len(windowed))
	}
	for i := range serial {
		if serial[i] != windowed[i] {
			t.Errorf("command %d: serial %q, windowed %q", i, serial[i], windowed[i])
		}
	}
}

// The original bug: a pipeline of SETs on distinct keys large enough that serial
// execution blows go-redis's default 3s ReadTimeout. In window mode it completes.
func TestNewClientPipelineWindowAvoidsReadTimeout(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)
	client, closer, err := redimos.NewClient(ddb, redimos.Options{
		Table: table, AutoCreate: true, PipelineWindow: 256, PipelineShards: 16,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer closer.Close()
	defer client.Close()

	ctx := context.Background()
	ns := "pw-big:" + time.Now().Format("150405.000000") + ":"
	start := time.Now()
	_, err = client.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i := 0; i < 200; i++ {
			p.Set(ctx, ns+strconv.Itoa(i), "v", 0)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("200-SET pipeline in window mode: %v (after %s)", err, time.Since(start))
	}
	t.Logf("200-SET pipeline in window mode took %s", time.Since(start))
}
