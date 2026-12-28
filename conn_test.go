package athena

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	"github.com/aws/aws-sdk-go-v2/service/athena/types"
)

type cancelingAthenaClient struct {
	athenaAPI
	cancel   context.CancelFunc
	failPoll bool
	stopped  string
	stopErr  error
	bounded  bool
}

func (m *cancelingAthenaClient) GetQueryExecution(ctx context.Context, _ *athena.GetQueryExecutionInput, _ ...func(*athena.Options)) (*athena.GetQueryExecutionOutput, error) {
	m.cancel()
	if m.failPoll {
		return nil, ctx.Err()
	}
	return &athena.GetQueryExecutionOutput{QueryExecution: &types.QueryExecution{
		Status: &types.QueryExecutionStatus{State: types.QueryExecutionStateRunning},
	}}, nil
}

func (m *cancelingAthenaClient) StopQueryExecution(ctx context.Context, input *athena.StopQueryExecutionInput, _ ...func(*athena.Options)) (*athena.StopQueryExecutionOutput, error) {
	m.stopped = aws.ToString(input.QueryExecutionId)
	m.stopErr = ctx.Err()
	_, m.bounded = ctx.Deadline()
	return nil, m.stopErr
}

func TestWaitOnQueryCancellation(t *testing.T) {
	for _, failPoll := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		client := &cancelingAthenaClient{cancel: cancel, failPoll: failPoll}
		c := &conn{athena: client, pollFrequency: time.Hour}
		err := c.waitOnQuery(ctx, "query-id")
		cancel()
		if err != context.Canceled {
			t.Errorf("failPoll=%t: got %v, want context.Canceled", failPoll, err)
		}
		if client.stopped != "query-id" || client.stopErr != nil || !client.bounded {
			t.Errorf("failPoll=%t: stop ID=%q, context error=%v, has deadline=%t", failPoll, client.stopped, client.stopErr, client.bounded)
		}
	}
}
