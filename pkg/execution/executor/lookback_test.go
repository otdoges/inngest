package executor

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/inngest/inngest/pkg/cqrs"
	"github.com/inngest/inngest/pkg/execution/state"
	sv2 "github.com/inngest/inngest/pkg/execution/state/v2"
	"github.com/inngest/inngest/pkg/logger"
	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
)

type fakeTraceReader struct {
	events []*cqrs.Event
	err    error
}

func (f *fakeTraceReader) GetTraceRuns(context.Context, cqrs.GetTraceRunOpt) ([]*cqrs.TraceRun, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetTraceRunsCount(context.Context, cqrs.GetTraceRunOpt) (int, error) {
	return 0, nil
}

func (f *fakeTraceReader) GetTraceRun(context.Context, cqrs.TraceRunIdentifier) (*cqrs.TraceRun, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetTraceSpansByRun(context.Context, cqrs.TraceRunIdentifier) ([]*cqrs.Span, error) {
	return nil, nil
}

func (f *fakeTraceReader) LegacyGetSpanOutput(context.Context, cqrs.SpanIdentifier) (*cqrs.SpanOutput, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetSpanStack(context.Context, cqrs.SpanIdentifier) ([]string, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetSpansByRunID(context.Context, ulid.ULID) (*cqrs.OtelSpan, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetSpansByDebugRunID(context.Context, ulid.ULID) ([]*cqrs.OtelSpan, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetSpansByDebugSessionID(context.Context, ulid.ULID) ([][]*cqrs.OtelSpan, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetSpanOutput(context.Context, cqrs.SpanIdentifier) (*cqrs.SpanOutput, error) {
	return nil, nil
}

func (f *fakeTraceReader) OtelTracesEnabled(context.Context, uuid.UUID) (bool, error) {
	return true, nil
}

func (f *fakeTraceReader) GetEventRuns(context.Context, ulid.ULID, uuid.UUID, uuid.UUID) ([]*cqrs.FunctionRun, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetRun(context.Context, ulid.ULID, uuid.UUID, uuid.UUID) (*cqrs.FunctionRun, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetEvent(context.Context, ulid.ULID, uuid.UUID, uuid.UUID) (*cqrs.Event, error) {
	return nil, nil
}

func (f *fakeTraceReader) GetEvents(ctx context.Context, _ uuid.UUID, _ uuid.UUID, _ *cqrs.WorkspaceEventsOpts) ([]*cqrs.Event, error) {
	return f.events, f.err
}

func TestWaitForEventLookbackWindow(t *testing.T) {
	now := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

	durStr := "1h"
	opts := state.WaitForEventOpts{
		Lookback: &state.WaitForEventLookback{
			Duration: &durStr,
		},
	}

	ts, dur, err := opts.LookbackWindow(now)
	require.NoError(t, err)
	require.NotNil(t, ts)
	require.NotNil(t, dur)
	require.Equal(t, now.Add(-time.Hour), *ts)
	require.Equal(t, time.Hour, *dur)

	ms := now.Add(-30 * time.Minute).UnixMilli()
	opts = state.WaitForEventOpts{
		Lookback: &state.WaitForEventLookback{
			Timestamp: &ms,
		},
	}

	ts, dur, err = opts.LookbackWindow(now)
	require.NoError(t, err)
	require.Nil(t, dur)
	require.NotNil(t, ts)
	require.Equal(t, time.UnixMilli(ms), *ts)
}

func TestFindLookbackMatchMatchesExpression(t *testing.T) {
	ctx := context.Background()
	tenant := sv2.Tenant{
		AccountID: uuid.New(),
		EnvID:     uuid.New(),
	}

	matchingID := ulid.MustNew(ulid.Now(), rand.Reader)
	expr := "async.data.id == 'match'"

	events := []*cqrs.Event{
		{
			ID:          matchingID,
			AccountID:   tenant.AccountID,
			WorkspaceID: tenant.EnvID,
			EventName:   "test/event",
			EventData: map[string]any{
				"id": "match",
			},
			ReceivedAt: time.Now().Add(-10 * time.Minute),
		},
	}

	exec := &executor{
		traceReader: &fakeTraceReader{events: events},
		log:         logger.StdlibLogger(ctx),
	}

	pause := state.Pause{
		Event:      ptrString("test/event"),
		Expression: &expr,
	}

	since := time.Now().Add(-time.Hour)
	until := time.Now()

	match, err := exec.findLookbackMatch(ctx, pause, tenant, since, until)
	require.NoError(t, err)
	require.NotNil(t, match)
	require.Equal(t, matchingID, match.GetInternalID())
}

func ptrString(s string) *string {
	return &s
}
