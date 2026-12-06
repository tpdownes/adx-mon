package adx

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/Azure/adx-mon/schema"
	"github.com/Azure/azure-kusto-go/azkustodata"
	kustoerrors "github.com/Azure/azure-kusto-go/azkustodata/errors"
	kustov1 "github.com/Azure/azure-kusto-go/azkustodata/query/v1"
	"github.com/stretchr/testify/require"
)

// schemaMgmt answers .show database cslschema with fixed table schemas and records every management command.
type schemaMgmt struct {
	schemas     map[string]string
	mu          sync.Mutex
	queries     []string
	dropVersion string
	journalErr  error
}

func (m *schemaMgmt) Mgmt(ctx context.Context, _ string, query azkustodata.Statement, _ ...azkustodata.QueryOption) (kustov1.Dataset, error) {
	q := query.String()
	m.mu.Lock()
	m.queries = append(m.queries, q)
	m.mu.Unlock()
	table := kustov1.RawTable{TableName: "Table_0", Columns: []kustov1.RawColumn{{ColumnName: "Name", DataType: "String", ColumnType: "string"}}}
	switch {
	case strings.HasPrefix(q, ".show tables | where"):
		for name := range m.schemas {
			if strings.Contains(q, "\""+name+"\"") || strings.Contains(q, "'"+name+"'") {
				table.Rows = append(table.Rows, kustov1.RawRow{Row: []any{name}})
			}
		}
	case strings.HasPrefix(q, ".show journal"):
		if m.journalErr != nil {
			return nil, m.journalErr
		}
		table.Columns = []kustov1.RawColumn{{ColumnName: "OriginalEntityVersion", DataType: "String", ColumnType: "string"}}
		if m.dropVersion != "" {
			table.Rows = []kustov1.RawRow{{Row: []any{m.dropVersion}}}
		}
	case strings.HasPrefix(q, ".alter-merge table"):
		for name := range m.schemas {
			if strings.HasPrefix(q, ".alter-merge table ['"+name+"'] ") {
				return kustov1.NewDataset(ctx, kustoerrors.OpMgmt, kustov1.V1{Tables: []kustov1.RawTable{table}})
			}
		}
		return nil, errors.New("BadRequest_TableNotExist")
	case strings.Contains(q, "ingestion mappings"):
		table.Columns = []kustov1.RawColumn{{ColumnName: "Name", DataType: "String", ColumnType: "string"}}
	case strings.Contains(q, "cslschema"):
		table.Columns = []kustov1.RawColumn{
			{ColumnName: "TableName", DataType: "String", ColumnType: "string"},
			{ColumnName: "Schema", DataType: "String", ColumnType: "string"},
		}
		for name, cols := range m.schemas {
			table.Rows = append(table.Rows, kustov1.RawRow{Row: []any{name, cols}})
		}
	default:
		table.Rows = []kustov1.RawRow{{Row: []any{"ok"}}}
	}
	return kustov1.NewDataset(ctx, kustoerrors.OpMgmt, kustov1.V1{Tables: []kustov1.RawTable{table}})
}

func (m *schemaMgmt) count(prefix string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, q := range m.queries {
		if strings.HasPrefix(q, prefix) {
			n++
		}
	}
	return n
}

// cslSchema returns mapping in the format of .show database cslschema.
func cslSchema(mapping schema.SchemaMapping) string {
	var cols []string
	for _, c := range mapping {
		cols = append(cols, c.Column+":"+c.DataType)
	}
	return strings.Join(cols, ", ")
}

// After a restart, tables that already have the columns a mapping needs are not created again on their first upload,
// so a rollout does not send one management command per table per ingestor.
func TestSyncerSkipsCreatingExistingTables(t *testing.T) {
	mapping := schema.DefaultMetricsMapping
	mgmt := &schemaMgmt{schemas: map[string]string{
		"Cpu":    cslSchema(mapping),
		"Memory": cslSchema(mapping),
		// A table missing one of the mapping's columns still needs .create-merge to add it.
		"Disk": cslSchema(mapping[:len(mapping)-1]),
	}}
	s := NewSyncer(mgmt, "db", mapping, PromMetrics)
	require.NoError(t, s.Open(context.Background()))
	defer s.Close()

	for _, table := range []string{"Cpu", "Memory", "Disk"} {
		require.NoError(t, s.EnsureTable(context.Background(), table, mapping))
	}
	require.Equal(t, 1, mgmt.count(".create-merge table"))
}

// Column names that need quoting in the schema are matched by their unquoted name.
func TestSyncerLoadsQuotedColumnNames(t *testing.T) {
	mapping := schema.SchemaMapping{{Column: "Has Space", DataType: "string"}, {Column: "Plain", DataType: "long"}}
	mgmt := &schemaMgmt{schemas: map[string]string{"Quoted": "['Has Space']:string,Plain:long", "Other": "Plain:long"}}
	s := NewSyncer(mgmt, "db", mapping, PromMetrics)
	require.NoError(t, s.Open(context.Background()))
	defer s.Close()

	require.NoError(t, s.EnsureTable(context.Background(), "Quoted", mapping))
	require.Zero(t, mgmt.count(".create-merge table"))

	// A column whose type differs still runs .create-merge, so Kusto reports the mismatch.
	require.NoError(t, s.EnsureTable(context.Background(), "Other", schema.SchemaMapping{{Column: "Plain", DataType: "string"}}))
	require.Equal(t, 1, mgmt.count(".create-merge table"))
}

func TestSyncerBlocksCreationAfterDropOrJournalError(t *testing.T) {
	for _, tc := range []struct {
		name       string
		version    string
		journalErr error
		want       string
	}{
		{name: "drop visible", version: "v24.3", want: "latest drop followed database version v24.3"},
		{name: "journal failed", journalErr: errors.New("journal unavailable"), want: "checking drop history: journal unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mapping := schema.DefaultMetricsMapping
			mgmt := &schemaMgmt{dropVersion: tc.version, journalErr: tc.journalErr}

			// Each instance starts with an empty cache, as after a process restart.
			for range 2 {
				s := NewSyncer(mgmt, "db", mapping, PromMetrics)
				s.guardDroppedTables = true
				require.ErrorContains(t, s.EnsureTable(ctx, "Cpu", mapping), tc.want)
				_, cached := s.tables["Cpu"]
				require.False(t, cached)
			}
			require.Equal(t, 2, mgmt.count(".show journal"))
			require.Zero(t, mgmt.count(".create"))

			// Explicit recovery or provisioning makes the normal retry succeed.
			mgmt.schemas = map[string]string{"Cpu": cslSchema(mapping)}
			s := NewSyncer(mgmt, "db", mapping, PromMetrics)
			s.guardDroppedTables = true
			require.NoError(t, s.EnsureTable(ctx, "Cpu", mapping))
		})
	}
}

func TestSyncerCreatesTableWithoutVisibleDrop(t *testing.T) {
	ctx := context.Background()
	mapping := schema.DefaultMetricsMapping
	mgmt := &schemaMgmt{}
	s := NewSyncer(mgmt, "db", mapping, PromMetrics)
	s.guardDroppedTables = true
	require.NoError(t, s.EnsureTable(ctx, "Cpu", mapping))
	require.NoError(t, s.EnsureTable(ctx, "Cpu", mapping))
	require.Equal(t, 1, mgmt.count(".alter-merge table"))
	require.Equal(t, 1, mgmt.count(".show journal"))
	require.Equal(t, 1, mgmt.count(".create-merge table"))
}
