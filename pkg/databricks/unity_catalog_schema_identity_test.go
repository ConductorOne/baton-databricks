package databricks

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A schema read addresses one securable by its dotted full name. The same URL
// check GetCatalog makes applies: a name holding "?", "#" or "%" would address
// a different schema, and its owner is what decides whether the connector can
// list every table and volume under it.
func TestGetSchemaRefusesANameThatChangesTheURLOrAMismatchedAnswer(t *testing.T) {
	t.Setenv("BATON_HTTP_CACHE_TTL", "0")

	var requested []string
	var answer any = Schema{Name: "other", FullName: "main.other", Owner: "eng"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requested = append(requested, r.URL.Path)
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(srv.Close)

	client := srv.Client()
	client.Transport = rewriteHost(srv.Listener.Addr().String(), client.Transport)
	c, err := NewClient(context.Background(), client, "example.cloud.databricks.com", "accounts.cloud.databricks.com", "acc-1", srv.URL, &NoAuth{}, nil)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	for _, fullName := range []string{"main.sales?x", "main.sales#x", "main.sales%x", ""} {
		got, _, err := c.GetSchema(context.Background(), "ws", fullName)
		if err == nil {
			t.Fatalf("GetSchema(%q) returned schema %+v, want an error", fullName, got)
		}
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("GetSchema(%q) returned %v, want InvalidArgument", fullName, status.Code(err))
		}
	}
	if len(requested) != 0 {
		t.Fatalf("GetSchema sent %v, want no request at all", requested)
	}

	// An answer about another schema does not describe the one asked for. Neither
	// does one that names no schema at all: its owner would still be read as this
	// schema's, and that owner decides whether the children listing is complete.
	for _, body := range []any{
		Schema{Name: "other", FullName: "main.other", Owner: "eng"},
		map[string]any{"name": "sales", "owner": "eng"},
	} {
		answer = body
		requested = nil
		got, _, err := c.GetSchema(context.Background(), "ws", "main.sales")
		if err == nil {
			t.Fatalf("GetSchema returned schema %+v for answer %+v, want an error", got, body)
		}
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("GetSchema returned %v for answer %+v, want InvalidArgument", status.Code(err), body)
		}
		if want := []string{"/api/2.1/unity-catalog/schemas/main.sales"}; !reflect.DeepEqual(requested, want) {
			t.Fatalf("GetSchema requested %v, want %v", requested, want)
		}
	}
}
