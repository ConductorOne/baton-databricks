package connector

// L4 decision (locked at TODO-1, mock-level pass): the pinned remove-filter op shape
// `roles[value eq "<name>"]` / `entitlements[value eq "<name>"]` via removeValueOp is the
// PRIMARY form TODO-3/TODO-4 execute. The locked fallback (get-then-conditional single
// replace op) fires ONLY on live-API evidence of rejection; a mock-level attempt cannot
// produce that evidence, so it must not be self-triggered.

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/conductorone/baton-databricks/pkg/databricks"
)

// TestRemoveValueOpProbeBodyPinned pins the exact SCIM PATCH wire body the user Grant/Revoke
// rewrite must send: a single remove op with a filter path for account roles (roles), and a
// single add op for BOTH attribute forms (roles for account roles, entitlements for workspace
// entitlements). Pure shape only — no builder calls.
func TestRemoveValueOpProbeBodyPinned(t *testing.T) {
	marshal := func(ops ...databricks.PatchOperation) map[string]any {
		t.Helper()
		body := databricks.PatchRequest{Schemas: []string{databricks.PatchOpSchema}, Operations: ops}
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal PatchRequest: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal PatchRequest body %s: %v", raw, err)
		}
		return m
	}

	assertOneOp := func(m map[string]any, wantOp, wantPath string, fullFields []string) map[string]any {
		t.Helper()
		schemas, ok := m["schemas"].([]any)
		if !ok || len(schemas) != 1 || schemas[0] != databricks.PatchOpSchema {
			t.Fatalf("schemas = %v, want exactly [%s]", m["schemas"], databricks.PatchOpSchema)
		}
		// PatchOperation's slice carries the JSON tag "Operations" (capital O) in this SDK,
		// so the wire bytes use that key; accept either casing defensively.
		ops, ok := m["Operations"].([]any)
		if !ok {
			ops, ok = m["operations"].([]any)
		}
		if !ok || len(ops) != 1 {
			t.Fatalf("operations = %v, want exactly one op", m["operations"])
		}
		op, ok := ops[0].(map[string]any)
		if !ok {
			t.Fatalf("operation %v is not an object", ops[0])
		}
		if op["op"] != wantOp {
			t.Errorf("op = %v, want %q", op["op"], wantOp)
		}
		if op["path"] != wantPath {
			t.Errorf("path = %v, want %q", op["path"], wantPath)
		}
		for _, f := range fullFields {
			if _, present := m[f]; present {
				t.Errorf("PATCH body carries full-object field %q: %v", f, m)
			}
		}
		return op
	}

	// Remove pin: account-role attribute (isWorkspaceRole=false), filter path form.
	remove := marshal(removeValueOp(groupPermissionAttribute(false), AccountAdminRole))
	op := assertOneOp(remove, "remove", `roles[value eq "`+AccountAdminRole+`"]`,
		[]string{"userName", "emails", "displayName", "active", "groups"})
	if _, present := op["value"]; present {
		t.Errorf("remove op must not carry a value: %v", op)
	}

	// Add pin: account-role form.
	addRole := marshal(addValueOp(groupPermissionAttribute(false), AccountAdminRole))
	op = assertOneOp(addRole, "add", "roles",
		[]string{"userName", "emails", "displayName", "active", "groups"})
	vals, ok := op["value"].([]any)
	if !ok || len(vals) != 1 {
		t.Fatalf("add op value = %v, want one element", op["value"])
	}
	entry, ok := vals[0].(map[string]any)
	if !ok || entry["value"] != AccountAdminRole {
		t.Errorf("add op value = %v, want [{\"value\": %q}]", op["value"], AccountAdminRole)
	}

	// Add pin: workspace-entitlement form.
	addEnt := marshal(addValueOp(groupPermissionAttribute(true), WorkspaceAccessRole))
	op = assertOneOp(addEnt, "add", "entitlements",
		[]string{"userName", "emails", "displayName", "active", "groups"})
	if vals, ok := op["value"].([]any); !ok || len(vals) != 1 {
		t.Errorf("add op value = %v, want one element", op["value"])
	} else if entry, ok := vals[0].(map[string]any); !ok || entry["value"] != WorkspaceAccessRole {
		t.Errorf("add op value = %v, want [{\"value\": %q}]", vals, WorkspaceAccessRole)
	}

	// The remove filter path must never be the bare attribute (that would wipe every value).
	if !strings.Contains(`roles[value eq "`+AccountAdminRole+`"]`, "value eq ") {
		t.Fatal("remove pin lost its filter form")
	}
}
