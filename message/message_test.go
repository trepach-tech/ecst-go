package message

import (
	"testing"
	"time"
)

type order struct {
	Total int `json:"total"`
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	in := New("id", "order", "order-1", 7, OpUpdate, &order{Total: 100}).
		WithSource("orders-service", "v1").
		WithTraceID("trace-1")

	raw, err := in.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	out, err := Decode[order](raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if out.EntityType != in.EntityType || out.Key != in.Key {
		t.Fatalf("entity = %s/%s, want %s/%s", out.EntityType, out.Key, in.EntityType, in.Key)
	}
	if out.EntityVersion != in.EntityVersion || out.Op != in.Op {
		t.Fatalf("version/op = %d/%s, want %d/%s", out.EntityVersion, out.Op, in.EntityVersion, in.Op)
	}
	if out.Source != in.Source {
		t.Fatalf("source = %+v, want %+v", out.Source, in.Source)
	}
	if out.TraceID != in.TraceID {
		t.Fatalf("trace id = %q, want %q", out.TraceID, in.TraceID)
	}
	if !out.Timestamp.Equal(in.Timestamp) {
		t.Fatalf("timestamp = %s, want %s", out.Timestamp, in.Timestamp)
	}
	if out.Payload == nil || out.Payload.Total != in.Payload.Total {
		t.Fatalf("payload = %+v, want %+v", out.Payload, in.Payload)
	}
}

// Delete приезжает без payload: nil должен пережить round trip
func TestDeleteHasNoPayload(t *testing.T) {
	raw, err := New[order]("id", "order", "order-1", 8, OpDelete, nil).
		WithSource("orders-service", "v1").
		Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	out, err := Decode[order](raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if out.Payload != nil {
		t.Fatalf("payload = %+v, want nil", out.Payload)
	}
}

func TestDecodeBroken(t *testing.T) {
	if _, err := Decode[order]([]byte("not json")); err == nil {
		t.Fatal("want error")
	}
}

func TestValidate(t *testing.T) {
	valid := func() Message[order] {
		return New("id", "order", "order-1", 1, OpCreate, &order{Total: 1}).
			WithSource("orders-service", "v1")
	}

	if err := valid().Validate(); err != nil {
		t.Fatalf("valid envelope: %v", err)
	}

	tests := map[string]func(e *Message[order]){
		"no entity type": func(e *Message[order]) { e.EntityType = "" },
		"no entity id":   func(e *Message[order]) { e.Key = "" },
		"zero version":   func(e *Message[order]) { e.EntityVersion = 0 },
		"no op":          func(e *Message[order]) { e.Op = "" },
		"unknown op":     func(e *Message[order]) { e.Op = "x" },
		"no payload":     func(e *Message[order]) { e.Payload = nil },
		"no service":     func(e *Message[order]) { e.Source.Service = "" },
		"no schema ver":  func(e *Message[order]) { e.Source.SchemaVer = "" },
		"no timestamp":   func(e *Message[order]) { e.Timestamp = time.Time{} },
	}

	for name, break_ := range tests {
		t.Run(name, func(t *testing.T) {
			e := valid()
			break_(&e)

			if err := e.Validate(); err == nil {
				t.Fatal("want error")
			}
		})
	}
}

// Create допустим с версией больше 1: soft-delete сущность возрождается
// и продолжает монотонную нумерацию, а payload несут полное состояние.
func TestValidateCreateWithVersionAboveOne(t *testing.T) {
	e := New("id", "order", "order-1", 3, OpCreate, &order{Total: 1}).
		WithSource("orders-service", "v1")

	if err := e.Validate(); err != nil {
		t.Fatalf("create with version > 1: %v", err)
	}
}

// Delete без payload валиден, остальные операции - нет
func TestValidateDeleteWithoutPayload(t *testing.T) {
	e := New[order]("id", "order", "order-1", 1, OpDelete, nil).WithSource("orders-service", "v1")

	if err := e.Validate(); err != nil {
		t.Fatalf("delete without payload: %v", err)
	}
}

func TestHeaders(t *testing.T) {
	h := New("id", "order-1", "order", 1, OpCreate, &order{}).
		WithSource("orders-service", "v1").
		WithTraceID("trace-1").
		Headers()

	if h[HeaderEntityType] != "order" {
		t.Fatalf("%s = %q, want %q", HeaderEntityType, h[HeaderEntityType], "order")
	}
	if h[HeaderTraceID] != "trace-1" {
		t.Fatalf("%s = %q, want %q", HeaderTraceID, h[HeaderTraceID], "trace-1")
	}

	// Без trace id заголовка быть не должно: пустое значение хуже отсутствующего
	if _, ok := New("id", "order", "order-1", 1, OpCreate, &order{}).Headers()[HeaderTraceID]; ok {
		t.Fatalf("%s must be absent without trace id", HeaderTraceID)
	}
}
