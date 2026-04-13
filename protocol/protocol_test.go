package protocol

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func TestValidTopics(t *testing.T) {
	for _, topic := range []string{"a>", "a*", ">.b", "*", ">", "a.*.b", "a.>", "*.a"} {
		if validSubTopic(topic) {
			t.Error("topic must not be valid", topic)
		}
	}
	for _, topic := range []string{"a.", ".a", "a..b"} {
		if !validSubTopic(topic) {
			t.Error("topic must be valid", topic)
		}
	}
}

func TestMatchesTopic(t *testing.T) {
	if !(Subscription{MessageName: "A", Topic: "X"}).MatchesTopic(Publication{Topic: "X", Payload: Payload{Json: map[string]any{
		"A": true,
	}}}) {
		t.Error("no match")
	}
	if (Subscription{MessageName: "A", Topic: "X"}).MatchesTopic(Publication{Topic: "X", Payload: Payload{Json: map[string]any{
		"B": true,
	}}}) {
		t.Error("match")
	}
	if (Subscription{MessageName: "B", Topic: "X"}).MatchesTopic(Publication{Topic: "X", Payload: Payload{Json: map[string]any{
		"A": true,
	}}}) {
		t.Error("match")
	}
	if (Subscription{MessageName: "B", Topic: "X"}).MatchesTopic(Publication{Topic: "Y", Payload: Payload{Json: map[string]any{
		"B": true,
	}}}) {
		t.Error("match")
	}
	{
		defer func() {
			if recover() == nil {
				t.Error("did not panic for bad length")
			}
		}()
		(Subscription{MessageName: "B", Topic: "1"}).MatchesTopic(Publication{Topic: "1", Payload: Payload{Json: map[string]any{
			"B": true,
			"C": false,
		}}})
	}
}

func TestPubOp(t *testing.T) {
	want := `PUB A {"B": "C"}`
	p, err := NewPayload([]byte(`{"B": "C"}`))
	if err != nil {
		t.Error(err)
	} else {
		got := (Publication{Topic: "A", Payload: p}).Bytes()
		if want != string(got) {
			t.Errorf("want %v, got %v", want, string(got))
		}
	}
	p, err = NewPayload([]byte(`{"A": {} }`))
	if err != nil {
		t.Error(err)
	} else {
		pub := Publication{Payload: p, Topic: "A_Z_a_z_0-9"}
		if pub.Json == nil || len(pub.Json) != 1 {
			t.Error("bad json unmarshal")
		}
		name, op := ParseOp([]byte("PUB " + pub.Topic + " " + pub.String))
		if name != Pub {
			t.Error("bad operation name", name)
		}
		p, err = NewPayload([]byte(`{"A": {} }`))
		if err != nil {
			t.Error(err)
		} else if !reflect.DeepEqual(op, Publication{Topic: "A_Z_a_z_0-9", Payload: p}) {
			t.Error("bad parse result", string(op.Bytes()))
		}
	}
}

func TestSubOp(t *testing.T) {
	expected := "SUB 1 A A"
	actual := (Subscription{MessageName: "A", Topic: "A", Id: "1"}).Bytes()
	if expected != string(actual) {
		t.Errorf("%v != %v", expected, string(actual))
	}
	name, op := ParseOp([]byte("SUB 1 A A_Z_a_z_0-9"))
	if name != Sub {
		t.Error("bad operation name", name)
	}
	if !reflect.DeepEqual(op, Subscription{MessageName: "A", Topic: "A_Z_a_z_0-9", Id: "1"}) {
		t.Error("bad parse result", string(op.Bytes()))
	}
}

func TestSubOpWithQueue(t *testing.T) {
	queueGroup := "testgroup"
	queueRegex := "A_Z_a_z_0-9"
	expected := "SUB 1 A A testgroup"
	actual := (Subscription{MessageName: "A", Topic: "A", Id: "1", Group: &queueGroup}).Bytes()
	if expected != string(actual) {
		t.Errorf("%v != %v", expected, string(actual))
	}
	name, op := ParseOp([]byte("SUB 1 A A_Z_a_z_0-9 A_Z_a_z_0-9"))
	if name != Sub {
		t.Error("bad operation name", name)
	}
	if !reflect.DeepEqual(op, Subscription{MessageName: "A", Topic: "A_Z_a_z_0-9", Id: "1", Group: &queueRegex}) {
		t.Error("bad parse result", string(op.Bytes()))
	}
}

func TestErrOp(t *testing.T) {
	want := "-ERR Invalid-Message Details..."
	got := (Error{Message: "Invalid-Message", Details: "Details..."}).Bytes()
	if want != string(got) {
		t.Errorf("want %s, got %s", want, got)
	}
	name, op := ParseOp([]byte("-ERR Invalid-Message Details..."))
	if name != Err {
		t.Error("bad operation name", name)
	}
	errOp, ok := op.(Error)
	if !ok {
		t.Errorf("want %T, got %T", Error{}, errOp)
	}
	if errOp.Message != "Invalid-Message" || errOp.Details != "Details..." {
		t.Error("bad parse result", string(errOp.Bytes()))
	}
}

func TestMsgOp(t *testing.T) {
	name, op := ParseOp([]byte(`MSG 1 {"A":{}}`))
	if name != Msg {
		t.Error("bad operation name", name)
	}
	if !reflect.DeepEqual(op, Message{Payload: Payload{String: `{"A":{}}`, Json: map[string]any{"A": map[string]any{}}}, Id: "1"}) {
		t.Error("bad parse result", string(op.Bytes()))
	}
}

type Us struct {
	Uuid Uuid `json:"uuid,omitempty"`
}

func (us *Us) UnmarshalJSON(bytes []byte) error {
	var t map[string]any
	err := json.Unmarshal(bytes, &t)
	if err != nil {
		return err
	}
	s, ok := t["uuid"].(string)
	if !ok {
		return errors.New("missing key 'uuid'")
	}
	err = us.Uuid.UnmarshalText([]byte(s))
	if err != nil {
		return err
	}
	return nil
}

func TestBadUuidUnmarshal(t *testing.T) {
	u := Us{}
	err := json.Unmarshal([]byte(`{"uuid": "howdy"}`), &u)
	if err == nil {
		t.Error("want an error")
	}
	err = json.Unmarshal([]byte(`{"uuid": ""}`), &u)
	if err == nil {
		t.Error("want an error")
	}
}

func TestUuid5(t *testing.T) {
	ns1 := Uuid5(NilUuid, "name 1")
	ns2 := Uuid5(NilUuid, "name 2")
	if ns1 == ns2 {
		t.Error("two different uuids should not be equal")
	}
	u := Uuid5(ns1, "name")
	if u != Uuid5(ns1, "name") {
		t.Error("two uuids with the same namespace and name should be equal")
	}
	if u == Uuid5(ns1, "name 2") {
		t.Error("two different uuids should not be equal")
	}
	m := map[Uuid]bool{}
	m[ns1] = true
	if !m[ns1] || m[ns2] {
		t.Error("wrong uuid in map")
	}
}

func TestUuidErrors(t *testing.T) {
	_, err := ParseUuid("")
	if !errors.Is(err, ErrUuidLength) {
		t.Errorf("wrong error; want %v, got %v", ErrUuidLength, err)
	}
	_, err = ParseUuid("00000000-0000-0000-0000-0000000000000")
	if !errors.Is(err, ErrUuidLength) {
		t.Errorf("wrong error; want %v, got %v", ErrUuidLength, err)
	}
	_, err = ParseUuid("89e64b68-c965-64a4-9021-2e2016270bdd")
	if !errors.Is(err, ErrUuidVersion) {
		t.Errorf("wrong error; want %v, got %v", ErrUuidVersion, err)
	}
	_, err = ParseUuid("89e64b68-c965-04a4-9021-2e2016270bdd")
	if !errors.Is(err, ErrUuidVersion) {
		t.Errorf("wrong error; want %v, got %v", ErrUuidVersion, err)
	}
	_, err = ParseUuid("89e64b68-c965-44a4-c021-2e2016270bdd")
	if !errors.Is(err, ErrUuidVariant) {
		t.Errorf("wrong error; want %v, got %v", ErrUuidVariant, err)
	}
	u := Uuid{0, 0, 0, 0, 0, 0, 0, 0, 8 << 4, 0, 0, 0, 0, 0, 0, 2}
	err = u.validate()
	if !errors.Is(err, ErrUuidVersion) {
		t.Errorf("wrong error; want %v, got %v", ErrUuidVersion, err)
	}
	u = Uuid{0, 0, 0, 0, 0, 0, 4 << 4, 0, 0, 0, 0, 0, 0, 0, 0, 2}
	err = u.validate()
	if !errors.Is(err, ErrUuidVariant) {
		t.Errorf("wrong error; want %v, got %v", ErrUuidVariant, err)
	}
}

func TestUuidString(t *testing.T) {
	u := Uuid{}
	want := "00000000-0000-0000-0000-000000000000"
	got := u.String()
	if want != got {
		t.Errorf("wrong nil uuid string; want %s, got %s", want, got)
	}
	u = Uuid{244, 107, 195, 99, 156, 65, 70, 26, 133, 110, 180, 232, 9, 235, 197, 32}
	want = "f46bc363-9c41-461a-856e-b4e809ebc520"
	got = u.String()
	if want != got {
		t.Errorf("wrong uuid string; want %s, got %s", want, got)
	}
}

func TestUuidStringPanics(t *testing.T) {
	u := Uuid{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2}
	defer func() {
		if recover() == nil {
			t.Error("uuid string did not panic")
		}
	}()
	_ = u.String()
}

func TestClose(t *testing.T) {
	b := CloseNormalClosure.Bytes()
	if b != nil {
		t.Error("wrong close bytes; want nil, got", string(b))
	}
}

type badOp struct {
	raw string
}

func (bad badOp) Bytes() []byte {
	return []byte(bad.raw)
}

func expectParseError(t *testing.T, err Error, ss ...string) {
	t.Helper()
	for _, raw := range ss {
		_, op := ParseOp(badOp{raw: raw}.Bytes())
		e, ok := op.(Error)
		if !ok || e.Message != err.Message {
			t.Errorf("want error %v, got %v", err.Message, string(op.Bytes()))
		}
	}
}

func TestParseOp(t *testing.T) {
	expectParseError(t, ErrIllegalArgument, "SUB", "SUB _", "SUB ()!a B X", "UNSUB", "UNSUB {}", "PUB a$z {}", "PUB _", "INIT", "INIT _", "INFO", "INFO _", "-ERR", "MSG _", "+OK x")
	expectParseError(t, ErrIllegalOperation, "FAKEOP", "")
	expectParseError(t, ErrInvalidMessage, "MSG 1 null")
}

func TestBadServerOp(t *testing.T) {
	if IsServerOperation(Pub) {
		t.Error("expected false")
	}
}

func assertSplitNEquals(t *testing.T, expected []string, actual [][]byte) {
	t.Helper()
	for i, v := range actual {
		if string(v) != expected[i] {
			t.Errorf("'%v' != '%v'", expected[i], string(v))
		}
	}
	if len(actual) != len(expected) {
		t.Errorf("%v != %v", len(actual), len(expected))
	}
}

func TestSplitN(t *testing.T) {
	assertSplitNEquals(t, []string{"PUB", "topic", `{"field": "value"}`}, splitN([]byte(`PUB topic   	{"field": "value"}`), 3))
	assertSplitNEquals(t, []string{"SUB", "topic"}, splitN([]byte(`SUB topic`), 3))
	assertSplitNEquals(t, []string{"SUB", "topic msg SEC"}, splitN([]byte(`SUB topic msg SEC`), 2))
	assertSplitNEquals(t, []string{"x", "1"}, splitN([]byte(`x 1`), 3))
	assertSplitNEquals(t, []string{"SUB", "topic", "que", "id"}, splitN([]byte(`SUB topic que id`), 4))
	assertSplitNEquals(t, []string{"SUB", "topic", "que id"}, splitN([]byte(`SUB topic que id`), 3))
	assertSplitNEquals(t, []string{"ffffffffffffffffffff"}, splitN([]byte("ffffffffffffffffffff"), 3))
	assertSplitNEquals(t, []string{"sub hfshfsdf"}, splitN([]byte(" 		 	sub hfshfsdf"), 1))
	assertSplitNEquals(t, []string{"sub hfshfsdf abc"}, splitN([]byte(" 		 	sub hfshfsdf abc"), 1))
}

func TestDefaultUuidArray(t *testing.T) {
	u := Identifiers{}
	if u.Capabilities != nil {
		t.Error("Capabilities should be nil", u.Capabilities)
	}
	if u.Components != nil {
		t.Error("Components should be nil", u.Components)
	}
}
