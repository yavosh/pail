package eventbridge

import (
	"errors"
	"testing"
)

const testEventPrefix = `{"id":"test","account":"000000000000","time":"2020-01-02T03:04:05Z","region":"us-east-1","detail-type":"Order","resources":[],"source":`

func TestExactEventPattern(t *testing.T) {
	const pattern = `{"source":["shop","web"],"detail-type":["Order"],"detail":{"order":{"status":["new","open"],"count":[300],"active":[true],"reason":[null]}}}`
	tests := []struct {
		name, event string
		want        bool
	}{
		{"first alternative", `"shop","detail":{"order":{"status":"new","count":300,"active":true,"reason":null}}}`, true},
		{"second alternative", `"web","detail":{"order":{"status":"open","count":300,"active":true,"reason":null}}}`, true},
		{"case sensitive", `"Web","detail":{"order":{"status":"open","count":300,"active":true,"reason":null}}}`, false},
		{"exact numeric form", `"shop","detail":{"order":{"status":"new","count":300.0,"active":true,"reason":null}}}`, false},
		{"missing field", `"shop","detail":{"order":{"status":"new","count":300,"active":true}}}`, false},
		{"boolean type", `"shop","detail":{"order":{"status":"new","count":300,"active":"true","reason":null}}}`, false},
		{"empty and null", `"shop","detail":{"order":{"status":"new","count":300,"active":true,"reason":""}}}`, false},
		{"array intersects", `"shop","detail":{"order":{"status":["closed","open"],"count":300,"active":true,"reason":null}}}`, true},
		{"same object", `"shop","detail":{"order":[{"status":"new","count":300},{"active":true,"reason":null}]}}`, false},
		{"object in array", `"shop","detail":{"order":[{},{"status":"new","count":300,"active":true,"reason":null}]}}`, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := TestEventPattern(testEventPrefix+tc.event, pattern)
			if err != nil || got != tc.want {
				t.Errorf("TestEventPattern(%s) = %v, %v, want %v", tc.event, got, err, tc.want)
			}
		})
	}
}

func TestInvalidEventPattern(t *testing.T) {
	for _, pattern := range []string{
		`[]`, `null`, `{}`, `{"detail":{"value":[]}}`, `{"detail":{"value":"str"}}`,
		`{"source":[{"prefix":"shop"}]}`, `{"$or":[{"source":["shop"]}]}`, `{"source":["shop"],"source":["web"]}`,
	} {
		_, err := TestEventPattern(testEventPrefix+`"shop","detail":{}}`, pattern)
		if service, ok := errors.AsType[*Error](err); !ok || service.Code != "InvalidEventPatternException" {
			t.Errorf("TestEventPattern with pattern %s = %v, want InvalidEventPatternException", pattern, err)
		}
	}
}
