package contracts

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/sharedjson"
)

func validateConnectedEventAcceptance(sent, wants CompiledEventSchema) error {
	if sent.value == nil || wants.value == nil {
		return nil
	}
	if field := connectedEventMismatch(sent.value.acceptanceSchema, wants.value.acceptanceSchema, "payload"); field != "" {
		return fmt.Errorf("%w: connected event field %s from %s (%s) does not satisfy receiver %s (%s)",
			ErrInvalidField, field, sent.EventName(), sent.Source().File, wants.EventName(), wants.Source().File)
	}
	return nil
}

// connectedEventMismatch compares the guarantees of the delivered schema with
// the receiver's named view, not with a validator for the entire delivered object.
func connectedEventMismatch(sent, wants map[string]any, path string) string {
	if len(wants) == 0 || reflect.DeepEqual(sent, wants) {
		return ""
	}
	if !connectedEventScalarMatches(sent, wants) {
		return path
	}
	if mismatch := connectedEventItemMismatch(sent["items"], wants["items"], path); mismatch != "" {
		return mismatch
	}
	sendProps, _ := sent["properties"].(map[string]any)
	recvProps, _ := wants["properties"].(map[string]any)
	sendRequired, _ := sent["required"].([]string)
	recvRequired, _ := wants["required"].([]string)
	for _, field := range sortedContractKeys(recvProps) {
		at := path + "." + field
		provided, present := sendProps[field]
		if slices.Contains(recvRequired, field) && (!present || !slices.Contains(sendRequired, field)) {
			return at
		}
		if !present {
			if sent["additionalProperties"] == false {
				continue
			}
			// A declared optional receiver field can still arrive through an open
			// sender. Check the additional-property guarantee, if there is one.
			provided = sent["additionalProperties"]
		}
		have, _ := provided.(map[string]any)
		want, _ := recvProps[field].(map[string]any)
		if mismatch := connectedEventMismatch(have, want, at); mismatch != "" {
			return mismatch
		}
	}
	return connectedAdditionalEventMismatch(sent, wants, sendProps, recvProps, path)
}

func connectedEventItemMismatch(sent, wants any, path string) string {
	want, typed := wants.(map[string]any)
	if !typed {
		return ""
	}
	have, _ := sent.(map[string]any)
	return connectedEventMismatch(have, want, path+"[]")
}

func connectedEventScalarMatches(sent, wants map[string]any) bool {
	if sent["nullable"] == true && wants["nullable"] != true {
		return false
	}
	if wants["type"] != nil && sent["type"] != wants["type"] && !(sent["type"] == "integer" && wants["type"] == "number") {
		return false
	}
	if !reflect.DeepEqual(sent["oneOf"], wants["oneOf"]) && (sent["oneOf"] != nil || wants["oneOf"] != nil) {
		return false
	}
	for _, key := range sortedContractKeys(wants) {
		want := wants[key]
		switch key {
		case "type", "nullable", "properties", "required", "additionalProperties":
			continue
		case "items":
			if _, typed := want.(map[string]any); typed {
				continue
			}
		case "minLength", "minItems", "minimum", "maxLength", "maxItems", "maximum":
			a, aOK := sharedjson.AsFloat64(sent[key])
			b, bOK := sharedjson.AsFloat64(want)
			if aOK && bOK && (strings.HasPrefix(key, "min") && a >= b || strings.HasPrefix(key, "max") && a <= b) {
				continue
			}
		case "enum":
			if connectedEnumSubset(sent[key], want) {
				continue
			}
		}
		if !reflect.DeepEqual(sent[key], want) {
			return false
		}
	}
	return true
}

func connectedAdditionalEventMismatch(sent, wants, sendProps, recvProps map[string]any, path string) string {
	if additional, typed := wants["additionalProperties"].(map[string]any); typed {
		for _, field := range sortedContractKeys(sendProps) {
			if _, named := recvProps[field]; !named {
				have, _ := sendProps[field].(map[string]any)
				if mismatch := connectedEventMismatch(have, additional, path+"."+field); mismatch != "" {
					return mismatch
				}
			}
		}
		if sent["additionalProperties"] != false {
			have, _ := sent["additionalProperties"].(map[string]any)
			return connectedEventMismatch(have, additional, path)
		}
	}
	return ""
}

func connectedEnumSubset(sent, wants any) bool {
	have, haveOK := sent.([]any)
	want, wantOK := wants.([]any)
	if !haveOK || !wantOK {
		return false
	}
	for _, value := range have {
		if !slices.ContainsFunc(want, func(member any) bool { return reflect.DeepEqual(value, member) }) {
			return false
		}
	}
	return true
}
