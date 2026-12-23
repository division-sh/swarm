package eventschema

// DeclaredValueSchema follows a named property or a typed map value. An
// unconstrained value never supplies evidence for narrowing its children.
func DeclaredValueSchema(schema map[string]any, path []string) map[string]any {
	for _, field := range path {
		properties := schemaProperties(schema["properties"])
		child, declared := properties[field]
		if !declared {
			_, child = schemaAdditionalProperties(schema["additionalProperties"])
		}
		schema = child
	}
	return schema
}

// ProjectConnectedValue drops unclaimed fields only at closed destinations.
// The caller binds the copied value to its receiver and runs the normal
// destination validator after projection.
func ProjectConnectedValue(value any, receiver, destination map[string]any) any {
	if receiver == nil || destination == nil || receiver["oneOf"] != nil || destination["oneOf"] != nil {
		return value
	}
	switch typed := value.(type) {
	case map[string]any:
		return projectConnectedObject(typed, receiver, destination)
	case []any:
		sourceItem, _ := receiver["items"].(map[string]any)
		targetItem, _ := destination["items"].(map[string]any)
		if sourceItem == nil || targetItem == nil || typed == nil {
			return value
		}
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = ProjectConnectedValue(item, sourceItem, targetItem)
		}
		return out
	default:
		return value
	}
}

func projectConnectedObject(value map[string]any, receiver, destination map[string]any) map[string]any {
	if value == nil || receiver["type"] != "object" || destination["type"] != "object" {
		return value
	}
	from, into := schemaProperties(receiver["properties"]), schemaProperties(destination["properties"])
	sourceOpen, sourceMap := schemaAdditionalProperties(receiver["additionalProperties"])
	targetOpen, targetMap := schemaAdditionalProperties(destination["additionalProperties"])
	out := make(map[string]any, len(value))
	for key, field := range value {
		sourceField, described := from[key]
		targetField, accepted := into[key]
		if !described && !sourceOpen && !accepted && !targetOpen {
			continue
		}
		if !described {
			sourceField = sourceMap
		}
		if !accepted {
			targetField = targetMap
		}
		out[key] = ProjectConnectedValue(field, sourceField, targetField)
	}
	return out
}
