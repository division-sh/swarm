package cliapp

import (
	"fmt"
	"slices"
	"strings"

	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
)

func (list hiveList) exact(name string) int {
	return slices.IndexFunc(list.Entries, func(row hiveListRow) bool { return row.Name == name })
}

func (list *hiveList) search(query, unavailable string) {
	if query == "" {
		return
	}
	if i := list.exact(query); i >= 0 {
		list.Entries = list.Entries[i : i+1]
		return
	}
	words := strings.Fields(strings.ToLower(query))
	list.Entries = slices.DeleteFunc(list.Entries, func(row hiveListRow) bool { return !row.containsWords(words) })
	if len(list.Entries) == 0 {
		if list.Complete {
			list.Message = fmt.Sprintf("Nothing matches %q. See everything: swarm hive", query)
		} else {
			list.Warning = fmt.Sprintf("No built-in entry matches %q, and the Hive could not be reached (%s).", query, unavailable)
		}
	}
}

func (row hiveListRow) containsWords(words []string) bool {
	fields := []string{row.Name, row.Category, row.Description}
	fields = append(fields, row.facts.Tools...)
	for _, event := range row.facts.Events {
		flow := event.Flow
		if flow == "." {
			flow = ""
		}
		fields = append(fields, runtimeidentity.ExternalizeEventForFlow(flow, []string{event.Name}, event.Name))
	}
	// An unqualified word is already a substring of its qualified spelling.
	text := strings.ToLower(strings.Join(fields, "\n"))
	for _, word := range words {
		if !strings.Contains(text, word) {
			return false
		}
	}
	return true
}
