// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/holos-run/api/catalog"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// objectList is an entry of a Capability's spec.lists: how the console shows
// what a project made with it.
type objectList struct {
	Group    string `json:"group"`
	Resource string `json:"resource"`
	Columns  []struct {
		Label    string `json:"label"`
		Path     string `json:"path"`
		LinkPath string `json:"linkPath"`
		Format   string `json:"format"`
	} `json:"columns"`
}

// form is an entry of a Capability's spec.forms: how the console makes or
// changes an object.
type form struct {
	Name     string `json:"name"`
	Title    string `json:"title"`
	Group    string `json:"group"`
	Resource string `json:"resource"`
	Action   string `json:"action"`
	Fields   []struct {
		Label   string `json:"label"`
		Help    string `json:"help"`
		Input   string `json:"input"`
		Path    string `json:"path"`
		Choices []struct {
			Value *intstr.IntOrString `json:"value"`
			Label string              `json:"label"`
		} `json:"choices"`
	} `json:"fields"`
}

// The words of the object and what they are in the contract. Any other word
// is reported as unspecified, which the check refuses.
var (
	formats = map[string]consolev1.Capability_ObjectList_Format{
		"":      consolev1.Capability_ObjectList_FORMAT_TEXT,
		"Text":  consolev1.Capability_ObjectList_FORMAT_TEXT,
		"Time":  consolev1.Capability_ObjectList_FORMAT_TIME,
		"Count": consolev1.Capability_ObjectList_FORMAT_COUNT,
	}
	actions = map[string]consolev1.Capability_Form_Action{
		"Create": consolev1.Capability_Form_ACTION_CREATE,
		"Change": consolev1.Capability_Form_ACTION_CHANGE,
	}
	inputs = map[string]consolev1.Capability_Form_Input{
		"Text":      consolev1.Capability_Form_INPUT_TEXT,
		"Choice":    consolev1.Capability_Form_INPUT_CHOICE,
		"Number":    consolev1.Capability_Form_INPUT_NUMBER,
		"YesNo":     consolev1.Capability_Form_INPUT_YES_NO,
		"EmailList": consolev1.Capability_Form_INPUT_EMAIL_LIST,
	}
)

// views returns the lists and the forms of the object. It leaves out one that
// breaks a rule of the contract, which the CRD refuses too, and all of them
// when they are too large together.
func (c *Catalog) views(u *unstructured.Unstructured) ([]*consolev1.Capability_ObjectList, []*consolev1.Capability_Form) {
	lists := entries(c, u, "lists", catalog.MaxLists, contractList, catalog.CheckList)
	forms := entries(c, u, "forms", catalog.MaxForms, contractForm, catalog.CheckForm)
	n, err := catalog.ViewBytes(lists, forms)
	if err == nil && n > catalog.MaxViewBytes {
		err = fmt.Errorf("they are %d bytes together, more than %d", n, catalog.MaxViewBytes)
		c.withheld = append(c.withheld, u.GetName())
	}
	if err != nil {
		c.Log.Warnf("Not reporting the lists and the forms of the Capability %s: %v", u.GetName(), err)
		return nil, nil
	}
	return lists, forms
}

// entries returns the first most entries of a list of the spec, each as the
// contract has it, without those that check refuses.
func entries[T, M any](c *Catalog, u *unstructured.Unstructured, field string, most int, convert func(T) M, check func(M) error) []M {
	all, _, err := unstructured.NestedFieldNoCopy(u.Object, "spec", field)
	list, ok := all.([]any)
	if err != nil || all != nil && !ok {
		c.Log.Warnf("Not reporting spec.%s of the Capability %s: it is not a list", field, u.GetName())
		return nil
	}
	if len(list) > most {
		c.Log.Warnf("The Capability %s has %d entries in spec.%s, and the console takes %d: not reporting the others", u.GetName(), len(list), field, most)
		list = list[:most]
	}
	var out []M
	for i, v := range list {
		var t T
		b, err := json.Marshal(v)
		if err == nil {
			err = json.Unmarshal(b, &t)
		}
		var m M
		if err == nil {
			m = convert(t)
			err = check(m)
		}
		if err != nil {
			c.Log.Warnf("Not reporting spec.%s[%d] of the Capability %s: %v", field, i, u.GetName(), err)
			continue
		}
		out = append(out, m)
	}
	return out
}

func contractList(l objectList) *consolev1.Capability_ObjectList {
	m := &consolev1.Capability_ObjectList{Group: l.Group, Resource: l.Resource}
	for _, c := range l.Columns {
		m.Columns = append(m.Columns, &consolev1.Capability_ObjectList_Column{
			Label: c.Label, Path: c.Path, LinkPath: c.LinkPath, Format: formats[c.Format],
		})
	}
	return m
}

func contractForm(f form) *consolev1.Capability_Form {
	m := &consolev1.Capability_Form{FormId: f.Name, Title: f.Title, Group: f.Group, Resource: f.Resource, Action: actions[f.Action]}
	for _, d := range f.Fields {
		field := &consolev1.Capability_Form_Field{Label: d.Label, HelpText: d.Help, Input: inputs[d.Input], Path: d.Path}
		for _, c := range d.Choices {
			choice := &consolev1.Capability_Form_Choice{Label: c.Label}
			switch {
			case c.Value == nil:
			case c.Value.Type == intstr.Int:
				choice.Value = &consolev1.Capability_Form_Choice_IntegerValue{IntegerValue: int64(c.Value.IntVal)}
			default:
				choice.Value = &consolev1.Capability_Form_Choice_StringValue{StringValue: c.Value.StrVal}
			}
			field.Choices = append(field.Choices, choice)
		}
		m.Fields = append(m.Fields, field)
	}
	return m
}
