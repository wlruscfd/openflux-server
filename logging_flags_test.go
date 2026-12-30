package main

import (
	"github.com/p1neappleXpress/OpenFlux/transport"
	"reflect"
	"testing"
)

func TestExpandDebugFlags(t *testing.T) {
	cases := []struct {
		in   []string
		want []string
	}{
		{[]string{"openflux", "-d"}, []string{"openflux", "--debug=1"}},
		{[]string{"openflux", "-dd"}, []string{"openflux", "--debug=2"}},
		{[]string{"openflux", "-ddd"}, []string{"openflux", "--debug=3"}},
		{[]string{"openflux", "-dddd"}, []string{"openflux", "--debug=3"}},
		{[]string{"openflux", "-d=2"}, []string{"openflux", "--debug=2"}},
		{[]string{"openflux", "--debug=2"}, []string{"openflux", "--debug=2"}},
		{[]string{"openflux", "--debug", "3"}, []string{"openflux", "--debug", "3"}},
		{[]string{"openflux", "--debug", "-r=exit"}, []string{"openflux", "--debug=1", "--role=exit"}},
		{[]string{"openflux", "--debug"}, []string{"openflux", "--debug=1"}},
		// Single-dash long flags that start with d are not debug flags.
		{[]string{"openflux", "-dion-guests=2"}, []string{"openflux", "-dion-guests=2"}},
	}
	for _, c := range cases {
		if got := expandShortFlags(c.in); !reflect.DeepEqual(got, c.want) {
			t.Errorf("expandShortFlags(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestPickSessionContext(t *testing.T) {
	specs := []transportSpec{
		{Name: "cupsonline", Type: "cupsonline", Priority: 30, URL: "WyIxYzE0NGQwZS1lMDQw"},
		{Name: "mailru", Type: "mailru", Priority: 50, URL: "https://cloud.mail.ru/public/AbCd/EfGh"},
		{Name: "dion", Type: "dion", Priority: 100, URL: "https://dion.vc/event/test"},
	}
	cases := []struct {
		name, explicit, url string
		specs               []transportSpec
		want                string
	}{
		{"explicit wins", "ctx", "https://u", specs, "ctx"},
		{"--url wins over transports", "", "https://u", specs, "https://u"},
		{"highest-priority transport URL", "", "http://#", specs, "https://dion.vc/event/test"},
		{"no URL anywhere keeps the old default", "", "http://#", specs[:1], "http://#"},
		{"legacy single transport", "", "http://#", []transportSpec{{Type: "dion", Priority: 100, URL: "http://#"}}, "http://#"},
		{"cupsonline rooms are not a context", "", "http://#", []transportSpec{
			{Type: "cupsonline", Priority: 100, URL: "WyIxYzE0NGQwZS1lMDQw"},
			{Type: "mailru", Priority: 50, URL: "https://cloud.mail.ru/public/AbCd/EfGh"},
		}, "https://cloud.mail.ru/public/AbCd/EfGh"},
		{"cupsonline alone", "", "http://#", []transportSpec{{Type: "cupsonline", Priority: 100, URL: "WyIxYzE0NGQwZS1lMDQw"}}, "http://#"},
		{"classic cupsonline client with rooms as --url", "", "WyIxYzE0NGQwZS1lMDQw",
			[]transportSpec{{Type: "cupsonline", Priority: 100, URL: "WyIxYzE0NGQwZS1lMDQw"}}, "http://#"},
		{"empty carrier url is not a context", "", "http://#", []transportSpec{
			{Type: "dion", Priority: 100, URL: ""},
		}, "http://#"},
	}
	for _, c := range cases {
		if got, _ := transport.KDFContexts(c.explicit, c.url, contextSources(c.specs)); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}
